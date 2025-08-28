"""
Orchestrateur ETL PySpark pour la gestion des jobs et des workflows
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from typing import Dict, List, Any, Optional, Callable, Union
import json
import time
import uuid
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from enum import Enum
import threading
import schedule
from pathlib import Path
import pickle

from config import PySparkETLConfig
from logger import get_logger, log_dataframe_info, log_performance_stats
from extractors import ExtractorFactory
from transformers import TransformerPipeline
from loaders import LoaderFactory

logger = get_logger("orchestrator")

class JobStatus(Enum):
    """Statuts possibles pour un job ETL"""
    PENDING = "pending"
    RUNNING = "running" 
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    RETRYING = "retrying"

class JobPriority(Enum):
    """Priorités pour les jobs ETL"""
    LOW = 1
    NORMAL = 2
    HIGH = 3
    CRITICAL = 4

@dataclass
class JobExecution:
    """Représente une exécution de job"""
    execution_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    job_id: str = ""
    status: JobStatus = JobStatus.PENDING
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    duration: Optional[float] = None
    error_message: Optional[str] = None
    rows_processed: int = 0
    metrics: Dict[str, Any] = field(default_factory=dict)
    
    def start(self):
        """Démarrer l'exécution"""
        self.start_time = datetime.now()
        self.status = JobStatus.RUNNING
    
    def complete(self, rows_processed: int = 0, metrics: Dict[str, Any] = None):
        """Terminer l'exécution avec succès"""
        self.end_time = datetime.now()
        self.duration = (self.end_time - self.start_time).total_seconds()
        self.status = JobStatus.SUCCESS
        self.rows_processed = rows_processed
        if metrics:
            self.metrics.update(metrics)
    
    def fail(self, error_message: str):
        """Marquer l'exécution comme échouée"""
        self.end_time = datetime.now()
        if self.start_time:
            self.duration = (self.end_time - self.start_time).total_seconds()
        self.status = JobStatus.FAILED
        self.error_message = error_message

@dataclass
class ETLJob:
    """Définition d'un job ETL PySpark"""
    job_id: str
    name: str
    description: str = ""
    
    # Configuration d'extraction
    extract_config: Dict[str, Any] = field(default_factory=dict)
    
    # Configuration de transformation
    transform_config: Dict[str, Any] = field(default_factory=dict)
    
    # Configuration de chargement
    load_config: Dict[str, Any] = field(default_factory=dict)
    
    # Planification
    schedule_config: Optional[Dict[str, Any]] = None
    
    # Dépendances
    dependencies: List[str] = field(default_factory=list)
    
    # Configuration des reprises
    retry_config: Dict[str, Any] = field(default_factory=lambda: {
        'max_retries': 3,
        'retry_delay': 60,  # secondes
        'retry_backoff': 'exponential'  # linear, exponential
    })
    
    # Priorité et timeout
    priority: JobPriority = JobPriority.NORMAL
    timeout_minutes: int = 60
    
    # Notifications
    notification_config: Dict[str, Any] = field(default_factory=dict)
    
    # Métadonnées
    tags: List[str] = field(default_factory=list)
    owner: str = ""
    created_at: datetime = field(default_factory=datetime.now)
    updated_at: datetime = field(default_factory=datetime.now)
    
    # Statut et exécutions
    enabled: bool = True
    last_execution: Optional[JobExecution] = None
    execution_history: List[JobExecution] = field(default_factory=list)
    
    def __post_init__(self):
        """Validation post-initialisation"""
        if not self.job_id:
            self.job_id = f"job_{int(time.time())}"
        
        # Validation des configurations requises
        required_fields = ['source_type', 'source']
        if not all(field in self.extract_config for field in required_fields):
            raise ValueError(f"extract_config doit contenir: {required_fields}")
        
        required_fields = ['destination_type', 'destination']
        if not all(field in self.load_config for field in required_fields):
            raise ValueError(f"load_config doit contenir: {required_fields}")
    
    def to_dict(self) -> Dict[str, Any]:
        """Convertir en dictionnaire pour sauvegarde"""
        return {
            'job_id': self.job_id,
            'name': self.name,
            'description': self.description,
            'extract_config': self.extract_config,
            'transform_config': self.transform_config,
            'load_config': self.load_config,
            'schedule_config': self.schedule_config,
            'dependencies': self.dependencies,
            'retry_config': self.retry_config,
            'priority': self.priority.value,
            'timeout_minutes': self.timeout_minutes,
            'notification_config': self.notification_config,
            'tags': self.tags,
            'owner': self.owner,
            'enabled': self.enabled,
            'created_at': self.created_at.isoformat(),
            'updated_at': self.updated_at.isoformat()
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'ETLJob':
        """Créer depuis un dictionnaire"""
        # Conversion des dates
        data['created_at'] = datetime.fromisoformat(data['created_at'])
        data['updated_at'] = datetime.fromisoformat(data['updated_at'])
        data['priority'] = JobPriority(data['priority'])
        
        return cls(**data)

class JobRepository:
    """Gestionnaire de persistance des jobs"""
    
    def __init__(self, storage_path: str = None):
        self.storage_path = storage_path or str(PySparkETLConfig.BASE_DIR / "jobs")
        Path(self.storage_path).mkdir(parents=True, exist_ok=True)
        self.logger = logger
    
    def save_job(self, job: ETLJob) -> bool:
        """Sauvegarder un job"""
        try:
            job_file = Path(self.storage_path) / f"{job.job_id}.json"
            with open(job_file, 'w', encoding='utf-8') as f:
                json.dump(job.to_dict(), f, indent=2, ensure_ascii=False)
            
            self.logger.info(f"Job sauvegardé: {job.job_id}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la sauvegarde du job {job.job_id}: {e}")
            return False
    
    def load_job(self, job_id: str) -> Optional[ETLJob]:
        """Charger un job"""
        try:
            job_file = Path(self.storage_path) / f"{job_id}.json"
            if not job_file.exists():
                return None
            
            with open(job_file, 'r', encoding='utf-8') as f:
                data = json.load(f)
            
            return ETLJob.from_dict(data)
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement du job {job_id}: {e}")
            return None
    
    def list_jobs(self) -> List[ETLJob]:
        """Lister tous les jobs"""
        jobs = []
        try:
            for job_file in Path(self.storage_path).glob("*.json"):
                job_id = job_file.stem
                job = self.load_job(job_id)
                if job:
                    jobs.append(job)
            
            return sorted(jobs, key=lambda j: j.created_at, reverse=True)
            
        except Exception as e:
            self.logger.error(f"Erreur lors du listage des jobs: {e}")
            return []
    
    def delete_job(self, job_id: str) -> bool:
        """Supprimer un job"""
        try:
            job_file = Path(self.storage_path) / f"{job_id}.json"
            if job_file.exists():
                job_file.unlink()
                self.logger.info(f"Job supprimé: {job_id}")
                return True
            return False
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la suppression du job {job_id}: {e}")
            return False
    
    def save_execution(self, execution: JobExecution) -> bool:
        """Sauvegarder une exécution"""
        try:
            exec_dir = Path(self.storage_path) / "executions" / execution.job_id
            exec_dir.mkdir(parents=True, exist_ok=True)
            
            exec_file = exec_dir / f"{execution.execution_id}.pkl"
            with open(exec_file, 'wb') as f:
                pickle.dump(execution, f)
            
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la sauvegarde de l'exécution: {e}")
            return False

class DependencyResolver:
    """Résolveur de dépendances entre jobs"""
    
    def __init__(self, jobs: List[ETLJob]):
        self.jobs = {job.job_id: job for job in jobs}
        self.dependency_graph = self._build_dependency_graph()
    
    def _build_dependency_graph(self) -> Dict[str, List[str]]:
        """Construire le graphe de dépendances"""
        graph = {}
        for job_id, job in self.jobs.items():
            graph[job_id] = job.dependencies.copy()
        return graph
    
    def get_execution_order(self) -> List[str]:
        """Obtenir l'ordre d'exécution en respectant les dépendances"""
        # Tri topologique
        visited = set()
        temp_visited = set()
        result = []
        
        def dfs(job_id: str):
            if job_id in temp_visited:
                raise ValueError(f"Dépendance circulaire détectée impliquant {job_id}")
            if job_id in visited:
                return
            
            temp_visited.add(job_id)
            
            for dependency in self.dependency_graph.get(job_id, []):
                if dependency in self.jobs:
                    dfs(dependency)
            
            temp_visited.remove(job_id)
            visited.add(job_id)
            result.append(job_id)
        
        for job_id in self.jobs:
            if job_id not in visited:
                dfs(job_id)
        
        return result
    
    def can_execute(self, job_id: str, completed_jobs: set) -> bool:
        """Vérifier si un job peut être exécuté"""
        dependencies = self.dependency_graph.get(job_id, [])
        return all(dep in completed_jobs for dep in dependencies)

class ETLOrchestrator:
    """Orchestrateur principal pour les jobs ETL PySpark"""
    
    def __init__(self, spark: SparkSession, repository: JobRepository = None):
        self.spark = spark
        self.repository = repository or JobRepository()
        self.logger = logger
        
        # État de l'orchestrateur
        self.running_jobs: Dict[str, threading.Thread] = {}
        self.job_queue: List[str] = []
        self.completed_jobs: set = set()
        self.failed_jobs: set = set()
        
        # Configuration
        self.max_concurrent_jobs = PySparkETLConfig.SPARK_CONFIGS.get('max_concurrent_jobs', 5)
        self.scheduler_running = False
        self.scheduler_thread = None
        
        # Métriques
        self.metrics = {
            'jobs_executed': 0,
            'jobs_succeeded': 0,
            'jobs_failed': 0,
            'total_rows_processed': 0,
            'total_execution_time': 0.0
        }
    
    def register_job(self, job: ETLJob) -> bool:
        """Enregistrer un nouveau job"""
        try:
            # Validation
            self._validate_job(job)
            
            # Sauvegarder
            success = self.repository.save_job(job)
            if success:
                self.logger.info(f"Job enregistré: {job.job_id} - {job.name}")
                
                # Planifier si nécessaire
                if job.schedule_config and job.enabled:
                    self._schedule_job(job)
            
            return success
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'enregistrement du job: {e}")
            return False
    
    def _validate_job(self, job: ETLJob):
        """Valider la configuration d'un job"""
        # Vérifier les dépendances
        for dep_id in job.dependencies:
            if not self.repository.load_job(dep_id):
                raise ValueError(f"Dépendance introuvable: {dep_id}")
        
        # Vérifier la cohérence des configurations
        extract_type = job.extract_config.get('source_type')
        if extract_type not in ['file', 'database', 'mongodb', 'api', 's3', 'azure', 'gcp', 'streaming']:
            raise ValueError(f"Type d'extraction non supporté: {extract_type}")
        
        load_type = job.load_config.get('destination_type')
        if load_type not in ['file', 'database', 'mongodb', 's3', 'azure', 'gcp', 'api', 'streaming']:
            raise ValueError(f"Type de chargement non supporté: {load_type}")
    
    def execute_job(self, job_id: str, **kwargs) -> JobExecution:
        """Exécuter un job spécifique"""
        execution = JobExecution(job_id=job_id)
        
        try:
            # Charger le job
            job = self.repository.load_job(job_id)
            if not job:
                raise ValueError(f"Job introuvable: {job_id}")
            
            if not job.enabled:
                raise ValueError(f"Job désactivé: {job_id}")
            
            self.logger.info(f"Début d'exécution du job: {job.name} ({job_id})")
            execution.start()
            
            # 1. Extraction
            self.logger.info(f"Phase d'extraction pour {job_id}")
            extractor = ExtractorFactory.create_extractor(
                job.extract_config['source_type'], 
                self.spark
            )
            
            df = extractor.extract(
                job.extract_config['source'],
                **job.extract_config
            )
            
            if df.isEmpty():
                self.logger.warning(f"Aucune donnée extraite pour {job_id}")
            
            log_dataframe_info(df, f"Extraction {job_id}")
            
            # 2. Transformation
            if job.transform_config:
                self.logger.info(f"Phase de transformation pour {job_id}")
                
                pipeline = TransformerPipeline(self.spark)
                
                # Ajouter les transformations configurées
                for transform_step in job.transform_config.get('steps', []):
                    step_type = transform_step.get('type')
                    step_params = transform_step.get('params', {})
                    
                    if step_type == 'clean':
                        pipeline.add_data_cleaner(**step_params)
                    elif step_type == 'validate':
                        pipeline.add_data_validator(**step_params)
                    elif step_type == 'transform':
                        pipeline.add_data_transformer(**step_params)
                    elif step_type == 'custom':
                        # Fonction personnalisée
                        custom_func = step_params.get('function')
                        if custom_func:
                            pipeline.add_custom_step(custom_func, **step_params)
                
                df = pipeline.transform(df)
                log_dataframe_info(df, f"Transformation {job_id}")
            
            # 3. Chargement
            self.logger.info(f"Phase de chargement pour {job_id}")
            loader = LoaderFactory.create_loader(
                job.load_config['destination_type'],
                self.spark
            )
            
            success = loader.load(
                df,
                job.load_config['destination'],
                **job.load_config
            )
            
            if not success:
                raise Exception("Échec du chargement")
            
            # Finaliser l'exécution
            rows_processed = df.count()
            metrics = {
                'spark_version': self.spark.version,
                'application_id': self.spark.sparkContext.applicationId,
                'partitions': df.rdd.getNumPartitions(),
                'cached_tables': len(self.spark.catalog.listTables())
            }
            
            execution.complete(rows_processed, metrics)
            
            # Mettre à jour les métriques globales
            self.metrics['jobs_executed'] += 1
            self.metrics['jobs_succeeded'] += 1
            self.metrics['total_rows_processed'] += rows_processed
            self.metrics['total_execution_time'] += execution.duration
            
            # Sauvegarder l'exécution
            job.last_execution = execution
            job.execution_history.append(execution)
            job.updated_at = datetime.now()
            self.repository.save_job(job)
            self.repository.save_execution(execution)
            
            self.logger.info(f"Job {job_id} exécuté avec succès en {execution.duration:.2f}s")
            log_performance_stats(self.spark, df, f"JOB_{job_id}")
            
            return execution
            
        except Exception as e:
            error_msg = f"Erreur lors de l'exécution du job {job_id}: {str(e)}"
            self.logger.error(error_msg)
            
            execution.fail(error_msg)
            
            # Mettre à jour les métriques
            self.metrics['jobs_executed'] += 1
            self.metrics['jobs_failed'] += 1
            
            # Sauvegarder l'échec
            job = self.repository.load_job(job_id)
            if job:
                job.last_execution = execution
                job.execution_history.append(execution)
                job.updated_at = datetime.now()
                self.repository.save_job(job)
                self.repository.save_execution(execution)
            
            # Gérer les reprises
            if self._should_retry(job, execution):
                self.logger.info(f"Programmation d'une reprise pour {job_id}")
                self._schedule_retry(job, execution)
            
            return execution
    
    def execute_workflow(self, job_ids: List[str], **kwargs) -> Dict[str, JobExecution]:
        """Exécuter un workflow de jobs avec gestion des dépendances"""
        self.logger.info(f"Début d'exécution du workflow: {job_ids}")
        
        # Charger tous les jobs
        jobs = []
        for job_id in job_ids:
            job = self.repository.load_job(job_id)
            if job and job.enabled:
                jobs.append(job)
            else:
                self.logger.warning(f"Job ignoré (introuvable ou désactivé): {job_id}")
        
        if not jobs:
            self.logger.error("Aucun job valide à exécuter")
            return {}
        
        # Résoudre les dépendances
        resolver = DependencyResolver(jobs)
        execution_order = resolver.get_execution_order()
        
        self.logger.info(f"Ordre d'exécution: {execution_order}")
        
        # Exécuter les jobs
        executions = {}
        completed = set()
        failed = set()
        
        for job_id in execution_order:
            if job_id in job_ids:  # Ne traiter que les jobs demandés
                # Vérifier les dépendances
                job = next(j for j in jobs if j.job_id == job_id)
                can_execute = resolver.can_execute(job_id, completed)
                
                if not can_execute:
                    failed_deps = set(job.dependencies) - completed
                    self.logger.error(f"Job {job_id} ne peut pas être exécuté - dépendances échouées: {failed_deps}")
                    failed.add(job_id)
                    continue
                
                # Exécuter le job
                execution = self.execute_job(job_id, **kwargs)
                executions[job_id] = execution
                
                if execution.status == JobStatus.SUCCESS:
                    completed.add(job_id)
                    self.logger.info(f"Job {job_id} terminé avec succès")
                else:
                    failed.add(job_id)
                    self.logger.error(f"Job {job_id} a échoué")
                    
                    # Arrêter si un job critique échoue
                    job = next(j for j in jobs if j.job_id == job_id)
                    if job.priority == JobPriority.CRITICAL:
                        self.logger.error(f"Job critique échoué, arrêt du workflow")
                        break
        
        self.logger.info(f"Workflow terminé - Succès: {len(completed)}, Échecs: {len(failed)}")
        return executions
    
    def _should_retry(self, job: ETLJob, execution: JobExecution) -> bool:
        """Déterminer si un job doit être repris"""
        if not job or not job.retry_config:
            return False
        
        max_retries = job.retry_config.get('max_retries', 0)
        
        # Compter les tentatives de reprise
        retry_count = sum(1 for exec in job.execution_history 
                         if exec.status == JobStatus.FAILED)
        
        return retry_count <= max_retries
    
    def _schedule_retry(self, job: ETLJob, failed_execution: JobExecution):
        """Programmer une reprise de job"""
        retry_delay = job.retry_config.get('retry_delay', 60)
        backoff = job.retry_config.get('retry_backoff', 'linear')
        
        # Calculer le délai selon la stratégie
        retry_count = sum(1 for exec in job.execution_history 
                         if exec.status == JobStatus.FAILED)
        
        if backoff == 'exponential':
            delay = retry_delay * (2 ** retry_count)
        else:  # linear
            delay = retry_delay * (retry_count + 1)
        
        self.logger.info(f"Reprise programmée pour {job.job_id} dans {delay} secondes")
        
        # Programmer avec threading.Timer
        timer = threading.Timer(delay, self.execute_job, args=[job.job_id])
        timer.start()
    
    def _schedule_job(self, job: ETLJob):
        """Programmer un job selon sa configuration"""
        if not job.schedule_config:
            return
        
        schedule_type = job.schedule_config.get('type', 'cron')
        
        if schedule_type == 'interval':
            # Exécution à intervalles réguliers
            interval = job.schedule_config.get('interval', 3600)  # 1 heure par défaut
            schedule.every(interval).seconds.do(self.execute_job, job.job_id)
            
        elif schedule_type == 'daily':
            # Exécution quotidienne
            time_str = job.schedule_config.get('time', '02:00')
            schedule.every().day.at(time_str).do(self.execute_job, job.job_id)
            
        elif schedule_type == 'weekly':
            # Exécution hebdomadaire
            day = job.schedule_config.get('day', 'monday')
            time_str = job.schedule_config.get('time', '02:00')
            getattr(schedule.every(), day).at(time_str).do(self.execute_job, job.job_id)
            
        elif schedule_type == 'cron':
            # Expression cron (simplifiée)
            cron_expr = job.schedule_config.get('expression', '0 2 * * *')
            # Note: Implémentation simplifiée, dans un vrai projet utiliser python-crontab
            self.logger.info(f"Planification cron pour {job.job_id}: {cron_expr}")
    
    def start_scheduler(self):
        """Démarrer le planificateur de jobs"""
        if self.scheduler_running:
            self.logger.warning("Le planificateur est déjà en cours d'exécution")
            return
        
        self.scheduler_running = True
        
        def run_scheduler():
            self.logger.info("Planificateur ETL démarré")
            while self.scheduler_running:
                try:
                    schedule.run_pending()
                    time.sleep(10)  # Vérifier toutes les 10 secondes
                except Exception as e:
                    self.logger.error(f"Erreur dans le planificateur: {e}")
            
            self.logger.info("Planificateur ETL arrêté")
        
        self.scheduler_thread = threading.Thread(target=run_scheduler, daemon=True)
        self.scheduler_thread.start()
    
    def stop_scheduler(self):
        """Arrêter le planificateur de jobs"""
        self.scheduler_running = False
        if self.scheduler_thread:
            self.scheduler_thread.join(timeout=5)
    
    def get_job_status(self, job_id: str) -> Dict[str, Any]:
        """Obtenir le statut d'un job"""
        job = self.repository.load_job(job_id)
        if not job:
            return {'error': f'Job introuvable: {job_id}'}
        
        return {
            'job_id': job.job_id,
            'name': job.name,
            'enabled': job.enabled,
            'last_execution': {
                'status': job.last_execution.status.value if job.last_execution else None,
                'start_time': job.last_execution.start_time.isoformat() if job.last_execution and job.last_execution.start_time else None,
                'duration': job.last_execution.duration if job.last_execution else None,
                'rows_processed': job.last_execution.rows_processed if job.last_execution else 0,
                'error_message': job.last_execution.error_message if job.last_execution else None
            },
            'execution_count': len(job.execution_history),
            'success_rate': len([e for e in job.execution_history if e.status == JobStatus.SUCCESS]) / max(len(job.execution_history), 1) * 100
        }
    
    def get_metrics(self) -> Dict[str, Any]:
        """Obtenir les métriques de l'orchestrateur"""
        return {
            **self.metrics,
            'running_jobs': len(self.running_jobs),
            'scheduler_running': self.scheduler_running,
            'success_rate': (self.metrics['jobs_succeeded'] / max(self.metrics['jobs_executed'], 1)) * 100
        }
    
    def list_jobs(self, status_filter: Optional[str] = None) -> List[Dict[str, Any]]:
        """Lister les jobs avec filtrage optionnel"""
        jobs = self.repository.list_jobs()
        
        job_list = []
        for job in jobs:
            job_info = {
                'job_id': job.job_id,
                'name': job.name,
                'description': job.description,
                'enabled': job.enabled,
                'priority': job.priority.name,
                'tags': job.tags,
                'owner': job.owner,
                'created_at': job.created_at.isoformat(),
                'last_status': job.last_execution.status.value if job.last_execution else 'never_run'
            }
            
            # Filtrer par statut si demandé
            if status_filter is None or job_info['last_status'] == status_filter:
                job_list.append(job_info)
        
        return job_list
    
    def cleanup_old_executions(self, days_to_keep: int = 30):
        """Nettoyer les anciennes exécutions"""
        cutoff_date = datetime.now() - timedelta(days=days_to_keep)
        
        jobs = self.repository.list_jobs()
        cleaned_count = 0
        
        for job in jobs:
            # Filtrer les anciennes exécutions
            job.execution_history = [
                exec for exec in job.execution_history
                if exec.start_time and exec.start_time > cutoff_date
            ]
            
            self.repository.save_job(job)
            cleaned_count += 1
        
        self.logger.info(f"Nettoyage terminé pour {cleaned_count} jobs")
    
    def export_job_definitions(self, output_path: str):
        """Exporter les définitions de jobs"""
        jobs = self.repository.list_jobs()
        export_data = {
            'export_date': datetime.now().isoformat(),
            'jobs': [job.to_dict() for job in jobs]
        }
        
        with open(output_path, 'w', encoding='utf-8') as f:
            json.dump(export_data, f, indent=2, ensure_ascii=False)
        
        self.logger.info(f"Définitions de jobs exportées vers {output_path}")
    
    def import_job_definitions(self, input_path: str):
        """Importer les définitions de jobs"""
        with open(input_path, 'r', encoding='utf-8') as f:
            import_data = json.load(f)
        
        imported_count = 0
        for job_data in import_data.get('jobs', []):
            try:
                job = ETLJob.from_dict(job_data)
                if self.register_job(job):
                    imported_count += 1
            except Exception as e:
                self.logger.error(f"Erreur lors de l'import du job {job_data.get('job_id')}: {e}")
        
        self.logger.info(f"{imported_count} jobs importés avec succès")
    
    def __del__(self):
        """Nettoyage lors de la destruction"""
        self.stop_scheduler()
