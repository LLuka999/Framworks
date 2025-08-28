"""
Orchestrateur ETL principal pour coordonner les processus d'extraction, transformation et chargement
"""
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional, Callable, Union
import time
import schedule
import json
from pathlib import Path

from config import ETLConfig
from logger import etl_logger
from extractors import ExtractorFactory
from transformers import TransformerPipeline, DataCleaner, DataValidator, DataTransformer
from loaders import LoaderFactory

logger = etl_logger.get_logger("orchestrator")

class ETLJob:
    """Représente un job ETL individuel"""
    
    def __init__(self, job_id: str, name: str, description: str = ""):
        self.job_id = job_id
        self.name = name
        self.description = description
        self.extraction_config = {}
        self.transformation_config = {}
        self.loading_config = {}
        self.dependencies = []
        self.schedule_config = {}
        self.enabled = True
        self.retry_config = {'max_retries': 3, 'delay': 60}
        
    def set_extraction(self, source_type: str, **config):
        """Configurer l'extraction"""
        self.extraction_config = {
            'source_type': source_type,
            **config
        }
        return self
    
    def set_transformation(self, transformations: List[Dict]):
        """Configurer les transformations"""
        self.transformation_config = {
            'transformations': transformations
        }
        return self
    
    def set_loading(self, destination_type: str, **config):
        """Configurer le chargement"""
        self.loading_config = {
            'destination_type': destination_type,
            **config
        }
        return self
    
    def add_dependency(self, job_id: str):
        """Ajouter une dépendance"""
        self.dependencies.append(job_id)
        return self
    
    def set_schedule(self, schedule_type: str, **config):
        """Configurer la planification"""
        self.schedule_config = {
            'type': schedule_type,
            **config
        }
        return self
    
    def set_retry(self, max_retries: int, delay: int):
        """Configurer les tentatives de reprise"""
        self.retry_config = {
            'max_retries': max_retries,
            'delay': delay
        }
        return self

class ETLExecution:
    """Représente une exécution d'un job ETL"""
    
    def __init__(self, job_id: str, execution_id: str):
        self.job_id = job_id
        self.execution_id = execution_id
        self.start_time = None
        self.end_time = None
        self.status = 'pending'  # pending, running, success, failed
        self.error_message = None
        self.metrics = {}
        self.logs = []
    
    def start(self):
        """Démarrer l'exécution"""
        self.start_time = datetime.now()
        self.status = 'running'
    
    def complete(self, success: bool, error_message: str = None, metrics: Dict = None):
        """Terminer l'exécution"""
        self.end_time = datetime.now()
        self.status = 'success' if success else 'failed'
        self.error_message = error_message
        if metrics:
            self.metrics.update(metrics)
    
    def get_duration(self) -> timedelta:
        """Obtenir la durée d'exécution"""
        if self.start_time and self.end_time:
            return self.end_time - self.start_time
        return timedelta(0)

class ETLOrchestrator:
    """Orchestrateur principal pour gérer les jobs ETL"""
    
    def __init__(self):
        self.logger = logger
        self.jobs: Dict[str, ETLJob] = {}
        self.executions: List[ETLExecution] = []
        self.running_jobs: Dict[str, ETLExecution] = {}
        self.scheduler_running = False
        
        # Créer les répertoires nécessaires
        ETLConfig.create_directories()
    
    def add_job(self, job: ETLJob) -> 'ETLOrchestrator':
        """Ajouter un job ETL"""
        self.jobs[job.job_id] = job
        self.logger.info(f"Job ajouté: {job.job_id} - {job.name}")
        return self
    
    def remove_job(self, job_id: str) -> bool:
        """Supprimer un job ETL"""
        if job_id in self.jobs:
            del self.jobs[job_id]
            self.logger.info(f"Job supprimé: {job_id}")
            return True
        return False
    
    def get_job(self, job_id: str) -> Optional[ETLJob]:
        """Obtenir un job par son ID"""
        return self.jobs.get(job_id)
    
    def execute_job(self, job_id: str, **kwargs) -> ETLExecution:
        """Exécuter un job ETL"""
        if job_id not in self.jobs:
            raise ValueError(f"Job non trouvé: {job_id}")
        
        job = self.jobs[job_id]
        execution_id = f"{job_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        execution = ETLExecution(job_id, execution_id)
        
        self.executions.append(execution)
        self.running_jobs[job_id] = execution
        
        try:
            execution.start()
            self.logger.info(f"Démarrage du job: {job.name} (ID: {execution_id})")
            
            # Vérifier les dépendances
            if not self._check_dependencies(job):
                raise Exception("Dépendances non satisfaites")
            
            # Phase d'extraction
            self.logger.info("Phase d'extraction...")
            df = self._execute_extraction(job, **kwargs)
            
            if df is None or df.empty:
                raise Exception("Aucune donnée extraite")
            
            execution.metrics['extracted_rows'] = len(df)
            self.logger.info(f"Extraction terminée: {len(df)} lignes")
            
            # Phase de transformation
            self.logger.info("Phase de transformation...")
            df_transformed = self._execute_transformation(job, df, **kwargs)
            
            execution.metrics['transformed_rows'] = len(df_transformed)
            self.logger.info(f"Transformation terminée: {len(df_transformed)} lignes")
            
            # Phase de chargement
            self.logger.info("Phase de chargement...")
            success = self._execute_loading(job, df_transformed, **kwargs)
            
            if not success:
                raise Exception("Échec du chargement")
            
            execution.metrics['loaded_rows'] = len(df_transformed)
            self.logger.info(f"Chargement terminé: {len(df_transformed)} lignes")
            
            # Succès
            execution.complete(True, metrics=execution.metrics)
            self.logger.info(f"Job terminé avec succès: {job.name} en {execution.get_duration()}")
            
        except Exception as e:
            error_msg = str(e)
            execution.complete(False, error_msg)
            self.logger.error(f"Échec du job {job.name}: {error_msg}")
            
            # Tentatives de reprise
            if kwargs.get('auto_retry', True):
                self._handle_retry(job, execution, **kwargs)
        
        finally:
            if job_id in self.running_jobs:
                del self.running_jobs[job_id]
        
        return execution
    
    def _execute_extraction(self, job: ETLJob, **kwargs) -> pd.DataFrame:
        """Exécuter la phase d'extraction"""
        config = job.extraction_config
        source_type = config.get('source_type')
        
        if not source_type:
            raise ValueError("Type de source non spécifié")
        
        # Créer l'extracteur
        extractor = ExtractorFactory.create_extractor(source_type)
        
        # Exécuter l'extraction selon le type
        if source_type == 'file':
            file_type = config.get('file_type', 'csv')
            file_path = config.get('file_path')
            
            if file_type == 'csv':
                return extractor.extract_csv(file_path, **config)
            elif file_type == 'excel':
                return extractor.extract_excel(file_path, **config)
            elif file_type == 'json':
                return extractor.extract_json(file_path, **config)
            elif file_type == 'xml':
                return extractor.extract_xml(file_path, **config)
        
        elif source_type == 'database':
            if 'query' in config:
                return extractor.extract_sql(config['query'], config.get('db_type', 'postgresql'), **config)
            elif 'table_name' in config:
                return extractor.extract_table(config['table_name'], config.get('db_type', 'postgresql'), **config)
        
        elif source_type == 'mongodb':
            return extractor.extract_collection(config['collection_name'], config.get('query', {}), **config)
        
        elif source_type == 'api':
            return extractor.extract_api(config['url'], config.get('method', 'GET'), **config)
        
        elif source_type == 's3':
            return extractor.extract_s3_file(config['key'], config.get('file_type', 'csv'), **config)
        
        else:
            raise ValueError(f"Type de source non supporté: {source_type}")
    
    def _execute_transformation(self, job: ETLJob, df: pd.DataFrame, **kwargs) -> pd.DataFrame:
        """Exécuter la phase de transformation"""
        config = job.transformation_config
        transformations = config.get('transformations', [])
        
        if not transformations:
            self.logger.info("Aucune transformation configurée")
            return df
        
        # Créer le pipeline de transformation
        pipeline = TransformerPipeline()
        
        # Ajouter les étapes de transformation
        for transform_config in transformations:
            transformer_type = transform_config.get('type')
            method = transform_config.get('method')
            params = transform_config.get('params', {})
            
            # Créer le transformateur approprié
            if transformer_type == 'cleaner':
                transformer = DataCleaner()
            elif transformer_type == 'validator':
                transformer = DataValidator()
            elif transformer_type == 'transformer':
                transformer = DataTransformer()
            else:
                raise ValueError(f"Type de transformateur non supporté: {transformer_type}")
            
            # Ajouter l'étape au pipeline
            pipeline.add_step(transformer, method, **params)
        
        # Exécuter le pipeline
        return pipeline.execute(df)
    
    def _execute_loading(self, job: ETLJob, df: pd.DataFrame, **kwargs) -> bool:
        """Exécuter la phase de chargement"""
        config = job.loading_config
        destination_type = config.get('destination_type')
        
        if not destination_type:
            raise ValueError("Type de destination non spécifié")
        
        # Créer le chargeur
        loader = LoaderFactory.create_loader(destination_type)
        
        # Exécuter le chargement selon le type
        if destination_type == 'file':
            file_type = config.get('file_type', 'csv')
            file_path = config.get('file_path')
            
            if file_type == 'csv':
                return loader.load_csv(df, file_path, **config)
            elif file_type == 'excel':
                return loader.load_excel(df, file_path, **config)
            elif file_type == 'json':
                return loader.load_json(df, file_path, **config)
            elif file_type == 'parquet':
                return loader.load_parquet(df, file_path, **config)
        
        elif destination_type == 'database':
            table_name = config.get('table_name')
            return loader.load_to_sql(df, table_name, config.get('db_type', 'postgresql'), **config)
        
        elif destination_type == 'mongodb':
            collection_name = config.get('collection_name')
            return loader.load_to_collection(df, collection_name, **config)
        
        elif destination_type == 'api':
            endpoint = config.get('endpoint')
            return loader.load_to_api(df, endpoint, **config)
        
        elif destination_type == 's3':
            key = config.get('key')
            return loader.load_to_s3(df, key, config.get('file_format', 'csv'), **config)
        
        else:
            raise ValueError(f"Type de destination non supporté: {destination_type}")
    
    def _check_dependencies(self, job: ETLJob) -> bool:
        """Vérifier les dépendances d'un job"""
        for dep_job_id in job.dependencies:
            # Vérifier si le job dépendant a été exécuté avec succès récemment
            recent_executions = [
                exec for exec in self.executions
                if exec.job_id == dep_job_id and exec.status == 'success'
            ]
            
            if not recent_executions:
                self.logger.error(f"Dépendance non satisfaite: {dep_job_id}")
                return False
            
            # Vérifier si l'exécution est récente (dans les 24h par défaut)
            latest_execution = max(recent_executions, key=lambda x: x.end_time)
            max_age = timedelta(hours=24)  # Configurable
            
            if datetime.now() - latest_execution.end_time > max_age:
                self.logger.error(f"Dépendance trop ancienne: {dep_job_id}")
                return False
        
        return True
    
    def _handle_retry(self, job: ETLJob, failed_execution: ETLExecution, **kwargs):
        """Gérer les tentatives de reprise"""
        retry_config = job.retry_config
        max_retries = retry_config.get('max_retries', 3)
        delay = retry_config.get('delay', 60)
        
        # Compter les tentatives précédentes
        retry_count = len([
            exec for exec in self.executions
            if exec.job_id == job.job_id and 
               exec.start_time >= failed_execution.start_time - timedelta(hours=1)
        ]) - 1
        
        if retry_count < max_retries:
            self.logger.info(f"Tentative de reprise {retry_count + 1}/{max_retries} dans {delay}s")
            time.sleep(delay)
            self.execute_job(job.job_id, auto_retry=False, **kwargs)
        else:
            self.logger.error(f"Nombre maximum de tentatives atteint pour {job.job_id}")
    
    def execute_jobs_in_order(self, job_ids: List[str], **kwargs) -> List[ETLExecution]:
        """Exécuter plusieurs jobs dans l'ordre"""
        executions = []
        
        for job_id in job_ids:
            execution = self.execute_job(job_id, **kwargs)
            executions.append(execution)
            
            # Arrêter si un job échoue (sauf si continue_on_error=True)
            if execution.status == 'failed' and not kwargs.get('continue_on_error', False):
                self.logger.error(f"Arrêt de l'exécution à cause de l'échec de {job_id}")
                break
        
        return executions
    
    def setup_scheduler(self):
        """Configurer le planificateur"""
        schedule.clear()
        
        for job in self.jobs.values():
            if not job.enabled or not job.schedule_config:
                continue
            
            schedule_config = job.schedule_config
            schedule_type = schedule_config.get('type')
            
            if schedule_type == 'daily':
                time_str = schedule_config.get('time', '00:00')
                schedule.every().day.at(time_str).do(self._scheduled_job, job.job_id)
                
            elif schedule_type == 'hourly':
                schedule.every().hour.do(self._scheduled_job, job.job_id)
                
            elif schedule_type == 'weekly':
                day = schedule_config.get('day', 'monday')
                time_str = schedule_config.get('time', '00:00')
                getattr(schedule.every(), day).at(time_str).do(self._scheduled_job, job.job_id)
                
            elif schedule_type == 'interval':
                interval = schedule_config.get('interval', 60)  # minutes
                schedule.every(interval).minutes.do(self._scheduled_job, job.job_id)
        
        self.logger.info(f"Planificateur configuré pour {len(schedule.jobs)} jobs")
    
    def _scheduled_job(self, job_id: str):
        """Exécuter un job planifié"""
        try:
            self.logger.info(f"Exécution planifiée du job: {job_id}")
            self.execute_job(job_id)
        except Exception as e:
            self.logger.error(f"Erreur lors de l'exécution planifiée de {job_id}: {e}")
    
    def start_scheduler(self):
        """Démarrer le planificateur"""
        self.scheduler_running = True
        self.logger.info("Planificateur démarré")
        
        while self.scheduler_running:
            schedule.run_pending()
            time.sleep(1)
    
    def stop_scheduler(self):
        """Arrêter le planificateur"""
        self.scheduler_running = False
        self.logger.info("Planificateur arrêté")
    
    def get_job_status(self, job_id: str = None) -> Dict:
        """Obtenir le statut des jobs"""
        if job_id:
            job = self.jobs.get(job_id)
            if not job:
                return {}
            
            recent_executions = [
                exec for exec in self.executions
                if exec.job_id == job_id
            ]
            recent_executions.sort(key=lambda x: x.start_time, reverse=True)
            
            return {
                'job': {
                    'id': job.job_id,
                    'name': job.name,
                    'enabled': job.enabled
                },
                'last_execution': recent_executions[0].__dict__ if recent_executions else None,
                'running': job_id in self.running_jobs
            }
        else:
            # Statut de tous les jobs
            status = {}
            for job_id in self.jobs:
                status[job_id] = self.get_job_status(job_id)
            return status
    
    def save_jobs_config(self, file_path: str):
        """Sauvegarder la configuration des jobs"""
        config = {}
        for job_id, job in self.jobs.items():
            config[job_id] = {
                'name': job.name,
                'description': job.description,
                'extraction_config': job.extraction_config,
                'transformation_config': job.transformation_config,
                'loading_config': job.loading_config,
                'dependencies': job.dependencies,
                'schedule_config': job.schedule_config,
                'enabled': job.enabled,
                'retry_config': job.retry_config
            }
        
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(config, f, indent=2, ensure_ascii=False)
        
        self.logger.info(f"Configuration sauvegardée: {file_path}")
    
    def load_jobs_config(self, file_path: str):
        """Charger la configuration des jobs"""
        with open(file_path, 'r', encoding='utf-8') as f:
            config = json.load(f)
        
        for job_id, job_config in config.items():
            job = ETLJob(job_id, job_config['name'], job_config.get('description', ''))
            job.extraction_config = job_config.get('extraction_config', {})
            job.transformation_config = job_config.get('transformation_config', {})
            job.loading_config = job_config.get('loading_config', {})
            job.dependencies = job_config.get('dependencies', [])
            job.schedule_config = job_config.get('schedule_config', {})
            job.enabled = job_config.get('enabled', True)
            job.retry_config = job_config.get('retry_config', {'max_retries': 3, 'delay': 60})
            
            self.jobs[job_id] = job
        
        self.logger.info(f"Configuration chargée: {len(self.jobs)} jobs")

# Instance globale
etl_orchestrator = ETLOrchestrator()
