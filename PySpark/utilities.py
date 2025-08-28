"""
Utilitaires ETL PySpark pour monitoring, qualité des données et notifications
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import *
import smtplib
import json
import time
import psutil
import requests
from typing import Dict, List, Any, Optional, Union, Callable
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from email.mime.text import MimeText
from email.mime.multipart import MimeMultipart
from pathlib import Path
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from io import BytesIO
import base64

from config import PySparkETLConfig
from logger import get_logger, log_dataframe_info

logger = get_logger("utilities")

@dataclass
class DataQualityRule:
    """Règle de qualité des données"""
    name: str
    description: str
    rule_type: str  # null_check, range_check, format_check, custom
    column: str
    parameters: Dict[str, Any] = field(default_factory=dict)
    severity: str = "ERROR"  # ERROR, WARNING, INFO
    enabled: bool = True

@dataclass
class DataQualityResult:
    """Résultat d'une vérification de qualité"""
    rule_name: str
    column: str
    status: str  # PASSED, FAILED, WARNING
    total_rows: int
    failed_rows: int
    success_rate: float
    details: Dict[str, Any] = field(default_factory=dict)
    execution_time: float = 0.0

class DataQualityChecker:
    """Vérificateur de qualité des données avec PySpark"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.logger = logger
        self.rules: List[DataQualityRule] = []
    
    def add_rule(self, rule: DataQualityRule):
        """Ajouter une règle de qualité"""
        self.rules.append(rule)
        self.logger.info(f"Règle ajoutée: {rule.name}")
    
    def add_null_check(self, column: str, max_null_percentage: float = 0.0, 
                       severity: str = "ERROR", name: str = None):
        """Ajouter une vérification de valeurs nulles"""
        rule = DataQualityRule(
            name=name or f"null_check_{column}",
            description=f"Vérification des valeurs nulles dans {column}",
            rule_type="null_check",
            column=column,
            parameters={'max_null_percentage': max_null_percentage},
            severity=severity
        )
        self.add_rule(rule)
    
    def add_range_check(self, column: str, min_value: Union[int, float], 
                        max_value: Union[int, float], severity: str = "ERROR", name: str = None):
        """Ajouter une vérification de plage de valeurs"""
        rule = DataQualityRule(
            name=name or f"range_check_{column}",
            description=f"Vérification de plage pour {column} entre {min_value} et {max_value}",
            rule_type="range_check",
            column=column,
            parameters={'min_value': min_value, 'max_value': max_value},
            severity=severity
        )
        self.add_rule(rule)
    
    def add_format_check(self, column: str, pattern: str, severity: str = "ERROR", name: str = None):
        """Ajouter une vérification de format (regex)"""
        rule = DataQualityRule(
            name=name or f"format_check_{column}",
            description=f"Vérification de format pour {column} avec pattern {pattern}",
            rule_type="format_check",
            column=column,
            parameters={'pattern': pattern},
            severity=severity
        )
        self.add_rule(rule)
    
    def add_uniqueness_check(self, column: str, severity: str = "ERROR", name: str = None):
        """Ajouter une vérification d'unicité"""
        rule = DataQualityRule(
            name=name or f"uniqueness_check_{column}",
            description=f"Vérification d'unicité pour {column}",
            rule_type="uniqueness_check",
            column=column,
            severity=severity
        )
        self.add_rule(rule)
    
    def add_custom_check(self, name: str, column: str, condition: str, 
                         description: str = "", severity: str = "ERROR"):
        """Ajouter une vérification personnalisée"""
        rule = DataQualityRule(
            name=name,
            description=description or f"Vérification personnalisée pour {column}",
            rule_type="custom_check",
            column=column,
            parameters={'condition': condition},
            severity=severity
        )
        self.add_rule(rule)
    
    def check_quality(self, df: DataFrame) -> List[DataQualityResult]:
        """Exécuter toutes les vérifications de qualité"""
        results = []
        total_rows = df.count()
        
        self.logger.info(f"Début de la vérification de qualité sur {total_rows} lignes")
        
        for rule in self.rules:
            if not rule.enabled:
                continue
            
            start_time = time.time()
            result = self._execute_rule(df, rule, total_rows)
            result.execution_time = time.time() - start_time
            
            results.append(result)
            
            self.logger.info(f"Règle {rule.name}: {result.status} "
                           f"({result.success_rate:.2f}% réussite)")
        
        return results
    
    def _execute_rule(self, df: DataFrame, rule: DataQualityRule, total_rows: int) -> DataQualityResult:
        """Exécuter une règle spécifique"""
        try:
            if rule.rule_type == "null_check":
                return self._check_nulls(df, rule, total_rows)
            elif rule.rule_type == "range_check":
                return self._check_range(df, rule, total_rows)
            elif rule.rule_type == "format_check":
                return self._check_format(df, rule, total_rows)
            elif rule.rule_type == "uniqueness_check":
                return self._check_uniqueness(df, rule, total_rows)
            elif rule.rule_type == "custom_check":
                return self._check_custom(df, rule, total_rows)
            else:
                raise ValueError(f"Type de règle non supporté: {rule.rule_type}")
                
        except Exception as e:
            self.logger.error(f"Erreur lors de l'exécution de la règle {rule.name}: {e}")
            return DataQualityResult(
                rule_name=rule.name,
                column=rule.column,
                status="FAILED",
                total_rows=total_rows,
                failed_rows=total_rows,
                success_rate=0.0,
                details={'error': str(e)}
            )
    
    def _check_nulls(self, df: DataFrame, rule: DataQualityRule, total_rows: int) -> DataQualityResult:
        """Vérification des valeurs nulles"""
        null_count = df.filter(col(rule.column).isNull()).count()
        null_percentage = (null_count / total_rows) * 100
        max_allowed = rule.parameters.get('max_null_percentage', 0.0)
        
        status = "PASSED" if null_percentage <= max_allowed else "FAILED"
        if status == "FAILED" and rule.severity == "WARNING":
            status = "WARNING"
        
        return DataQualityResult(
            rule_name=rule.name,
            column=rule.column,
            status=status,
            total_rows=total_rows,
            failed_rows=null_count,
            success_rate=((total_rows - null_count) / total_rows) * 100,
            details={
                'null_count': null_count,
                'null_percentage': null_percentage,
                'max_allowed_percentage': max_allowed
            }
        )
    
    def _check_range(self, df: DataFrame, rule: DataQualityRule, total_rows: int) -> DataQualityResult:
        """Vérification de plage de valeurs"""
        min_val = rule.parameters['min_value']
        max_val = rule.parameters['max_value']
        
        out_of_range = df.filter(
            (col(rule.column) < min_val) | (col(rule.column) > max_val)
        ).count()
        
        status = "PASSED" if out_of_range == 0 else "FAILED"
        if status == "FAILED" and rule.severity == "WARNING":
            status = "WARNING"
        
        return DataQualityResult(
            rule_name=rule.name,
            column=rule.column,
            status=status,
            total_rows=total_rows,
            failed_rows=out_of_range,
            success_rate=((total_rows - out_of_range) / total_rows) * 100,
            details={
                'out_of_range_count': out_of_range,
                'min_value': min_val,
                'max_value': max_val
            }
        )
    
    def _check_format(self, df: DataFrame, rule: DataQualityRule, total_rows: int) -> DataQualityResult:
        """Vérification de format avec regex"""
        pattern = rule.parameters['pattern']
        
        invalid_format = df.filter(
            ~col(rule.column).rlike(pattern)
        ).count()
        
        status = "PASSED" if invalid_format == 0 else "FAILED"
        if status == "FAILED" and rule.severity == "WARNING":
            status = "WARNING"
        
        return DataQualityResult(
            rule_name=rule.name,
            column=rule.column,
            status=status,
            total_rows=total_rows,
            failed_rows=invalid_format,
            success_rate=((total_rows - invalid_format) / total_rows) * 100,
            details={
                'invalid_format_count': invalid_format,
                'pattern': pattern
            }
        )
    
    def _check_uniqueness(self, df: DataFrame, rule: DataQualityRule, total_rows: int) -> DataQualityResult:
        """Vérification d'unicité"""
        unique_count = df.select(rule.column).distinct().count()
        duplicates = total_rows - unique_count
        
        status = "PASSED" if duplicates == 0 else "FAILED"
        if status == "FAILED" and rule.severity == "WARNING":
            status = "WARNING"
        
        return DataQualityResult(
            rule_name=rule.name,
            column=rule.column,
            status=status,
            total_rows=total_rows,
            failed_rows=duplicates,
            success_rate=(unique_count / total_rows) * 100,
            details={
                'unique_count': unique_count,
                'duplicate_count': duplicates
            }
        )
    
    def _check_custom(self, df: DataFrame, rule: DataQualityRule, total_rows: int) -> DataQualityResult:
        """Vérification personnalisée"""
        condition = rule.parameters['condition']
        
        # Évaluer la condition (attention: eval peut être dangereux en production)
        failed_count = df.filter(~expr(condition)).count()
        
        status = "PASSED" if failed_count == 0 else "FAILED"
        if status == "FAILED" and rule.severity == "WARNING":
            status = "WARNING"
        
        return DataQualityResult(
            rule_name=rule.name,
            column=rule.column,
            status=status,
            total_rows=total_rows,
            failed_rows=failed_count,
            success_rate=((total_rows - failed_count) / total_rows) * 100,
            details={
                'condition': condition,
                'failed_count': failed_count
            }
        )
    
    def generate_quality_report(self, results: List[DataQualityResult]) -> Dict[str, Any]:
        """Générer un rapport de qualité des données"""
        total_rules = len(results)
        passed_rules = len([r for r in results if r.status == "PASSED"])
        failed_rules = len([r for r in results if r.status == "FAILED"])
        warning_rules = len([r for r in results if r.status == "WARNING"])
        
        overall_score = (passed_rules / total_rules) * 100 if total_rules > 0 else 0
        
        report = {
            'timestamp': datetime.now().isoformat(),
            'summary': {
                'total_rules': total_rules,
                'passed_rules': passed_rules,
                'failed_rules': failed_rules,
                'warning_rules': warning_rules,
                'overall_score': overall_score
            },
            'details': []
        }
        
        for result in results:
            report['details'].append({
                'rule_name': result.rule_name,
                'column': result.column,
                'status': result.status,
                'success_rate': result.success_rate,
                'total_rows': result.total_rows,
                'failed_rows': result.failed_rows,
                'execution_time': result.execution_time,
                'details': result.details
            })
        
        return report

class PerformanceMonitor:
    """Moniteur de performance pour les jobs PySpark"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.logger = logger
        self.metrics = {}
        self.start_time = None
    
    def start_monitoring(self, job_name: str):
        """Démarrer le monitoring d'un job"""
        self.start_time = time.time()
        self.metrics[job_name] = {
            'start_time': datetime.now(),
            'spark_metrics': self._get_spark_metrics(),
            'system_metrics': self._get_system_metrics()
        }
        
        self.logger.info(f"Monitoring démarré pour {job_name}")
    
    def stop_monitoring(self, job_name: str, df: DataFrame = None):
        """Arrêter le monitoring et générer le rapport"""
        if job_name not in self.metrics:
            self.logger.warning(f"Aucun monitoring en cours pour {job_name}")
            return None
        
        end_time = time.time()
        duration = end_time - self.start_time
        
        metrics = self.metrics[job_name]
        metrics.update({
            'end_time': datetime.now(),
            'duration_seconds': duration,
            'end_spark_metrics': self._get_spark_metrics(),
            'end_system_metrics': self._get_system_metrics()
        })
        
        if df:
            metrics['data_metrics'] = self._get_data_metrics(df)
        
        report = self._generate_performance_report(job_name, metrics)
        self.logger.info(f"Monitoring terminé pour {job_name} - Durée: {duration:.2f}s")
        
        return report
    
    def _get_spark_metrics(self) -> Dict[str, Any]:
        """Récupérer les métriques Spark"""
        sc = self.spark.sparkContext
        
        return {
            'application_id': sc.applicationId,
            'application_name': sc.appName,
            'default_parallelism': sc.defaultParallelism,
            'active_jobs': len(sc.statusTracker().getActiveJobIds()),
            'active_stages': len(sc.statusTracker().getActiveStageIds()),
            'executors': len(sc.statusTracker().getExecutorInfos())
        }
    
    def _get_system_metrics(self) -> Dict[str, Any]:
        """Récupérer les métriques système"""
        return {
            'cpu_percent': psutil.cpu_percent(),
            'memory_percent': psutil.virtual_memory().percent,
            'memory_available_gb': psutil.virtual_memory().available / (1024**3),
            'disk_usage_percent': psutil.disk_usage('/').percent
        }
    
    def _get_data_metrics(self, df: DataFrame) -> Dict[str, Any]:
        """Récupérer les métriques des données"""
        return {
            'row_count': df.count(),
            'column_count': len(df.columns),
            'partitions': df.rdd.getNumPartitions(),
            'schema': str(df.schema),
            'is_cached': df.is_cached
        }
    
    def _generate_performance_report(self, job_name: str, metrics: Dict[str, Any]) -> Dict[str, Any]:
        """Générer le rapport de performance"""
        return {
            'job_name': job_name,
            'timestamp': datetime.now().isoformat(),
            'performance': metrics,
            'recommendations': self._generate_recommendations(metrics)
        }
    
    def _generate_recommendations(self, metrics: Dict[str, Any]) -> List[str]:
        """Générer des recommandations d'optimisation"""
        recommendations = []
        
        duration = metrics.get('duration_seconds', 0)
        if duration > 300:  # Plus de 5 minutes
            recommendations.append("Job long: considérer l'optimisation des requêtes")
        
        data_metrics = metrics.get('data_metrics', {})
        partitions = data_metrics.get('partitions', 0)
        row_count = data_metrics.get('row_count', 0)
        
        if partitions > 0 and row_count > 0:
            rows_per_partition = row_count / partitions
            if rows_per_partition < 10000:
                recommendations.append("Trop de partitions: considérer coalesce()")
            elif rows_per_partition > 1000000:
                recommendations.append("Partitions trop grandes: considérer repartition()")
        
        system_metrics = metrics.get('end_system_metrics', {})
        memory_percent = system_metrics.get('memory_percent', 0)
        if memory_percent > 85:
            recommendations.append("Utilisation mémoire élevée: ajuster spark.executor.memory")
        
        return recommendations

class DataProfiler:
    """Profileur de données pour analyser les DataFrames"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.logger = logger
    
    def profile_dataframe(self, df: DataFrame, sample_size: int = 10000) -> Dict[str, Any]:
        """Profiler un DataFrame complet"""
        self.logger.info(f"Début du profilage de données")
        
        # Échantillonnage pour les analyses détaillées
        sample_df = df.sample(False, min(1.0, sample_size / df.count())) if df.count() > sample_size else df
        
        profile = {
            'timestamp': datetime.now().isoformat(),
            'basic_stats': self._get_basic_stats(df),
            'column_profiles': self._profile_columns(df, sample_df),
            'correlations': self._calculate_correlations(sample_df),
            'data_quality_issues': self._detect_quality_issues(df)
        }
        
        self.logger.info("Profilage terminé")
        return profile
    
    def _get_basic_stats(self, df: DataFrame) -> Dict[str, Any]:
        """Statistiques de base du DataFrame"""
        return {
            'row_count': df.count(),
            'column_count': len(df.columns),
            'partitions': df.rdd.getNumPartitions(),
            'schema': [{'name': field.name, 'type': str(field.dataType)} for field in df.schema.fields],
            'memory_usage_mb': (df.rdd.map(lambda row: len(str(row))).sum() / (1024*1024)) if df.count() > 0 else 0
        }
    
    def _profile_columns(self, df: DataFrame, sample_df: DataFrame) -> Dict[str, Dict[str, Any]]:
        """Profiler chaque colonne individuellement"""
        profiles = {}
        
        for col_name in df.columns:
            col_type = dict(df.dtypes)[col_name]
            
            profile = {
                'type': col_type,
                'null_count': df.filter(col(col_name).isNull()).count(),
                'null_percentage': (df.filter(col(col_name).isNull()).count() / df.count()) * 100,
                'distinct_count': df.select(col_name).distinct().count()
            }
            
            # Statistiques spécifiques au type
            if col_type in ['int', 'bigint', 'float', 'double']:
                stats = df.select(col_name).describe().collect()
                stats_dict = {row['summary']: float(row[col_name]) if row[col_name] else None for row in stats}
                profile.update({
                    'min': stats_dict.get('min'),
                    'max': stats_dict.get('max'),
                    'mean': stats_dict.get('mean'),
                    'stddev': stats_dict.get('stddev')
                })
                
                # Histogramme pour les colonnes numériques (échantillon)
                if sample_df.count() > 0:
                    values = [row[col_name] for row in sample_df.select(col_name).collect() if row[col_name] is not None]
                    if values:
                        profile['histogram'] = self._create_histogram(values)
            
            elif col_type == 'string':
                # Statistiques pour les chaînes
                non_null_df = df.filter(col(col_name).isNotNull())
                if non_null_df.count() > 0:
                    length_stats = non_null_df.select(length(col(col_name)).alias('length')).describe().collect()
                    length_dict = {row['summary']: float(row['length']) if row['length'] else None for row in length_stats}
                    profile.update({
                        'min_length': int(length_dict.get('min', 0)),
                        'max_length': int(length_dict.get('max', 0)),
                        'avg_length': length_dict.get('mean', 0)
                    })
                    
                    # Top valeurs (échantillon)
                    top_values = sample_df.groupBy(col_name).count() \
                        .orderBy(desc('count')).limit(10).collect()
                    profile['top_values'] = [(row[col_name], row['count']) for row in top_values]
            
            profiles[col_name] = profile
        
        return profiles
    
    def _create_histogram(self, values: List[Union[int, float]], bins: int = 10) -> Dict[str, Any]:
        """Créer un histogramme simple"""
        if not values:
            return {}
        
        min_val, max_val = min(values), max(values)
        if min_val == max_val:
            return {'bins': [min_val], 'counts': [len(values)]}
        
        bin_width = (max_val - min_val) / bins
        bin_edges = [min_val + i * bin_width for i in range(bins + 1)]
        counts = [0] * bins
        
        for value in values:
            bin_idx = min(int((value - min_val) / bin_width), bins - 1)
            counts[bin_idx] += 1
        
        return {
            'bins': bin_edges,
            'counts': counts
        }
    
    def _calculate_correlations(self, sample_df: DataFrame) -> Dict[str, Any]:
        """Calculer les corrélations entre colonnes numériques"""
        numeric_cols = [col_name for col_name, col_type in sample_df.dtypes 
                       if col_type in ['int', 'bigint', 'float', 'double']]
        
        if len(numeric_cols) < 2:
            return {}
        
        correlations = {}
        for i, col1 in enumerate(numeric_cols):
            for col2 in numeric_cols[i+1:]:
                try:
                    corr = sample_df.stat.corr(col1, col2)
                    correlations[f"{col1}_vs_{col2}"] = corr
                except:
                    pass
        
        return correlations
    
    def _detect_quality_issues(self, df: DataFrame) -> List[Dict[str, Any]]:
        """Détecter les problèmes de qualité potentiels"""
        issues = []
        
        for col_name in df.columns:
            # Vérifier les valeurs nulles élevées
            null_count = df.filter(col(col_name).isNull()).count()
            null_percentage = (null_count / df.count()) * 100
            
            if null_percentage > 50:
                issues.append({
                    'type': 'high_null_percentage',
                    'column': col_name,
                    'severity': 'high',
                    'description': f"Colonne {col_name} a {null_percentage:.1f}% de valeurs nulles"
                })
            
            # Vérifier la cardinalité
            distinct_count = df.select(col_name).distinct().count()
            total_count = df.count()
            
            if distinct_count == 1:
                issues.append({
                    'type': 'constant_column',
                    'column': col_name,
                    'severity': 'medium',
                    'description': f"Colonne {col_name} a une seule valeur unique"
                })
            elif distinct_count == total_count and total_count > 1000:
                issues.append({
                    'type': 'unique_column',
                    'column': col_name,
                    'severity': 'low',
                    'description': f"Colonne {col_name} a toutes valeurs uniques (possible identifiant)"
                })
        
        return issues
    
    def generate_profile_report(self, profile: Dict[str, Any], output_path: str = None):
        """Générer un rapport de profilage lisible"""
        report_lines = []
        report_lines.append("=== RAPPORT DE PROFILAGE DES DONNÉES ===\n")
        report_lines.append(f"Généré le: {profile['timestamp']}\n")
        
        # Statistiques générales
        basic = profile['basic_stats']
        report_lines.append("--- STATISTIQUES GÉNÉRALES ---")
        report_lines.append(f"Nombre de lignes: {basic['row_count']:,}")
        report_lines.append(f"Nombre de colonnes: {basic['column_count']}")
        report_lines.append(f"Partitions: {basic['partitions']}")
        report_lines.append(f"Utilisation mémoire: {basic['memory_usage_mb']:.2f} MB\n")
        
        # Profils des colonnes
        report_lines.append("--- PROFILS DES COLONNES ---")
        for col_name, col_profile in profile['column_profiles'].items():
            report_lines.append(f"\n{col_name} ({col_profile['type']}):")
            report_lines.append(f"  - Valeurs nulles: {col_profile['null_count']:,} ({col_profile['null_percentage']:.1f}%)")
            report_lines.append(f"  - Valeurs distinctes: {col_profile['distinct_count']:,}")
            
            if 'min' in col_profile:
                report_lines.append(f"  - Min: {col_profile['min']}, Max: {col_profile['max']}")
                report_lines.append(f"  - Moyenne: {col_profile['mean']:.2f}, Écart-type: {col_profile['stddev']:.2f}")
            
            if 'top_values' in col_profile:
                top_values = col_profile['top_values'][:5]
                report_lines.append(f"  - Top valeurs: {top_values}")
        
        # Problèmes de qualité
        if profile['data_quality_issues']:
            report_lines.append("\n--- PROBLÈMES DE QUALITÉ DÉTECTÉS ---")
            for issue in profile['data_quality_issues']:
                report_lines.append(f"⚠️  {issue['description']} (Sévérité: {issue['severity']})")
        
        report_text = "\n".join(report_lines)
        
        if output_path:
            with open(output_path, 'w', encoding='utf-8') as f:
                f.write(report_text)
            self.logger.info(f"Rapport sauvegardé: {output_path}")
        
        return report_text

class Notifier:
    """Système de notifications pour les jobs ETL"""
    
    def __init__(self):
        self.logger = logger
        self.email_config = PySparkETLConfig.EMAIL_CONFIG
    
    def send_email(self, to_emails: List[str], subject: str, body: str, 
                   html_body: str = None, attachments: List[str] = None) -> bool:
        """Envoyer un email"""
        try:
            msg = MimeMultipart('alternative')
            msg['Subject'] = subject
            msg['From'] = self.email_config['username']
            msg['To'] = ', '.join(to_emails)
            
            # Corps du message
            msg.attach(MimeText(body, 'plain', 'utf-8'))
            if html_body:
                msg.attach(MimeText(html_body, 'html', 'utf-8'))
            
            # Pièces jointes
            if attachments:
                for file_path in attachments:
                    with open(file_path, 'rb') as f:
                        attachment = MimeText(f.read())
                        attachment.add_header('Content-Disposition', 
                                            f'attachment; filename={Path(file_path).name}')
                        msg.attach(attachment)
            
            # Envoi
            server = smtplib.SMTP(self.email_config['smtp_server'], self.email_config['smtp_port'])
            if self.email_config['use_tls']:
                server.starttls()
            server.login(self.email_config['username'], self.email_config['password'])
            server.send_message(msg)
            server.quit()
            
            self.logger.info(f"Email envoyé avec succès à {to_emails}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'envoi d'email: {e}")
            return False
    
    def send_slack_notification(self, webhook_url: str, message: str, 
                               channel: str = None, username: str = "ETL Bot") -> bool:
        """Envoyer une notification Slack"""
        try:
            payload = {
                'text': message,
                'username': username
            }
            
            if channel:
                payload['channel'] = channel
            
            response = requests.post(webhook_url, json=payload, timeout=10)
            response.raise_for_status()
            
            self.logger.info("Notification Slack envoyée avec succès")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'envoi Slack: {e}")
            return False
    
    def send_teams_notification(self, webhook_url: str, title: str, message: str, 
                               color: str = "good") -> bool:
        """Envoyer une notification Microsoft Teams"""
        try:
            payload = {
                "@type": "MessageCard",
                "@context": "https://schema.org/extensions",
                "summary": title,
                "themeColor": color,
                "sections": [{
                    "activityTitle": title,
                    "text": message
                }]
            }
            
            response = requests.post(webhook_url, json=payload, timeout=10)
            response.raise_for_status()
            
            self.logger.info("Notification Teams envoyée avec succès")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'envoi Teams: {e}")
            return False
    
    def notify_job_completion(self, job_name: str, status: str, duration: float, 
                             rows_processed: int, recipients: List[str], 
                             notification_type: str = "email", **kwargs) -> bool:
        """Notifier la fin d'un job"""
        
        # Préparer le message
        status_emoji = "✅" if status == "SUCCESS" else "❌"
        subject = f"{status_emoji} ETL Job {status}: {job_name}"
        
        message = f"""
Job ETL terminé
        
Nom du job: {job_name}
Statut: {status}
Durée: {duration:.2f} secondes
Lignes traitées: {rows_processed:,}
Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
        """
        
        if kwargs.get('error_message'):
            message += f"\nErreur: {kwargs['error_message']}"
        
        # Envoyer selon le type
        if notification_type == "email":
            return self.send_email(recipients, subject, message)
        elif notification_type == "slack":
            webhook_url = kwargs.get('slack_webhook')
            if webhook_url:
                return self.send_slack_notification(webhook_url, f"{subject}\n{message}")
        elif notification_type == "teams":
            webhook_url = kwargs.get('teams_webhook')
            if webhook_url:
                color = "good" if status == "SUCCESS" else "attention"
                return self.send_teams_notification(webhook_url, subject, message, color)
        
        return False

class AuditTrail:
    """Piste d'audit pour tracer les opérations ETL"""
    
    def __init__(self, spark: SparkSession, storage_path: str = None):
        self.spark = spark
        self.storage_path = storage_path or str(PySparkETLConfig.BASE_DIR / "audit")
        Path(self.storage_path).mkdir(parents=True, exist_ok=True)
        self.logger = logger
    
    def log_operation(self, operation_type: str, details: Dict[str, Any], 
                     user: str = "system", job_id: str = None):
        """Enregistrer une opération dans le journal d'audit"""
        audit_record = {
            'timestamp': datetime.now().isoformat(),
            'operation_type': operation_type,
            'user': user,
            'job_id': job_id,
            'details': details,
            'session_id': self.spark.sparkContext.applicationId
        }
        
        # Sauvegarder dans un fichier partitionné par date
        date_str = datetime.now().strftime('%Y-%m-%d')
        audit_file = Path(self.storage_path) / f"audit_{date_str}.jsonl"
        
        with open(audit_file, 'a', encoding='utf-8') as f:
            f.write(json.dumps(audit_record, ensure_ascii=False) + '\n')
        
        self.logger.info(f"Opération auditée: {operation_type} par {user}")
    
    def log_data_access(self, source: str, operation: str, user: str = "system", 
                       rows_affected: int = None, job_id: str = None):
        """Enregistrer un accès aux données"""
        details = {
            'source': source,
            'operation': operation,
            'rows_affected': rows_affected
        }
        
        self.log_operation('data_access', details, user, job_id)
    
    def log_schema_change(self, table: str, old_schema: str, new_schema: str, 
                         user: str = "system", job_id: str = None):
        """Enregistrer un changement de schéma"""
        details = {
            'table': table,
            'old_schema': old_schema,
            'new_schema': new_schema
        }
        
        self.log_operation('schema_change', details, user, job_id)
    
    def log_job_execution(self, job_id: str, status: str, duration: float, 
                         rows_processed: int, user: str = "system"):
        """Enregistrer l'exécution d'un job"""
        details = {
            'status': status,
            'duration_seconds': duration,
            'rows_processed': rows_processed
        }
        
        self.log_operation('job_execution', details, user, job_id)
    
    def get_audit_report(self, start_date: datetime, end_date: datetime, 
                        operation_type: str = None, user: str = None) -> List[Dict[str, Any]]:
        """Générer un rapport d'audit pour une période"""
        records = []
        
        # Lire les fichiers d'audit pour la période
        current_date = start_date.date()
        while current_date <= end_date.date():
            audit_file = Path(self.storage_path) / f"audit_{current_date.strftime('%Y-%m-%d')}.jsonl"
            
            if audit_file.exists():
                with open(audit_file, 'r', encoding='utf-8') as f:
                    for line in f:
                        try:
                            record = json.loads(line.strip())
                            record_time = datetime.fromisoformat(record['timestamp'])
                            
                            # Filtrer par période
                            if start_date <= record_time <= end_date:
                                # Filtrer par type d'opération
                                if operation_type and record['operation_type'] != operation_type:
                                    continue
                                
                                # Filtrer par utilisateur
                                if user and record['user'] != user:
                                    continue
                                
                                records.append(record)
                        except:
                            continue
            
            current_date += timedelta(days=1)
        
        return sorted(records, key=lambda x: x['timestamp'])

class SparkUIExtractor:
    """Extracteur d'informations depuis Spark UI"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.logger = logger
        self.spark_ui_url = self._get_spark_ui_url()
    
    def _get_spark_ui_url(self) -> str:
        """Obtenir l'URL de Spark UI"""
        try:
            return self.spark.sparkContext.uiWebUrl
        except:
            return "http://localhost:4040"
    
    def get_application_info(self) -> Dict[str, Any]:
        """Récupérer les informations de l'application"""
        try:
            response = requests.get(f"{self.spark_ui_url}/api/v1/applications", timeout=5)
            response.raise_for_status()
            apps = response.json()
            
            if apps:
                return apps[0]  # Application courante
            return {}
            
        except Exception as e:
            self.logger.warning(f"Impossible de récupérer les infos d'application: {e}")
            return {}
    
    def get_job_metrics(self) -> List[Dict[str, Any]]:
        """Récupérer les métriques des jobs"""
        try:
            response = requests.get(f"{self.spark_ui_url}/api/v1/applications/{self.spark.sparkContext.applicationId}/jobs", timeout=5)
            response.raise_for_status()
            return response.json()
            
        except Exception as e:
            self.logger.warning(f"Impossible de récupérer les métriques des jobs: {e}")
            return []
    
    def get_stage_metrics(self) -> List[Dict[str, Any]]:
        """Récupérer les métriques des stages"""
        try:
            response = requests.get(f"{self.spark_ui_url}/api/v1/applications/{self.spark.sparkContext.applicationId}/stages", timeout=5)
            response.raise_for_status()
            return response.json()
            
        except Exception as e:
            self.logger.warning(f"Impossible de récupérer les métriques des stages: {e}")
            return []
