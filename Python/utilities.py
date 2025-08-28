"""
Utilitaires pour les processus ETL - monitoring, validation, helpers
"""
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional, Union, Callable
import psutil
import time
import smtplib
from email.mime.text import MimeText
from email.mime.multipart import MimeMultipart
import json
from pathlib import Path
import hashlib
import os

from config import ETLConfig
from logger import etl_logger

logger = etl_logger.get_logger("utilities")

class DataQualityChecker:
    """Vérificateur de qualité des données"""
    
    def __init__(self):
        self.logger = logger
    
    def check_data_quality(self, df: pd.DataFrame, rules: Dict[str, Dict] = None) -> Dict[str, Any]:
        """Vérifier la qualité globale des données"""
        quality_report = {
            'timestamp': datetime.now().isoformat(),
            'total_rows': len(df),
            'total_columns': len(df.columns),
            'checks': {}
        }
        
        try:
            # Vérifications de base
            quality_report['checks']['completeness'] = self._check_completeness(df)
            quality_report['checks']['consistency'] = self._check_consistency(df)
            quality_report['checks']['validity'] = self._check_validity(df, rules)
            quality_report['checks']['uniqueness'] = self._check_uniqueness(df)
            quality_report['checks']['accuracy'] = self._check_accuracy(df, rules)
            
            # Score global de qualité
            quality_report['quality_score'] = self._calculate_quality_score(quality_report['checks'])
            
            self.logger.info(f"Vérification qualité terminée - Score: {quality_report['quality_score']:.2f}")
            return quality_report
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la vérification qualité: {e}")
            return quality_report
    
    def _check_completeness(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Vérifier la complétude des données"""
        missing_by_column = df.isnull().sum()
        missing_percentage = (missing_by_column / len(df)) * 100
        
        return {
            'total_missing': int(df.isnull().sum().sum()),
            'missing_percentage': float((df.isnull().sum().sum() / df.size) * 100),
            'columns_with_missing': missing_by_column[missing_by_column > 0].to_dict(),
            'missing_percentage_by_column': missing_percentage[missing_percentage > 0].to_dict()
        }
    
    def _check_consistency(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Vérifier la cohérence des données"""
        consistency_issues = {}
        
        for column in df.columns:
            if df[column].dtype == 'object':
                # Vérifier les formats incohérents
                value_counts = df[column].value_counts()
                if len(value_counts) > 0:
                    # Détecter les variations de casse
                    case_variations = self._detect_case_variations(df[column])
                    if case_variations:
                        consistency_issues[f'{column}_case_variations'] = case_variations
                    
                    # Détecter les espaces incohérents
                    space_issues = self._detect_space_issues(df[column])
                    if space_issues:
                        consistency_issues[f'{column}_space_issues'] = space_issues
        
        return consistency_issues
    
    def _check_validity(self, df: pd.DataFrame, rules: Dict[str, Dict] = None) -> Dict[str, Any]:
        """Vérifier la validité des données"""
        validity_issues = {}
        
        if rules:
            for column, rule_set in rules.items():
                if column not in df.columns:
                    continue
                
                column_issues = []
                
                # Vérifier les plages de valeurs
                if 'range' in rule_set:
                    min_val, max_val = rule_set['range']
                    out_of_range = df[(df[column] < min_val) | (df[column] > max_val)]
                    if not out_of_range.empty:
                        column_issues.append(f"{len(out_of_range)} valeurs hors plage [{min_val}, {max_val}]")
                
                # Vérifier les valeurs autorisées
                if 'allowed_values' in rule_set:
                    invalid_values = df[~df[column].isin(rule_set['allowed_values'])]
                    if not invalid_values.empty:
                        column_issues.append(f"{len(invalid_values)} valeurs non autorisées")
                
                # Vérifier les patterns regex
                if 'pattern' in rule_set:
                    pattern_violations = df[~df[column].astype(str).str.match(rule_set['pattern'], na=False)]
                    if not pattern_violations.empty:
                        column_issues.append(f"{len(pattern_violations)} violations de pattern")
                
                if column_issues:
                    validity_issues[column] = column_issues
        
        return validity_issues
    
    def _check_uniqueness(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Vérifier l'unicité des données"""
        uniqueness_report = {
            'duplicate_rows': int(df.duplicated().sum()),
            'duplicate_percentage': float((df.duplicated().sum() / len(df)) * 100)
        }
        
        # Vérifier l'unicité par colonne
        column_uniqueness = {}
        for column in df.columns:
            unique_count = df[column].nunique()
            total_count = df[column].count()
            uniqueness_percentage = (unique_count / total_count) * 100 if total_count > 0 else 0
            
            column_uniqueness[column] = {
                'unique_values': unique_count,
                'total_values': total_count,
                'uniqueness_percentage': float(uniqueness_percentage)
            }
        
        uniqueness_report['column_uniqueness'] = column_uniqueness
        return uniqueness_report
    
    def _check_accuracy(self, df: pd.DataFrame, rules: Dict[str, Dict] = None) -> Dict[str, Any]:
        """Vérifier la précision des données"""
        accuracy_issues = {}
        
        # Détecter les valeurs aberrantes numériques
        for column in df.select_dtypes(include=[np.number]).columns:
            outliers = self._detect_outliers(df[column])
            if outliers > 0:
                accuracy_issues[f'{column}_outliers'] = outliers
        
        # Vérifications spécifiques selon les règles
        if rules:
            for column, rule_set in rules.items():
                if column not in df.columns:
                    continue
                
                if 'accuracy_checks' in rule_set:
                    checks = rule_set['accuracy_checks']
                    for check_name, check_func in checks.items():
                        try:
                            result = check_func(df[column])
                            if result:
                                accuracy_issues[f'{column}_{check_name}'] = result
                        except Exception as e:
                            self.logger.warning(f"Erreur dans la vérification {check_name}: {e}")
        
        return accuracy_issues
    
    def _detect_case_variations(self, series: pd.Series) -> List[str]:
        """Détecter les variations de casse"""
        variations = []
        unique_values = series.dropna().unique()
        
        for value in unique_values:
            if isinstance(value, str):
                similar_values = [v for v in unique_values if isinstance(v, str) and v.lower() == value.lower() and v != value]
                if similar_values:
                    variations.append(f"'{value}' similaire à {similar_values}")
        
        return variations[:5]  # Limiter à 5 exemples
    
    def _detect_space_issues(self, series: pd.Series) -> List[str]:
        """Détecter les problèmes d'espaces"""
        issues = []
        
        # Espaces en début/fin
        leading_spaces = series.astype(str).str.startswith(' ').sum()
        trailing_spaces = series.astype(str).str.endswith(' ').sum()
        
        if leading_spaces > 0:
            issues.append(f"{leading_spaces} valeurs avec espaces en début")
        if trailing_spaces > 0:
            issues.append(f"{trailing_spaces} valeurs avec espaces en fin")
        
        return issues
    
    def _detect_outliers(self, series: pd.Series, method: str = 'iqr') -> int:
        """Détecter les valeurs aberrantes"""
        if method == 'iqr':
            Q1 = series.quantile(0.25)
            Q3 = series.quantile(0.75)
            IQR = Q3 - Q1
            lower_bound = Q1 - 1.5 * IQR
            upper_bound = Q3 + 1.5 * IQR
            outliers = series[(series < lower_bound) | (series > upper_bound)]
            return len(outliers)
        
        return 0
    
    def _calculate_quality_score(self, checks: Dict[str, Any]) -> float:
        """Calculer un score de qualité global"""
        score = 100.0
        
        # Pénalités pour les problèmes de qualité
        completeness = checks.get('completeness', {})
        missing_percentage = completeness.get('missing_percentage', 0)
        score -= missing_percentage * 0.5  # Pénalité pour les valeurs manquantes
        
        uniqueness = checks.get('uniqueness', {})
        duplicate_percentage = uniqueness.get('duplicate_percentage', 0)
        score -= duplicate_percentage * 0.3  # Pénalité pour les doublons
        
        # Pénalités pour les problèmes de validité et cohérence
        validity_issues = len(checks.get('validity', {}))
        consistency_issues = len(checks.get('consistency', {}))
        accuracy_issues = len(checks.get('accuracy', {}))
        
        score -= (validity_issues + consistency_issues + accuracy_issues) * 2
        
        return max(0, min(100, score))

class PerformanceMonitor:
    """Moniteur de performances pour les processus ETL"""
    
    def __init__(self):
        self.logger = logger
        self.metrics = {}
        self.start_time = None
    
    def start_monitoring(self, process_name: str):
        """Démarrer le monitoring d'un processus"""
        self.start_time = time.time()
        self.metrics[process_name] = {
            'start_time': datetime.now(),
            'start_memory': self._get_memory_usage(),
            'start_cpu': self._get_cpu_usage()
        }
        self.logger.info(f"Monitoring démarré pour: {process_name}")
    
    def stop_monitoring(self, process_name: str) -> Dict[str, Any]:
        """Arrêter le monitoring et obtenir les métriques"""
        if process_name not in self.metrics:
            return {}
        
        end_time = time.time()
        metrics = self.metrics[process_name]
        
        # Calculer les métriques finales
        metrics['end_time'] = datetime.now()
        metrics['duration'] = end_time - time.mktime(metrics['start_time'].timetuple())
        metrics['end_memory'] = self._get_memory_usage()
        metrics['end_cpu'] = self._get_cpu_usage()
        metrics['memory_delta'] = metrics['end_memory'] - metrics['start_memory']
        metrics['peak_memory'] = self._get_peak_memory_usage()
        
        self.logger.info(f"Monitoring terminé pour {process_name}: {metrics['duration']:.2f}s")
        return metrics
    
    def _get_memory_usage(self) -> float:
        """Obtenir l'utilisation mémoire actuelle (MB)"""
        process = psutil.Process()
        return process.memory_info().rss / 1024 / 1024
    
    def _get_cpu_usage(self) -> float:
        """Obtenir l'utilisation CPU actuelle (%)"""
        return psutil.cpu_percent(interval=1)
    
    def _get_peak_memory_usage(self) -> float:
        """Obtenir le pic d'utilisation mémoire"""
        process = psutil.Process()
        return process.memory_info().peak_wss / 1024 / 1024 if hasattr(process.memory_info(), 'peak_wss') else 0
    
    def get_system_metrics(self) -> Dict[str, Any]:
        """Obtenir les métriques système globales"""
        return {
            'cpu_percent': psutil.cpu_percent(interval=1),
            'memory_percent': psutil.virtual_memory().percent,
            'disk_usage': psutil.disk_usage('/').percent,
            'available_memory_gb': psutil.virtual_memory().available / 1024 / 1024 / 1024,
            'load_average': os.getloadavg() if hasattr(os, 'getloadavg') else None
        }

class NotificationManager:
    """Gestionnaire de notifications pour les processus ETL"""
    
    def __init__(self):
        self.logger = logger
        self.smtp_config = {
            'server': os.getenv('SMTP_SERVER', 'localhost'),
            'port': int(os.getenv('SMTP_PORT', '587')),
            'username': os.getenv('SMTP_USERNAME', ''),
            'password': os.getenv('SMTP_PASSWORD', ''),
            'use_tls': os.getenv('SMTP_USE_TLS', 'True').lower() == 'true'
        }
    
    def send_email_notification(self, subject: str, message: str, recipients: List[str], **kwargs) -> bool:
        """Envoyer une notification par email"""
        try:
            msg = MimeMultipart()
            msg['From'] = kwargs.get('sender', self.smtp_config['username'])
            msg['To'] = ', '.join(recipients)
            msg['Subject'] = subject
            
            # Corps du message
            msg.attach(MimeText(message, 'html' if kwargs.get('html', False) else 'plain'))
            
            # Connexion SMTP
            server = smtplib.SMTP(self.smtp_config['server'], self.smtp_config['port'])
            
            if self.smtp_config['use_tls']:
                server.starttls()
            
            if self.smtp_config['username'] and self.smtp_config['password']:
                server.login(self.smtp_config['username'], self.smtp_config['password'])
            
            # Envoyer l'email
            server.send_message(msg)
            server.quit()
            
            self.logger.info(f"Notification envoyée à {len(recipients)} destinataires")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'envoi de notification: {e}")
            return False
    
    def send_job_completion_notification(self, job_name: str, execution_result: Dict, recipients: List[str]):
        """Envoyer une notification de fin de job"""
        status = execution_result.get('status', 'unknown')
        duration = execution_result.get('duration', 'N/A')
        
        if status == 'success':
            subject = f"✅ Job ETL réussi: {job_name}"
            message = f"""
            Le job ETL '{job_name}' s'est terminé avec succès.
            
            Détails:
            - Durée: {duration}
            - Lignes traitées: {execution_result.get('metrics', {}).get('loaded_rows', 'N/A')}
            - Fin: {execution_result.get('end_time', 'N/A')}
            """
        else:
            subject = f"❌ Échec du job ETL: {job_name}"
            message = f"""
            Le job ETL '{job_name}' a échoué.
            
            Détails:
            - Erreur: {execution_result.get('error_message', 'Erreur inconnue')}
            - Durée: {duration}
            - Fin: {execution_result.get('end_time', 'N/A')}
            """
        
        self.send_email_notification(subject, message, recipients)

class FileHelper:
    """Utilitaires pour la gestion des fichiers"""
    
    @staticmethod
    def calculate_file_hash(file_path: str, algorithm: str = 'md5') -> str:
        """Calculer le hash d'un fichier"""
        hash_func = hashlib.new(algorithm)
        
        with open(file_path, 'rb') as f:
            for chunk in iter(lambda: f.read(4096), b""):
                hash_func.update(chunk)
        
        return hash_func.hexdigest()
    
    @staticmethod
    def ensure_directory(file_path: str):
        """Créer le répertoire parent si nécessaire"""
        Path(file_path).parent.mkdir(parents=True, exist_ok=True)
    
    @staticmethod
    def cleanup_old_files(directory: str, max_age_days: int = 30, pattern: str = "*"):
        """Nettoyer les anciens fichiers"""
        directory_path = Path(directory)
        cutoff_date = datetime.now() - timedelta(days=max_age_days)
        
        deleted_count = 0
        for file_path in directory_path.glob(pattern):
            if file_path.is_file():
                file_time = datetime.fromtimestamp(file_path.stat().st_mtime)
                if file_time < cutoff_date:
                    file_path.unlink()
                    deleted_count += 1
        
        logger.info(f"Nettoyage terminé: {deleted_count} fichiers supprimés de {directory}")
        return deleted_count
    
    @staticmethod
    def get_file_info(file_path: str) -> Dict[str, Any]:
        """Obtenir les informations d'un fichier"""
        path = Path(file_path)
        if not path.exists():
            return {}
        
        stat = path.stat()
        return {
            'size_bytes': stat.st_size,
            'size_mb': stat.st_size / 1024 / 1024,
            'created': datetime.fromtimestamp(stat.st_ctime),
            'modified': datetime.fromtimestamp(stat.st_mtime),
            'extension': path.suffix,
            'name': path.name,
            'hash_md5': FileHelper.calculate_file_hash(file_path, 'md5')
        }

class DataProfiler:
    """Générateur de profils de données"""
    
    def __init__(self):
        self.logger = logger
    
    def generate_profile(self, df: pd.DataFrame, sample_size: int = None) -> Dict[str, Any]:
        """Générer un profil complet des données"""
        if sample_size and len(df) > sample_size:
            df_sample = df.sample(n=sample_size, random_state=42)
            self.logger.info(f"Profilage sur un échantillon de {sample_size} lignes")
        else:
            df_sample = df
        
        profile = {
            'timestamp': datetime.now().isoformat(),
            'dataset_info': self._get_dataset_info(df),
            'columns': {}
        }
        
        # Profiler chaque colonne
        for column in df_sample.columns:
            profile['columns'][column] = self._profile_column(df_sample[column])
        
        # Statistiques globales
        profile['correlations'] = self._calculate_correlations(df_sample)
        profile['data_types'] = df_sample.dtypes.astype(str).to_dict()
        
        self.logger.info(f"Profil généré pour {len(df.columns)} colonnes")
        return profile
    
    def _get_dataset_info(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Obtenir les informations générales du dataset"""
        return {
            'rows': len(df),
            'columns': len(df.columns),
            'memory_usage_mb': df.memory_usage(deep=True).sum() / 1024 / 1024,
            'missing_cells': int(df.isnull().sum().sum()),
            'missing_percentage': float((df.isnull().sum().sum() / df.size) * 100),
            'duplicate_rows': int(df.duplicated().sum())
        }
    
    def _profile_column(self, series: pd.Series) -> Dict[str, Any]:
        """Profiler une colonne individuelle"""
        profile = {
            'dtype': str(series.dtype),
            'count': int(series.count()),
            'missing': int(series.isnull().sum()),
            'missing_percentage': float((series.isnull().sum() / len(series)) * 100),
            'unique_values': int(series.nunique()),
            'unique_percentage': float((series.nunique() / series.count()) * 100) if series.count() > 0 else 0
        }
        
        # Statistiques pour les colonnes numériques
        if pd.api.types.is_numeric_dtype(series):
            profile.update({
                'mean': float(series.mean()) if not series.empty else None,
                'median': float(series.median()) if not series.empty else None,
                'std': float(series.std()) if not series.empty else None,
                'min': float(series.min()) if not series.empty else None,
                'max': float(series.max()) if not series.empty else None,
                'quantiles': {
                    '25%': float(series.quantile(0.25)) if not series.empty else None,
                    '75%': float(series.quantile(0.75)) if not series.empty else None
                }
            })
        
        # Statistiques pour les colonnes texte
        elif pd.api.types.is_string_dtype(series) or series.dtype == 'object':
            text_series = series.astype(str)
            profile.update({
                'avg_length': float(text_series.str.len().mean()) if not text_series.empty else None,
                'min_length': int(text_series.str.len().min()) if not text_series.empty else None,
                'max_length': int(text_series.str.len().max()) if not text_series.empty else None,
                'most_common': series.value_counts().head(5).to_dict()
            })
        
        # Statistiques pour les colonnes datetime
        elif pd.api.types.is_datetime64_any_dtype(series):
            profile.update({
                'earliest': series.min().isoformat() if not series.empty else None,
                'latest': series.max().isoformat() if not series.empty else None,
                'date_range_days': (series.max() - series.min()).days if not series.empty else None
            })
        
        return profile
    
    def _calculate_correlations(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Calculer les corrélations entre colonnes numériques"""
        numeric_df = df.select_dtypes(include=[np.number])
        if numeric_df.empty or len(numeric_df.columns) < 2:
            return {}
        
        corr_matrix = numeric_df.corr()
        
        # Extraire les corrélations les plus fortes
        correlations = []
        for i in range(len(corr_matrix.columns)):
            for j in range(i+1, len(corr_matrix.columns)):
                col1, col2 = corr_matrix.columns[i], corr_matrix.columns[j]
                corr_value = corr_matrix.iloc[i, j]
                if not pd.isna(corr_value) and abs(corr_value) > 0.5:
                    correlations.append({
                        'column1': col1,
                        'column2': col2,
                        'correlation': float(corr_value)
                    })
        
        # Trier par corrélation absolue décroissante
        correlations.sort(key=lambda x: abs(x['correlation']), reverse=True)
        
        return {
            'strong_correlations': correlations[:10],  # Top 10
            'matrix': corr_matrix.to_dict() if len(corr_matrix) <= 20 else {}  # Matrice complète si petite
        }

class ETLMetrics:
    """Collecteur de métriques pour les processus ETL"""
    
    def __init__(self):
        self.logger = logger
        self.metrics = {}
    
    def record_extraction_metrics(self, source: str, records_extracted: int, duration: float):
        """Enregistrer les métriques d'extraction"""
        self.metrics['extraction'] = {
            'source': source,
            'records_extracted': records_extracted,
            'duration_seconds': duration,
            'records_per_second': records_extracted / duration if duration > 0 else 0,
            'timestamp': datetime.now().isoformat()
        }
    
    def record_transformation_metrics(self, transformations_applied: int, records_in: int, records_out: int, duration: float):
        """Enregistrer les métriques de transformation"""
        self.metrics['transformation'] = {
            'transformations_applied': transformations_applied,
            'records_in': records_in,
            'records_out': records_out,
            'data_loss_percentage': ((records_in - records_out) / records_in * 100) if records_in > 0 else 0,
            'duration_seconds': duration,
            'records_per_second': records_out / duration if duration > 0 else 0,
            'timestamp': datetime.now().isoformat()
        }
    
    def record_loading_metrics(self, destination: str, records_loaded: int, duration: float, success: bool):
        """Enregistrer les métriques de chargement"""
        self.metrics['loading'] = {
            'destination': destination,
            'records_loaded': records_loaded,
            'duration_seconds': duration,
            'records_per_second': records_loaded / duration if duration > 0 else 0,
            'success': success,
            'timestamp': datetime.now().isoformat()
        }
    
    def get_summary(self) -> Dict[str, Any]:
        """Obtenir un résumé des métriques"""
        summary = {
            'total_duration': 0,
            'total_records_processed': 0,
            'overall_throughput': 0,
            'phases': {}
        }
        
        for phase, metrics in self.metrics.items():
            summary['phases'][phase] = metrics
            summary['total_duration'] += metrics.get('duration_seconds', 0)
        
        if 'extraction' in self.metrics:
            summary['total_records_processed'] = self.metrics['extraction'].get('records_extracted', 0)
        
        if summary['total_duration'] > 0:
            summary['overall_throughput'] = summary['total_records_processed'] / summary['total_duration']
        
        return summary
    
    def export_metrics(self, file_path: str):
        """Exporter les métriques vers un fichier JSON"""
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(self.get_summary(), f, indent=2, ensure_ascii=False)
        
        self.logger.info(f"Métriques exportées vers: {file_path}")

# Instances globales
data_quality_checker = DataQualityChecker()
performance_monitor = PerformanceMonitor()
notification_manager = NotificationManager()
data_profiler = DataProfiler()
etl_metrics = ETLMetrics()
