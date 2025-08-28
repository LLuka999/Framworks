"""
Module de logging centralisé pour les processus ETL PySpark
"""
import sys
from pathlib import Path
from loguru import logger
from config import PySparkETLConfig
from pyspark.sql import SparkSession
from typing import Optional

class PySparkETLLogger:
    """Logger centralisé pour les processus ETL PySpark"""
    
    def __init__(self):
        self.setup_logger()
    
    def setup_logger(self):
        """Configuration du logger"""
        # Supprimer la configuration par défaut
        logger.remove()
        
        # Créer le répertoire des logs
        PySparkETLConfig.create_directories()
        
        # Configuration pour la console
        logger.add(
            sys.stdout,
            format=PySparkETLConfig.LOG_FORMAT,
            level=PySparkETLConfig.LOG_LEVEL,
            colorize=True,
            filter=self._filter_spark_logs
        )
        
        # Configuration pour le fichier (logs généraux)
        logger.add(
            PySparkETLConfig.LOGS_DIR / "pyspark_etl.log",
            format=PySparkETLConfig.LOG_FORMAT,
            level="DEBUG",
            rotation="1 day",
            retention="30 days",
            compression="zip",
            filter=self._filter_spark_logs
        )
        
        # Configuration pour les erreurs
        logger.add(
            PySparkETLConfig.LOGS_DIR / "errors.log",
            format=PySparkETLConfig.LOG_FORMAT,
            level="ERROR",
            rotation="1 week",
            retention="12 weeks"
        )
        
        # Configuration pour les métriques Spark
        logger.add(
            PySparkETLConfig.LOGS_DIR / "spark_metrics.log",
            format="{time:YYYY-MM-DD HH:mm:ss} | METRICS | {message}",
            level="INFO",
            rotation="1 day",
            retention="7 days",
            filter=lambda record: "METRICS" in record["message"]
        )
    
    def _filter_spark_logs(self, record):
        """Filtrer les logs Spark verbeux"""
        message = record["message"].lower()
        
        # Filtrer les messages Spark verbeux
        spark_noise = [
            "using spark's default log4j profile",
            "registered signal handler",
            "mapoutputtracker",
            "blockmanager",
            "sparkcontext: running spark version",
            "sparkui: bound sparkui to",
            "executor: starting executor",
            "coarsegrainedexecutorbackend: got assigned task",
            "tasksetmanager: starting task",
            "tasksetmanager: finished task"
        ]
        
        return not any(noise in message for noise in spark_noise)
    
    def get_logger(self, name: str = None):
        """Obtenir une instance du logger"""
        if name:
            return logger.bind(name=name)
        return logger
    
    def log_spark_session_info(self, spark: SparkSession):
        """Logger les informations de la session Spark"""
        logger.info("=== SPARK SESSION INFO ===")
        logger.info(f"App Name: {spark.sparkContext.appName}")
        logger.info(f"Spark Version: {spark.version}")
        logger.info(f"Master: {spark.sparkContext.master}")
        logger.info(f"Driver Memory: {spark.conf.get('spark.driver.memory', 'N/A')}")
        logger.info(f"Executor Memory: {spark.conf.get('spark.executor.memory', 'N/A')}")
        logger.info(f"Default Parallelism: {spark.sparkContext.defaultParallelism}")
        logger.info(f"Adaptive Enabled: {spark.conf.get('spark.sql.adaptive.enabled', 'N/A')}")
        logger.info("========================")
    
    def log_dataframe_info(self, df, name: str = "DataFrame"):
        """Logger les informations d'un DataFrame"""
        try:
            count = df.count()
            columns = len(df.columns)
            partitions = df.rdd.getNumPartitions()
            
            logger.info(f"=== {name.upper()} INFO ===")
            logger.info(f"Rows: {count:,}")
            logger.info(f"Columns: {columns}")
            logger.info(f"Partitions: {partitions}")
            logger.info(f"Schema: {df.printSchema()}")
            logger.info("=" * (len(name) + 12))
        except Exception as e:
            logger.warning(f"Impossible de logger les infos du DataFrame {name}: {e}")
    
    def log_spark_metrics(self, spark: SparkSession, operation: str = ""):
        """Logger les métriques Spark"""
        try:
            status_tracker = spark.sparkContext.statusTracker()
            
            # Informations sur les executors
            executor_infos = status_tracker.getExecutorInfos()
            active_executors = len([e for e in executor_infos if e.isActive])
            
            # Informations sur les jobs
            active_jobs = len(status_tracker.getActiveJobIds())
            active_stages = len(status_tracker.getActiveStageIds())
            
            metrics_msg = (
                f"METRICS | {operation} | "
                f"Active Executors: {active_executors} | "
                f"Active Jobs: {active_jobs} | "
                f"Active Stages: {active_stages}"
            )
            
            logger.info(metrics_msg)
            
        except Exception as e:
            logger.warning(f"Impossible de récupérer les métriques Spark: {e}")
    
    def log_performance_stats(self, spark: SparkSession, df, operation: str):
        """Logger les statistiques de performance"""
        try:
            # Statistiques du DataFrame
            count = df.count()
            partitions = df.rdd.getNumPartitions()
            
            # Estimation de la taille
            cached_df = df.cache()
            cached_df.count()  # Forcer le cache
            
            # Metrics Spark
            self.log_spark_metrics(spark, operation)
            
            logger.info(
                f"PERF | {operation} | "
                f"Rows: {count:,} | "
                f"Partitions: {partitions} | "
                f"Avg rows/partition: {count//partitions if partitions > 0 else 0:,}"
            )
            
            cached_df.unpersist()
            
        except Exception as e:
            logger.warning(f"Erreur lors du logging des stats de performance: {e}")

# Instance globale
pyspark_etl_logger = PySparkETLLogger()

# Fonction de commodité pour obtenir un logger
def get_logger(name: str = None):
    """Obtenir un logger configuré pour PySpark ETL"""
    return pyspark_etl_logger.get_logger(name)

# Fonctions de logging spécialisées
def log_spark_info(spark: SparkSession):
    """Logger les informations Spark"""
    pyspark_etl_logger.log_spark_session_info(spark)

def log_dataframe_info(df, name: str = "DataFrame"):
    """Logger les informations DataFrame"""
    pyspark_etl_logger.log_dataframe_info(df, name)

def log_spark_metrics(spark: SparkSession, operation: str = ""):
    """Logger les métriques Spark"""
    pyspark_etl_logger.log_spark_metrics(spark, operation)

def log_performance_stats(spark: SparkSession, df, operation: str):
    """Logger les statistiques de performance"""
    pyspark_etl_logger.log_performance_stats(spark, df, operation)
