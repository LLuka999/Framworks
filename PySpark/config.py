"""
Configuration centralisée pour les scripts ETL PySpark
"""
import os
from pathlib import Path
from typing import Dict, Any, Optional
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.conf import SparkConf
import findspark

# Initialiser findspark pour localiser Spark automatiquement
try:
    findspark.init()
except:
    pass  # Spark peut déjà être dans le PATH

# Charger les variables d'environnement
load_dotenv()

class PySparkETLConfig:
    """Configuration centralisée pour les processus ETL PySpark"""
    
    # Répertoires
    BASE_DIR = Path(__file__).parent
    DATA_DIR = BASE_DIR / "data"
    INPUT_DIR = DATA_DIR / "input"
    OUTPUT_DIR = DATA_DIR / "output"
    TEMP_DIR = DATA_DIR / "temp"
    LOGS_DIR = BASE_DIR / "logs"
    CHECKPOINT_DIR = DATA_DIR / "checkpoints"
    
    # Configuration Spark
    SPARK_CONFIG = {
        'app_name': os.getenv('SPARK_APP_NAME', 'PySpark-ETL'),
        'master': os.getenv('SPARK_MASTER', 'local[*]'),
        'driver_memory': os.getenv('SPARK_DRIVER_MEMORY', '2g'),
        'executor_memory': os.getenv('SPARK_EXECUTOR_MEMORY', '2g'),
        'max_result_size': os.getenv('SPARK_MAX_RESULT_SIZE', '1g'),
        'serializer': 'org.apache.spark.serializer.KryoSerializer',
        'sql_adaptive_enabled': os.getenv('SPARK_ADAPTIVE_ENABLED', 'true'),
        'sql_adaptive_coalesce_partitions_enabled': os.getenv('SPARK_ADAPTIVE_COALESCE', 'true'),
        'sql_adaptive_skewJoin_enabled': os.getenv('SPARK_ADAPTIVE_SKEW_JOIN', 'true'),
        'dynamicAllocation_enabled': os.getenv('SPARK_DYNAMIC_ALLOCATION', 'false'),
        'eventLog_enabled': os.getenv('SPARK_EVENT_LOG_ENABLED', 'true'),
        'eventLog_dir': os.getenv('SPARK_EVENT_LOG_DIR', str(LOGS_DIR / "spark-events")),
    }
    
    # Configuration Delta Lake
    DELTA_CONFIG = {
        'enabled': os.getenv('DELTA_ENABLED', 'true').lower() == 'true',
        'autoCompact_enabled': os.getenv('DELTA_AUTO_COMPACT', 'true'),
        'deletedFileRetentionDuration': os.getenv('DELTA_RETENTION_DURATION', 'interval 7 days'),
        'logRetentionDuration': os.getenv('DELTA_LOG_RETENTION', 'interval 30 days'),
    }
    
    # Bases de données
    DATABASE_CONFIGS = {
        'postgresql': {
            'driver': 'org.postgresql.Driver',
            'host': os.getenv('PG_HOST', 'localhost'),
            'port': os.getenv('PG_PORT', '5432'),
            'database': os.getenv('PG_DATABASE', 'etl_db'),
            'username': os.getenv('PG_USERNAME', 'postgres'),
            'password': os.getenv('PG_PASSWORD', ''),
            'properties': {
                'driver': 'org.postgresql.Driver',
                'stringtype': 'unspecified',
                'ApplicationName': 'PySpark-ETL'
            }
        },
        'mysql': {
            'driver': 'com.mysql.cj.jdbc.Driver',
            'host': os.getenv('MYSQL_HOST', 'localhost'),
            'port': os.getenv('MYSQL_PORT', '3306'),
            'database': os.getenv('MYSQL_DATABASE', 'etl_db'),
            'username': os.getenv('MYSQL_USERNAME', 'root'),
            'password': os.getenv('MYSQL_PASSWORD', ''),
            'properties': {
                'driver': 'com.mysql.cj.jdbc.Driver',
                'useSSL': 'false',
                'allowPublicKeyRetrieval': 'true'
            }
        }
    }
    
    # MongoDB
    MONGODB_CONFIG = {
        'connection_string': os.getenv('MONGO_URI', 'mongodb://localhost:27017/'),
        'database': os.getenv('MONGO_DATABASE', 'etl_db'),
        'read_preference': os.getenv('MONGO_READ_PREFERENCE', 'primary'),
        'spark_connector': 'org.mongodb.spark.sql.DefaultSource'
    }
    
    # APIs
    API_CONFIGS = {
        'timeout': int(os.getenv('API_TIMEOUT', '30')),
        'retries': int(os.getenv('API_RETRIES', '3')),
        'rate_limit': int(os.getenv('API_RATE_LIMIT', '100')),
        'backoff_factor': float(os.getenv('API_BACKOFF_FACTOR', '0.3'))
    }
    
    # AWS
    AWS_CONFIG = {
        'region': os.getenv('AWS_REGION', 'eu-west-1'),
        'access_key': os.getenv('AWS_ACCESS_KEY_ID'),
        'secret_key': os.getenv('AWS_SECRET_ACCESS_KEY'),
        's3_bucket': os.getenv('AWS_S3_BUCKET'),
        's3_endpoint': os.getenv('AWS_S3_ENDPOINT'),
        'session_token': os.getenv('AWS_SESSION_TOKEN')
    }
    
    # Configuration Azure
    AZURE_CONFIG = {
        'storage_account': os.getenv('AZURE_STORAGE_ACCOUNT'),
        'access_key': os.getenv('AZURE_STORAGE_ACCESS_KEY'),
        'client_id': os.getenv('AZURE_CLIENT_ID'),
        'client_secret': os.getenv('AZURE_CLIENT_SECRET'),
        'tenant_id': os.getenv('AZURE_TENANT_ID'),
        'synapse_server': os.getenv('AZURE_SYNAPSE_SERVER'),
        'synapse_database': os.getenv('AZURE_SYNAPSE_DATABASE'),
        'synapse_username': os.getenv('AZURE_SYNAPSE_USERNAME'),
        'synapse_password': os.getenv('AZURE_SYNAPSE_PASSWORD'),
        'container': os.getenv('AZURE_CONTAINER', 'data')
    }
    
    # Configuration GCP
    GCP_CONFIG = {
        'project_id': os.getenv('GCP_PROJECT_ID'),
        'service_account_key': os.getenv('GCP_SERVICE_ACCOUNT_KEY'),
        'bucket': os.getenv('GCP_BUCKET'),
        'dataset': os.getenv('GCP_BIGQUERY_DATASET'),
        'temp_bucket': os.getenv('GCP_TEMP_BUCKET'),
        'region': os.getenv('GCP_REGION', 'europe-west1')
    }
    
    # Configuration Snowflake
    SNOWFLAKE_CONFIG = {
        'account': os.getenv('SNOWFLAKE_ACCOUNT'),
        'user': os.getenv('SNOWFLAKE_USER'),
        'password': os.getenv('SNOWFLAKE_PASSWORD'),
        'warehouse': os.getenv('SNOWFLAKE_WAREHOUSE'),
        'database': os.getenv('SNOWFLAKE_DATABASE'),
        'schema': os.getenv('SNOWFLAKE_SCHEMA', 'PUBLIC'),
        'role': os.getenv('SNOWFLAKE_ROLE'),
        'region': os.getenv('SNOWFLAKE_REGION'),
        'private_key_path': os.getenv('SNOWFLAKE_PRIVATE_KEY_PATH'),
        'private_key_passphrase': os.getenv('SNOWFLAKE_PRIVATE_KEY_PASSPHRASE')
    }
    
    # Configuration Databricks
    DATABRICKS_CONFIG = {
        'server_hostname': os.getenv('DATABRICKS_SERVER_HOSTNAME'),
        'http_path': os.getenv('DATABRICKS_HTTP_PATH'),
        'access_token': os.getenv('DATABRICKS_ACCESS_TOKEN'),
        'catalog': os.getenv('DATABRICKS_CATALOG', 'main'),
        'schema': os.getenv('DATABRICKS_SCHEMA', 'default'),
        'cluster_id': os.getenv('DATABRICKS_CLUSTER_ID'),
        'workspace_url': os.getenv('DATABRICKS_WORKSPACE_URL')
    }
    
    # Configuration Apache Iceberg
    ICEBERG_CONFIG = {
        'catalog_type': os.getenv('ICEBERG_CATALOG_TYPE', 'hadoop'),  # hadoop, hive, rest, glue
        'warehouse_path': os.getenv('ICEBERG_WAREHOUSE_PATH'),
        'catalog_uri': os.getenv('ICEBERG_CATALOG_URI'),
        'io_impl': os.getenv('ICEBERG_IO_IMPL', 'org.apache.iceberg.hadoop.HadoopFileIO'),
        's3_endpoint': os.getenv('ICEBERG_S3_ENDPOINT'),
        'rest_uri': os.getenv('ICEBERG_REST_URI'),
        'rest_credential': os.getenv('ICEBERG_REST_CREDENTIAL')
    }
    
    # Configuration Email
    EMAIL_CONFIG = {
        'smtp_server': os.getenv('SMTP_SERVER', 'smtp.gmail.com'),
        'smtp_port': int(os.getenv('SMTP_PORT', '587')),
        'username': os.getenv('SMTP_USERNAME', ''),
        'password': os.getenv('SMTP_PASSWORD', ''),
        'use_tls': os.getenv('SMTP_USE_TLS', 'True').lower() == 'true'
    }
    
    # Logging
    LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
    LOG_FORMAT = "{time:YYYY-MM-DD HH:mm:ss} | {level} | {name} | {message}"
    
    # Performance et optimisation
    PERFORMANCE_CONFIG = {
        'broadcast_threshold': os.getenv('SPARK_BROADCAST_THRESHOLD', '10MB'),
        'shuffle_partitions': int(os.getenv('SPARK_SHUFFLE_PARTITIONS', '200')),
        'default_parallelism': int(os.getenv('SPARK_DEFAULT_PARALLELISM', '8')),
        'max_records_per_file': int(os.getenv('SPARK_MAX_RECORDS_PER_FILE', '1000000')),
        'adaptive_size_threshold': os.getenv('SPARK_ADAPTIVE_SIZE_THRESHOLD', '64MB')
    }
    
    @classmethod
    def create_directories(cls):
        """Créer les répertoires nécessaires"""
        directories = [
            cls.DATA_DIR, cls.INPUT_DIR, cls.OUTPUT_DIR, 
            cls.TEMP_DIR, cls.LOGS_DIR, cls.CHECKPOINT_DIR,
            cls.LOGS_DIR / "spark-events"
        ]
        for directory in directories:
            directory.mkdir(parents=True, exist_ok=True)
    
    @classmethod
    def get_spark_session(cls, app_name: str = None, config_overrides: Dict[str, str] = None) -> SparkSession:
        """Créer une session Spark configurée"""
        app_name = app_name or cls.SPARK_CONFIG['app_name']
        
        # Configuration Spark de base
        conf = SparkConf()
        
        # Configuration générale
        conf.set("spark.app.name", app_name)
        conf.set("spark.master", cls.SPARK_CONFIG['master'])
        conf.set("spark.driver.memory", cls.SPARK_CONFIG['driver_memory'])
        conf.set("spark.executor.memory", cls.SPARK_CONFIG['executor_memory'])
        conf.set("spark.driver.maxResultSize", cls.SPARK_CONFIG['max_result_size'])
        conf.set("spark.serializer", cls.SPARK_CONFIG['serializer'])
        
        # SQL et optimisations
        conf.set("spark.sql.adaptive.enabled", cls.SPARK_CONFIG['sql_adaptive_enabled'])
        conf.set("spark.sql.adaptive.coalescePartitions.enabled", cls.SPARK_CONFIG['sql_adaptive_coalesce_partitions_enabled'])
        conf.set("spark.sql.adaptive.skewJoin.enabled", cls.SPARK_CONFIG['sql_adaptive_skewJoin_enabled'])
        conf.set("spark.sql.shuffle.partitions", str(cls.PERFORMANCE_CONFIG['shuffle_partitions']))
        conf.set("spark.default.parallelism", str(cls.PERFORMANCE_CONFIG['default_parallelism']))
        
        # Event logs
        if cls.SPARK_CONFIG['eventLog_enabled'].lower() == 'true':
            cls.create_directories()
            conf.set("spark.eventLog.enabled", "true")
            conf.set("spark.eventLog.dir", cls.SPARK_CONFIG['eventLog_dir'])
            conf.set("spark.history.ui.port", "18080")
        
        # Configuration Delta Lake
        if cls.DELTA_CONFIG['enabled']:
            conf.set("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            conf.set("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        
        # Configuration Apache Iceberg
        if cls.ICEBERG_CONFIG['warehouse_path']:
            # Extensions Iceberg
            extensions = "io.delta.sql.DeltaSparkSessionExtension,org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
            conf.set("spark.sql.extensions", extensions)
            
            # Catalog Iceberg
            conf.set("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
            conf.set("spark.sql.catalog.iceberg.type", cls.ICEBERG_CONFIG['catalog_type'])
            conf.set("spark.sql.catalog.iceberg.warehouse", cls.ICEBERG_CONFIG['warehouse_path'])
            
            if cls.ICEBERG_CONFIG['catalog_type'] == 'rest' and cls.ICEBERG_CONFIG['rest_uri']:
                conf.set("spark.sql.catalog.iceberg.uri", cls.ICEBERG_CONFIG['rest_uri'])
                if cls.ICEBERG_CONFIG['rest_credential']:
                    conf.set("spark.sql.catalog.iceberg.credential", cls.ICEBERG_CONFIG['rest_credential'])
            
            # IO Implementation
            conf.set("spark.sql.catalog.iceberg.io-impl", cls.ICEBERG_CONFIG['io_impl'])
        
        # Configuration Databricks optimizations
        if cls.DATABRICKS_CONFIG['server_hostname']:
            conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
            conf.set("spark.databricks.delta.autoCompact.enabled", "true")
            conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
        
        # Configuration AWS S3
        if cls.AWS_CONFIG['access_key']:
            conf.set("spark.hadoop.fs.s3a.access.key", cls.AWS_CONFIG['access_key'])
            conf.set("spark.hadoop.fs.s3a.secret.key", cls.AWS_CONFIG['secret_key'])
            conf.set("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            conf.set("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
            
            if cls.AWS_CONFIG['session_token']:
                conf.set("spark.hadoop.fs.s3a.session.token", cls.AWS_CONFIG['session_token'])
            
            if cls.AWS_CONFIG['s3_endpoint']:
                conf.set("spark.hadoop.fs.s3a.endpoint", cls.AWS_CONFIG['s3_endpoint'])
        
        # Configuration pour bases de données
        jars = []
        
        # PostgreSQL
        jars.append("org.postgresql:postgresql:42.7.1")
        
        # MySQL
        jars.append("mysql:mysql-connector-java:8.0.33")
        
        # MongoDB
        jars.append("org.mongodb.spark:mongo-spark-connector_2.12:10.2.0")
        
        # Delta Lake
        if cls.DELTA_CONFIG['enabled']:
            jars.append("io.delta:delta-core_2.12:3.0.0")
        
        if jars:
            conf.set("spark.jars.packages", ",".join(jars))
        
        # Overrides personnalisés
        if config_overrides:
            for key, value in config_overrides.items():
                conf.set(key, value)
        
        # Créer la session
        spark = SparkSession.builder.config(conf=conf).getOrCreate()
        
        # Configuration du niveau de log
        spark.sparkContext.setLogLevel(cls.LOG_LEVEL)
        
        # Configuration des checkpoints
        spark.sparkContext.setCheckpointDir(str(cls.CHECKPOINT_DIR))
        
        return spark
    
    @classmethod
    def get_db_connection_string(cls, db_type: str) -> str:
        """Générer une chaîne de connexion pour la base de données"""
        config = cls.DATABASE_CONFIGS.get(db_type)
        if not config:
            raise ValueError(f"Type de base de données non supporté: {db_type}")
        
        if db_type == 'postgresql':
            return f"jdbc:postgresql://{config['host']}:{config['port']}/{config['database']}"
        elif db_type == 'mysql':
            return f"jdbc:mysql://{config['host']}:{config['port']}/{config['database']}"
        
        return ""
    
    @classmethod
    def get_db_properties(cls, db_type: str) -> Dict[str, str]:
        """Obtenir les propriétés de connexion pour la base de données"""
        config = cls.DATABASE_CONFIGS.get(db_type)
        if not config:
            raise ValueError(f"Type de base de données non supporté: {db_type}")
        
        properties = config['properties'].copy()
        properties['user'] = config['username']
        properties['password'] = config['password']
        
        return properties
    
    @classmethod
    def optimize_spark_for_data_size(cls, spark: SparkSession, data_size_gb: float):
        """Optimiser Spark selon la taille des données"""
        if data_size_gb < 1:  # Petites données
            spark.conf.set("spark.sql.shuffle.partitions", "50")
            spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionNum", "1")
        elif data_size_gb < 10:  # Données moyennes
            spark.conf.set("spark.sql.shuffle.partitions", "200")
            spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionNum", "10")
        else:  # Grosses données
            spark.conf.set("spark.sql.shuffle.partitions", "400")
            spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionNum", "50")
    
    @classmethod
    def configure_delta_optimizations(cls, spark: SparkSession):
        """Configurer les optimisations Delta Lake"""
        if cls.DELTA_CONFIG['enabled']:
            spark.conf.set("spark.databricks.delta.autoCompact.enabled", cls.DELTA_CONFIG['autoCompact_enabled'])
            spark.conf.set("spark.databricks.delta.deletedFileRetentionDuration", cls.DELTA_CONFIG['deletedFileRetentionDuration'])
            spark.conf.set("spark.databricks.delta.logRetentionDuration", cls.DELTA_CONFIG['logRetentionDuration'])
            spark.conf.set("spark.databricks.delta.merge.repartitionBeforeWrite.enabled", "true")
            spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")

# Instance globale pour compatibilité
ETLConfig = PySparkETLConfig
