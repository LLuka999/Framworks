# 🚀 Suite ETL PySpark Complète avec Connecteurs Cloud

Une suite ETL complète et professionnelle utilisant Apache Spark avec Python, incluant des connecteurs natifs pour AWS, Azure et GCP.

## 📋 Table des Matières

- [🌟 Fonctionnalités](#-fonctionnalités)
- [🏗️ Architecture](#️-architecture)
- [📦 Installation](#-installation)
- [⚙️ Configuration](#️-configuration)
- [🚀 Démarrage Rapide](#-démarrage-rapide)
- [📚 Documentation des Modules](#-documentation-des-modules)
- [☁️ Connecteurs Cloud](#️-connecteurs-cloud)
- [📊 Exemples d'Utilisation](#-exemples-dutilisation)
- [🔧 Configuration Avancée](#-configuration-avancée)
- [📈 Monitoring et Qualité](#-monitoring-et-qualité)
- [🏢 Déploiement en Production](#-déploiement-en-production)

## 🌟 Fonctionnalités

### 🔄 ETL Complet
- **Extracteurs** : CSV, JSON, Parquet, Delta Lake, Excel, SQL, MongoDB, APIs REST, S3, Azure, GCP, **Snowflake, Databricks, Iceberg**
- **Transformateurs** : Nettoyage, validation, agrégation, enrichissement, fenêtres temporelles
- **Chargeurs** : Formats multiples, cloud storage, bases de données, streaming, **data warehouses enterprise**

### ☁️ Cloud Native
- **AWS** : S3, RDS, Redshift avec authentification IAM
- **Azure** : ADLS Gen2, Blob Storage, Synapse Analytics, Service Principal
- **GCP** : Cloud Storage, BigQuery, Datastore avec Service Account

### 🏢 Enterprise Data Platforms
- **Snowflake** : Data warehouse cloud-native avec auto-scaling
- **Databricks** : Lakehouse platform avec Unity Catalog et Delta Lake
- **Apache Iceberg** : Table format avec time travel et schema evolution

### 🌊 Streaming ETL
- **Apache Kafka** : Consommation et production en temps réel
- **File Streaming** : Surveillance de répertoires
- **Delta Lake** : Lakehouse avec versioning et time travel

### 🎼 Orchestration Avancée
- **Gestion de Jobs** : Définition, planification, dépendances
- **Workflows** : Pipelines complexes avec gestion d'état
- **Reprises Automatiques** : Stratégies configurable (linéaire, exponentielle)
- **Notifications** : Email, Slack, Microsoft Teams

### 📊 Qualité et Monitoring
- **Contrôle Qualité** : Règles configurables, validation en temps réel
- **Profilage** : Analyse automatique des données
- **Performance** : Monitoring Spark, métriques système
- **Audit Trail** : Traçabilité complète des opérations

## 🏗️ Architecture

```
PySpark/
├── config.py              # Configuration centralisée
├── logger.py               # Logging spécialisé PySpark
├── extractors.py           # Extracteurs multi-sources
├── transformers.py         # Pipeline de transformations
├── loaders.py              # Chargeurs multi-destinations
├── orchestrator.py         # Orchestration et workflows
├── utilities.py            # Qualité, monitoring, notifications
├── examples.py             # Exemples complets
├── quick_start.py          # Démarrage rapide
├── requirements.txt        # Dépendances Python
└── README.md               # Documentation
```

## 📦 Installation

### Prérequis
- Python 3.8+
- Java 8/11 (pour Spark)
- Apache Spark 3.5+

### Installation Rapide

```bash
# Cloner et installer
cd PySpark/
pip install -r requirements.txt

# Configuration des variables d'environnement
cp .env.example .env
# Éditer .env avec vos configurations
```

### Installation avec Poetry (Recommandé)

```bash
# Installer Poetry
curl -sSL https://install.python-poetry.org | python3 -

# Installation des dépendances
poetry install
poetry shell
```

### Installation Docker

```bash
# Construction de l'image
docker build -t pyspark-etl .

# Exécution
docker run -v $(pwd)/data:/app/data pyspark-etl
```

## ⚙️ Configuration

### Variables d'Environnement (.env)

```env
# Spark Configuration
SPARK_APP_NAME=PySpark-ETL
SPARK_MASTER=local[*]
SPARK_DRIVER_MEMORY=4g
SPARK_EXECUTOR_MEMORY=4g

# AWS Configuration
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
AWS_S3_BUCKET=your-bucket

# Azure Configuration
AZURE_STORAGE_ACCOUNT=yourstorageaccount
AZURE_STORAGE_ACCESS_KEY=your_access_key
AZURE_CLIENT_ID=your_client_id
AZURE_CLIENT_SECRET=your_client_secret
AZURE_TENANT_ID=your_tenant_id

# GCP Configuration
GCP_PROJECT_ID=your-project-id
GCP_SERVICE_ACCOUNT_KEY=/path/to/service-account.json
GCP_BUCKET=your-gcs-bucket

# Snowflake Configuration
SNOWFLAKE_ACCOUNT=your-account
SNOWFLAKE_USER=your-user
SNOWFLAKE_PASSWORD=your-password
SNOWFLAKE_WAREHOUSE=your-warehouse
SNOWFLAKE_DATABASE=your-database
SNOWFLAKE_SCHEMA=PUBLIC
SNOWFLAKE_ROLE=your-role

# Databricks Configuration
DATABRICKS_SERVER_HOSTNAME=your-workspace.cloud.databricks.com
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/your-warehouse-id
DATABRICKS_ACCESS_TOKEN=your-personal-access-token
DATABRICKS_CATALOG=main
DATABRICKS_SCHEMA=default

# Apache Iceberg Configuration
ICEBERG_CATALOG_TYPE=hadoop
ICEBERG_WAREHOUSE_PATH=/path/to/iceberg/warehouse
ICEBERG_CATALOG_URI=thrift://localhost:9083

# Bases de Données
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=etl_db
POSTGRES_USER=etl_user
POSTGRES_PASSWORD=your_password

MONGODB_CONNECTION_STRING=mongodb://localhost:27017/
MONGODB_DATABASE=etl_db

# Notifications
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your_email@gmail.com
SMTP_PASSWORD=your_app_password
```

## 🚀 Démarrage Rapide

### 1. Premier Pipeline ETL

```python
from pyspark.sql import SparkSession
from config import PySparkETLConfig
from extractors import ExtractorFactory
from transformers import DataCleaner, DataTransformer
from loaders import LoaderFactory

# Initialiser Spark
spark = PySparkETLConfig.get_spark_session("Mon-ETL")

# Extraction
extractor = ExtractorFactory.create_extractor('file', spark)
df = extractor.extract_csv("data/input/sales.csv", header=True)

# Transformation
cleaner = DataCleaner(spark)
df_clean = cleaner.remove_duplicates(df)
df_clean = cleaner.handle_missing_values(df_clean)

transformer = DataTransformer(spark)
df_agg = transformer.aggregate(df_clean, 
                              group_by=['region'], 
                              aggregations={'amount': ['sum', 'avg']})

# Chargement
loader = LoaderFactory.create_loader('file', spark)
loader.load_parquet(df_agg, "data/output/sales_summary.parquet")

spark.stop()
```

### 2. Script de Démarrage Rapide

```bash
# Exécuter le script de démarrage
python quick_start.py

# Ou exécuter un exemple spécifique
python examples.py 1  # ETL Simple
python examples.py 6  # Pipeline Complet

# Exemples avancés avec connecteurs enterprise
python examples_advanced.py 1  # Snowflake ETL
python examples_advanced.py 2  # Databricks Unity Catalog
python examples_advanced.py 3  # Iceberg Lakehouse
python examples_advanced.py 4  # Pipeline Multi-Plateforme
```

## 📚 Documentation des Modules

### 🔧 Configuration (`config.py`)

Configuration centralisée avec optimisations Spark automatiques :

```python
from config import PySparkETLConfig

# Session Spark optimisée
spark = PySparkETLConfig.get_spark_session("Mon-App")

# Accès aux configurations
db_config = PySparkETLConfig.POSTGRES_CONFIG
aws_config = PySparkETLConfig.AWS_CONFIG
```

### 📥 Extracteurs (`extractors.py`)

Support de multiples sources de données :

```python
from extractors import ExtractorFactory

# Fichiers locaux
file_extractor = ExtractorFactory.create_extractor('file', spark)
df = file_extractor.extract_parquet("data/sales.parquet")

# Base de données
db_extractor = ExtractorFactory.create_extractor('database', spark)
df = db_extractor.extract_table("sales", db_type='postgresql')

# Cloud Storage
s3_extractor = ExtractorFactory.create_extractor('s3', spark)
df = s3_extractor.extract_from_s3("sales/2024/data.parquet")

# Streaming
stream_extractor = ExtractorFactory.create_extractor('streaming', spark)
df = stream_extractor.extract_kafka_stream("topic", "localhost:9092")
```

### 🔄 Transformateurs (`transformers.py`)

Pipeline de transformations avec cache intelligent :

```python
from transformers import TransformerPipeline, DataCleaner, DataValidator

# Pipeline avec cache
pipeline = TransformerPipeline(spark, enable_cache=True)

# Nettoyage
pipeline.add_data_cleaner(
    remove_duplicates=True,
    handle_missing={'strategy': 'median', 'columns': ['age']},
    standardize_text=['name', 'city']
)

# Validation
pipeline.add_data_validator(rules=[
    {'column': 'email', 'type': 'format', 'pattern': r'^[^@]+@[^@]+$'},
    {'column': 'age', 'type': 'range', 'min': 18, 'max': 100}
])

# Transformation métier
pipeline.add_data_transformer(
    derived_columns={
        'full_name': "concat(first_name, ' ', last_name)",
        'age_group': "case when age < 30 then 'Young' else 'Adult' end"
    }
)

# Exécution
df_transformed = pipeline.transform(df)
```

### 📤 Chargeurs (`loaders.py`)

Chargement optimisé vers multiples destinations :

```python
from loaders import LoaderFactory

# Fichiers avec partitioning
file_loader = LoaderFactory.create_loader('file', spark)
file_loader.load_parquet(df, "output/sales.parquet", 
                        partition_by=['year', 'month'])

# Base de données avec upsert
db_loader = LoaderFactory.create_loader('database', spark)
db_loader.load_with_upsert(df, "sales_table", 
                          key_columns=['id'], 
                          db_type='postgresql')

# Cloud avec optimisations
azure_loader = LoaderFactory.create_loader('azure', spark)
azure_loader.load_to_adls(df, "sales/processed.parquet",
                          storage_account='myaccount',
                          container='data')
```

## 🏢 Connecteurs Enterprise

### ❄️ Snowflake

Connecteur natif pour Snowflake avec optimisations performance :

```python
from extractors import ExtractorFactory
from loaders import LoaderFactory

# Extraction depuis Snowflake
snowflake_extractor = ExtractorFactory.create_extractor('snowflake', spark)

# Requête SQL optimisée
df = snowflake_extractor.extract_from_snowflake("""
    SELECT customer_id, product_category, 
           SUM(amount) as total_spent,
           COUNT(*) as transaction_count
    FROM sales_data 
    WHERE sale_date >= '2024-01-01'
    GROUP BY customer_id, product_category
""")

# Chargement avec MERGE (upsert)
snowflake_loader = LoaderFactory.create_loader('snowflake', spark)
success = snowflake_loader.load_snowflake_with_merge(
    df, 
    "customer_summary",
    merge_keys=['customer_id', 'product_category'],
    streaming=True,
    pre_actions="CREATE SCHEMA IF NOT EXISTS analytics"
)
```

**Fonctionnalités Snowflake :**
- ✅ Pushdown de prédicats automatique
- ✅ Compression et streaming optimisés
- ✅ MERGE (upsert) natif
- ✅ Authentification par clé privée
- ✅ Gestion des rôles et warehouses

### 🔥 Databricks

Intégration complète avec l'écosystème Databricks :

```python
# Unity Catalog
databricks_extractor = ExtractorFactory.create_extractor('databricks', spark)
df = databricks_extractor.extract_from_unity_catalog(
    "main.analytics.customer_data",
    filter="registration_date >= '2024-01-01'",
    columns=['customer_id', 'tier', 'region']
)

# Delta Lake avec optimisations
databricks_loader = LoaderFactory.create_loader('databricks', spark)
success = databricks_loader.load_to_delta_table(
    df,
    "/path/to/delta/table",
    mode='append',
    optimize_write=True,
    auto_compact=True,
    z_order_by=['customer_id', 'region']
)

# MERGE Delta Lake
success = databricks_loader.load_with_delta_merge(
    df,
    "main.gold.customer_360",
    merge_condition="target.customer_id = source.customer_id",
    when_matched_update=True,
    when_not_matched_insert=True
)
```

**Fonctionnalités Databricks :**
- ✅ Unity Catalog natif
- ✅ Delta Lake avec Z-Ordering
- ✅ Auto Optimize et Auto Compaction
- ✅ MERGE operations optimisées
- ✅ Time travel Delta

### ❄️ Apache Iceberg

Support complet d'Apache Iceberg pour lakehouse moderne :

```python
# Création de table Iceberg
iceberg_loader = LoaderFactory.create_loader('iceberg', spark)
success = iceberg_loader.create_iceberg_table(
    df,
    "sales_transactions",
    partition_by=['date', 'region'],
    table_properties={
        'write.format.default': 'parquet',
        'write.target-file-size-bytes': '134217728'  # 128MB
    }
)

# Time travel
iceberg_extractor = ExtractorFactory.create_extractor('iceberg', spark)

# Version spécifique
df_v1 = iceberg_extractor.extract_from_iceberg_table(
    "sales_transactions",
    snapshot_id="123456789"
)

# Timestamp spécifique
df_yesterday = iceberg_extractor.extract_from_iceberg_table(
    "sales_transactions", 
    as_of_timestamp="2024-01-15 10:00:00"
)

# Lecture incrémentale
df_incremental = iceberg_extractor.extract_iceberg_incremental(
    "sales_transactions",
    start_snapshot_id="123456789",
    end_snapshot_id="123456790"
)

# Métadonnées
metadata_df = iceberg_extractor.extract_iceberg_metadata(
    "sales_transactions",
    metadata_type="snapshots"  # snapshots, history, files, manifests
)
```

**Fonctionnalités Iceberg :**
- ✅ Time travel avec snapshots
- ✅ Schema evolution automatique
- ✅ Partitioning avancé (hidden partitioning)
- ✅ Lecture incrémentale optimisée
- ✅ Maintenance automatisée (expire, compact, orphan cleanup)

## ☁️ Connecteurs Cloud

### 🔷 Azure

#### ADLS Gen2 et Blob Storage

```python
from extractors import ExtractorFactory
from loaders import LoaderFactory

# Configuration automatique avec Service Principal
azure_extractor = ExtractorFactory.create_extractor('azure', spark)

# Extraction depuis ADLS
df = azure_extractor.extract_from_adls(
    "raw/sales/2024/data.parquet",
    storage_account='mystorageaccount',
    container='datalake',
    auth_method='service_principal'
)

# Chargement vers Blob Storage
azure_loader = LoaderFactory.create_loader('azure', spark)
azure_loader.load_to_blob(df, "processed/sales_summary.parquet",
                          storage_account='mystorageaccount',
                          container='processed-data')
```

#### Azure Synapse Analytics

```python
# Extraction depuis Synapse
df = azure_extractor.extract_from_synapse(
    """
    SELECT customer_id, SUM(amount) as total_sales
    FROM sales 
    WHERE date >= '2024-01-01'
    GROUP BY customer_id
    """,
    synapse_server='mysynapse-workspace',
    synapse_database='analytics'
)

# Chargement vers Synapse
azure_loader.load_to_synapse(df, "customer_summary",
                             synapse_server='mysynapse-workspace',
                             synapse_database='analytics')
```

### 🔶 Google Cloud Platform

#### Cloud Storage et BigQuery

```python
from extractors import ExtractorFactory
from loaders import LoaderFactory

# Extraction depuis GCS
gcp_extractor = ExtractorFactory.create_extractor('gcp', spark)
df = gcp_extractor.extract_from_gcs(
    "raw/sales/2024/data.parquet",
    bucket='my-data-lake',
    project_id='my-analytics-project'
)

# Chargement vers BigQuery avec partitioning
gcp_loader = LoaderFactory.create_loader('gcp', spark)
gcp_loader.load_to_bigquery(df, "sales_summary",
                            project_id='my-analytics-project',
                            dataset='analytics',
                            partition_field='date',
                            clustering_fields=['region', 'product'])
```

#### BigQuery avec requêtes complexes

```python
# Extraction avec requête BigQuery
df = gcp_extractor.extract_from_bigquery(
    """
    SELECT 
        DATE_TRUNC(date, MONTH) as month,
        region,
        SUM(amount) as monthly_sales,
        COUNT(DISTINCT customer_id) as unique_customers
    FROM `my-project.sales.transactions`
    WHERE date >= '2024-01-01'
    GROUP BY 1, 2
    ORDER BY 1, 2
    """,
    project_id='my-analytics-project'
)
```

### ☁️ AWS S3

```python
# S3 avec différents formats
s3_loader = LoaderFactory.create_loader('s3', spark)

# Parquet partitionné
s3_loader.load_to_s3(df, "sales/year=2024/month=01/data.parquet",
                     file_format='parquet',
                     partition_by=['region'])

# Delta Lake sur S3
s3_loader.load_to_s3(df, "delta/sales_table/",
                     file_format='delta',
                     mode='append')
```

## 📊 Exemples d'Utilisation

### Exemple 1: ETL Simple

```python
# Voir examples.py - example_1_simple_etl()
python examples.py 1
```

### Exemple 2: Contrôle Qualité

```python
from utilities import DataQualityChecker

# Configuration des règles
quality_checker = DataQualityChecker(spark)
quality_checker.add_null_check("customer_id", max_null_percentage=0.0)
quality_checker.add_range_check("age", 18, 100)
quality_checker.add_format_check("email", r'^[^@]+@[^@]+\.[^@]+$')

# Exécution des contrôles
results = quality_checker.check_quality(df)

# Rapport de qualité
report = quality_checker.generate_quality_report(results)
print(f"Score de qualité: {report['summary']['overall_score']:.1f}%")
```

### Exemple 3: Orchestration

```python
from orchestrator import ETLOrchestrator, ETLJob

# Définition d'un job
job = ETLJob(
    job_id="daily_sales_etl",
    name="ETL Ventes Quotidien",
    extract_config={
        'source_type': 'database',
        'source': 'sales_table',
        'db_type': 'postgresql'
    },
    transform_config={
        'steps': [
            {'type': 'clean', 'params': {'remove_duplicates': True}},
            {'type': 'transform', 'params': {'aggregations': {...}}}
        ]
    },
    load_config={
        'destination_type': 's3',
        'destination': 'sales/processed/daily_summary.parquet'
    },
    schedule_config={
        'type': 'daily',
        'time': '02:00'
    }
)

# Orchestration
orchestrator = ETLOrchestrator(spark)
orchestrator.register_job(job)
orchestrator.start_scheduler()
```

### Exemple 4: Streaming ETL

```python
from extractors import ExtractorFactory
from loaders import LoaderFactory

# Stream depuis Kafka
streaming_extractor = ExtractorFactory.create_extractor('streaming', spark)
stream_df = streaming_extractor.extract_kafka_stream(
    "user_events",
    bootstrap_servers="localhost:9092"
)

# Transformations streaming
processed_stream = stream_df.select("*") \
    .withColumn("processed_time", current_timestamp()) \
    .groupBy(window("timestamp", "5 minutes"), "user_id") \
    .agg(count("*").alias("event_count"))

# Sink vers Delta Lake
streaming_loader = LoaderFactory.create_loader('streaming', spark)
query = streaming_loader.load_to_streaming_sink(
    processed_stream,
    sink_type='delta',
    output_path="delta/user_events_processed/",
    trigger={'processingTime': '30 seconds'},
    checkpoint_location="checkpoints/user_events/"
)

query.awaitTermination()
```

## 🔧 Configuration Avancée

### Optimisations Spark

```python
# Configuration dans config.py
SPARK_CONFIGS = {
    # Performance
    'spark.sql.adaptive.enabled': 'true',
    'spark.sql.adaptive.coalescePartitions.enabled': 'true',
    'spark.sql.adaptive.skewJoin.enabled': 'true',
    
    # Delta Lake
    'spark.sql.extensions': 'io.delta.sql.DeltaSparkSessionExtension',
    'spark.sql.catalog.spark_catalog': 'org.apache.spark.sql.delta.catalog.DeltaCatalog',
    
    # Cloud Storage
    'spark.hadoop.fs.s3a.impl': 'org.apache.hadoop.fs.s3a.S3AFileSystem',
    'spark.hadoop.fs.azure.account.auth.type': 'OAuth',
    
    # Performance Tuning
    'spark.executor.instances': '4',
    'spark.executor.cores': '4',
    'spark.executor.memory': '8g',
    'spark.driver.memory': '4g',
    'spark.driver.maxResultSize': '2g'
}
```

### Configuration par Environnement

```python
# config.py supporte différents environnements
import os
from config import PySparkETLConfig

# Développement
if os.getenv('ENVIRONMENT') == 'dev':
    spark = PySparkETLConfig.get_spark_session("ETL-Dev", master="local[2]")

# Production
elif os.getenv('ENVIRONMENT') == 'prod':
    spark = PySparkETLConfig.get_spark_session("ETL-Prod", master="yarn")
```

## 📈 Monitoring et Qualité

### Dashboard de Monitoring

```python
from utilities import PerformanceMonitor, SparkUIExtractor

# Monitoring en temps réel
monitor = PerformanceMonitor(spark)
monitor.start_monitoring("my_job")

# ... exécution ETL ...

report = monitor.stop_monitoring("my_job", result_df)
print(f"Durée: {report['performance']['duration_seconds']:.2f}s")

# Extraction métriques Spark UI
ui_extractor = SparkUIExtractor(spark)
job_metrics = ui_extractor.get_job_metrics()
stage_metrics = ui_extractor.get_stage_metrics()
```

### Alerting Automatique

```python
from utilities import Notifier

notifier = Notifier()

# Configuration des seuils d'alerte
if job_duration > 3600:  # Plus d'1 heure
    notifier.send_slack_notification(
        webhook_url="https://hooks.slack.com/...",
        message="⚠️ Job ETL dépassé le SLA (>1h)",
        channel="#data-alerts"
    )

if quality_score < 80:  # Score qualité < 80%
    notifier.send_email(
        to_emails=["data-team@company.com"],
        subject="🚨 Alerte Qualité Données",
        body=f"Score qualité: {quality_score}%"
    )
```

### Audit et Conformité

```python
from utilities import AuditTrail

audit = AuditTrail(spark)

# Traçabilité des accès données
audit.log_data_access(
    source="customer_table",
    operation="read",
    user="data_analyst",
    rows_affected=150000
)

# Traçabilité des transformations
audit.log_operation(
    operation_type="data_transformation",
    details={
        'transformations': ['remove_duplicates', 'aggregate'],
        'input_rows': 150000,
        'output_rows': 120000
    },
    user="etl_service"
)

# Génération de rapports d'audit
audit_report = audit.get_audit_report(
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 1, 31),
    operation_type="data_access"
)
```

## 🏢 Déploiement en Production

### Docker

```dockerfile
FROM openjdk:11-jre-slim

# Installation Python et Spark
RUN apt-get update && apt-get install -y python3 python3-pip
COPY requirements.txt .
RUN pip3 install -r requirements.txt

# Configuration Spark
ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin

# Application ETL
COPY . /app
WORKDIR /app

CMD ["python3", "examples.py", "6"]
```

### Kubernetes

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: pyspark-etl
spec:
  replicas: 1
  selector:
    matchLabels:
      app: pyspark-etl
  template:
    metadata:
      labels:
        app: pyspark-etl
    spec:
      containers:
      - name: pyspark-etl
        image: pyspark-etl:latest
        env:
        - name: SPARK_MASTER
          value: "k8s://https://kubernetes.default.svc:443"
        - name: AWS_ACCESS_KEY_ID
          valueFrom:
            secretKeyRef:
              name: aws-credentials
              key: access-key-id
        resources:
          requests:
            memory: "4Gi"
            cpu: "2"
          limits:
            memory: "8Gi"
            cpu: "4"
```

### Apache Airflow

```python
from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=30)
}

dag = DAG(
    'pyspark_etl_pipeline',
    default_args=default_args,
    description='Pipeline ETL PySpark',
    schedule_interval='0 2 * * *',  # Tous les jours à 2h
    catchup=False
)

etl_task = BashOperator(
    task_id='run_etl_pipeline',
    bash_command='cd /opt/pyspark-etl && python examples.py 6',
    dag=dag
)
```

### Monitoring Production

```python
# Configuration monitoring production
import prometheus_client
from utilities import PerformanceMonitor

# Métriques Prometheus
job_duration = prometheus_client.Gauge('etl_job_duration_seconds', 'ETL Job Duration')
rows_processed = prometheus_client.Counter('etl_rows_processed_total', 'Total Rows Processed')
quality_score = prometheus_client.Gauge('etl_quality_score', 'Data Quality Score')

# Integration dans le pipeline
def production_etl():
    with job_duration.time():
        # Exécution ETL
        result = run_etl_pipeline()
        
        # Métriques
        rows_processed.inc(result['rows_processed'])
        quality_score.set(result['quality_score'])
```

## 📞 Support et Contribution

### 🐛 Signaler un Bug

1. Vérifier les [issues existantes](issues)
2. Créer une nouvelle issue avec :
   - Description détaillée
   - Étapes de reproduction
   - Logs d'erreur
   - Version de Spark/Python

### 💡 Demander une Fonctionnalité

1. Ouvrir une issue "Feature Request"
2. Décrire le besoin métier
3. Proposer une implémentation si possible

### 🤝 Contribuer

1. Fork du repository
2. Créer une branche feature
3. Développer avec tests
4. Pull Request avec description

### 📋 Roadmap

- [ ] Support Apache Iceberg
- [ ] Connecteur Snowflake
- [ ] Interface Web (Dashboard)
- [ ] Support Kubernetes natif
- [ ] ML Pipeline intégration

## 📄 Licence

MIT License - voir [LICENSE](LICENSE) pour les détails.

---

## 📧 Copyright & Contact

**© 2024 Block-it**  
Email: info@block-it.be  
Website: [https://block-it.be](https://block-it.be)

---

**🌟 Cette suite ETL PySpark vous permet de couvrir 80% des cas d'usage ETL en production avec une architecture moderne, scalable et maintenue !**
