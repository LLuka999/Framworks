# Scripts ETL Python - Suite Complète

Cette suite de scripts Python couvre 80% des cas d'usage en ETL (Extract, Transform, Load) pour l'ingénierie des données.

## 📁 Structure du Projet

```
Python/
├── config.py              # Configuration centralisée
├── logger.py              # Système de logging
├── extractors.py          # Extracteurs de données
├── transformers.py        # Transformateurs de données
├── loaders.py            # Chargeurs de données
├── orchestrator.py       # Orchestrateur ETL principal
├── utilities.py          # Utilitaires (qualité, monitoring)
├── examples.py           # Exemples d'utilisation
├── requirements.txt      # Dépendances Python
└── README.md            # Cette documentation
```

## 🚀 Installation Rapide

1. **Installer les dépendances :**
```bash
pip install -r requirements.txt
```

2. **Configurer l'environnement :**
```bash
# Créer un fichier .env avec vos configurations
cp .env.example .env
# Éditer le fichier .env avec vos paramètres
```

3. **Tester l'installation :**
```python
python examples.py
```

## 📊 Fonctionnalités Principales

### 🔄 Extracteurs de Données (`extractors.py`)
- **Fichiers locaux** : CSV, Excel, JSON, XML, Parquet
- **Bases de données** : PostgreSQL, MySQL, SQLite
- **NoSQL** : MongoDB
- **APIs REST** : Extraction avec authentification
- **Cloud** : Amazon S3
- **Factory Pattern** pour créer les extracteurs appropriés

**Exemple d'utilisation :**
```python
from extractors import ExtractorFactory

# Extraction CSV
extractor = ExtractorFactory.create_extractor('file')
df = extractor.extract_csv('data/sales.csv', encoding='utf-8')

# Extraction base de données
db_extractor = ExtractorFactory.create_extractor('database')
df = db_extractor.extract_sql("SELECT * FROM customers", db_type='postgresql')
```

### 🔧 Transformateurs de Données (`transformers.py`)
- **Nettoyage** : Doublons, valeurs manquantes, valeurs aberrantes
- **Validation** : Types, plages, patterns regex
- **Transformation** : Agrégation, pivot, fusion, colonnes dérivées
- **Normalisation** : Min-Max, Z-score, robuste
- **Pipeline** : Chaînage des transformations

**Exemple d'utilisation :**
```python
from transformers import TransformerPipeline, DataCleaner, DataValidator

# Créer un pipeline
pipeline = TransformerPipeline()
cleaner = DataCleaner()

# Ajouter des étapes
pipeline.add_step(cleaner, 'remove_duplicates', subset=['id'])
pipeline.add_step(cleaner, 'handle_missing_values', strategy='fill', fill_value=0)

# Exécuter
df_clean = pipeline.execute(df)
```

### 📤 Chargeurs de Données (`loaders.py`)
- **Fichiers** : CSV, Excel, JSON, Parquet
- **Bases de données** : Insertion, upsert, création de tables
- **NoSQL** : MongoDB
- **APIs** : POST/PUT vers endpoints REST
- **Cloud** : Amazon S3
- **Multi-destination** : Chargement simultané vers plusieurs destinations

**Exemple d'utilisation :**
```python
from loaders import LoaderFactory

# Chargement vers fichier
loader = LoaderFactory.create_loader('file')
success = loader.load_csv(df, 'output/processed_data.csv')

# Chargement vers base de données
db_loader = LoaderFactory.create_loader('database')
success = db_loader.load_to_sql(df, 'customer_data', if_exists='append')
```

### 🎯 Orchestrateur ETL (`orchestrator.py`)
- **Jobs ETL** : Définition et configuration complète
- **Dépendances** : Gestion des dépendances entre jobs
- **Planification** : Cron-like scheduling
- **Retry Logic** : Gestion automatique des échecs
- **Monitoring** : Suivi en temps réel
- **Persistance** : Sauvegarde/chargement de configuration

**Exemple d'utilisation :**
```python
from orchestrator import ETLJob, ETLOrchestrator

# Créer un job
job = ETLJob("sales_etl", "Traitement des ventes")
job.set_extraction(source_type='file', file_type='csv', file_path='sales.csv')
job.set_transformation([
    {'type': 'cleaner', 'method': 'remove_duplicates'},
    {'type': 'validator', 'method': 'validate_data_types', 'params': {...}}
])
job.set_loading(destination_type='database', table_name='sales_processed')

# Exécuter
orchestrator = ETLOrchestrator()
orchestrator.add_job(job)
execution = orchestrator.execute_job("sales_etl")
```

### 🔍 Utilitaires (`utilities.py`)
- **Qualité des données** : Scoring automatique, détection de problèmes
- **Monitoring** : Métriques de performance, utilisation système
- **Notifications** : Email automatique sur succès/échec
- **Profilage** : Analyse statistique complète des datasets
- **Helpers** : Gestion de fichiers, calcul de hash

## 📝 Exemples Pratiques

### Exemple 1 : ETL Simple Fichier à Fichier
```python
from extractors import ExtractorFactory
from transformers import DataCleaner
from loaders import LoaderFactory

# Extraction
extractor = ExtractorFactory.create_extractor('file')
df = extractor.extract_csv('input/sales.csv')

# Transformation
cleaner = DataCleaner()
df_clean = cleaner.remove_duplicates(df)
df_clean = cleaner.handle_missing_values(df_clean, strategy='fill', fill_value=0)

# Chargement
loader = LoaderFactory.create_extractor('file')
loader.load_csv(df_clean, 'output/sales_clean.csv')
```

### Exemple 2 : ETL Base de Données Complète
```python
from orchestrator import ETLJob, ETLOrchestrator

# Configuration du job
job = ETLJob("customer_analysis", "Analyse des clients")

job.set_extraction(
    source_type='database',
    query="SELECT * FROM customers WHERE created_date >= CURRENT_DATE - INTERVAL '30 days'",
    db_type='postgresql'
)

job.set_transformation([
    {
        'type': 'cleaner',
        'method': 'standardize_text',
        'params': {'columns': ['name', 'email'], 'lowercase': True}
    },
    {
        'type': 'transformer',
        'method': 'aggregate_data',
        'params': {
            'group_by': ['country'],
            'aggregations': {'revenue': 'sum', 'orders': 'count'}
        }
    }
])

job.set_loading(
    destination_type='database',
    table_name='customer_analysis_monthly',
    if_exists='replace'
)

# Planification quotidienne
job.set_schedule(schedule_type='daily', time='02:00')

# Exécution
orchestrator = ETLOrchestrator()
orchestrator.add_job(job)
orchestrator.setup_scheduler()
orchestrator.start_scheduler()  # Lance le planificateur
```

### Exemple 3 : Qualité et Monitoring
```python
from utilities import DataQualityChecker, PerformanceMonitor, DataProfiler

# Vérification de qualité
quality_checker = DataQualityChecker()
quality_report = quality_checker.check_data_quality(df, rules={
    'age': {'range': (0, 120)},
    'email': {'pattern': r'^[^@]+@[^@]+\.[^@]+$'}
})

# Monitoring des performances
monitor = PerformanceMonitor()
monitor.start_monitoring("etl_process")
# ... traitement ...
metrics = monitor.stop_monitoring("etl_process")

# Profilage des données
profiler = DataProfiler()
profile = profiler.generate_profile(df)
```

## ⚙️ Configuration

### Variables d'Environnement (.env)
```env
# Base de données PostgreSQL
PG_HOST=localhost
PG_PORT=5432
PG_DATABASE=etl_db
PG_USERNAME=postgres
PG_PASSWORD=password

# MongoDB
MONGO_URI=mongodb://localhost:27017/
MONGO_DATABASE=etl_db

# AWS S3
AWS_REGION=eu-west-1
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
AWS_S3_BUCKET=your-bucket

# Email (notifications)
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your_email@gmail.com
SMTP_PASSWORD=your_app_password
SMTP_USE_TLS=True

# Logging
LOG_LEVEL=INFO
```

### Structure des Répertoires
```
data/
├── input/          # Fichiers source
├── output/         # Fichiers de sortie
├── temp/           # Fichiers temporaires
└── logs/           # Logs d'exécution
```

## 🎯 Cas d'Usage Couverts (80%)

1. **Migration de données** entre systèmes
2. **Nettoyage et standardisation** de datasets
3. **Agrégation et reporting** automatisé
4. **Synchronisation** de données en temps réel
5. **Validation et contrôle qualité** automatique
6. **Transformation de formats** (CSV ↔ JSON ↔ Excel ↔ Parquet)
7. **Intégration d'APIs** tierces
8. **Sauvegarde et archivage** automatisé
9. **Monitoring et alerting** des processus
10. **Traitement par lots** (batch processing)

## 🔧 Personnalisation

### Ajouter un Nouveau Type d'Extracteur
```python
class MonExtracteur(BaseExtractor):
    def extract(self, source: str, **kwargs) -> pd.DataFrame:
        # Votre logique d'extraction
        return df

# Enregistrer dans la factory
ExtractorFactory.extractors['mon_type'] = MonExtracteur
```

### Créer une Transformation Personnalisée
```python
class MonTransformateur(BaseTransformer):
    def ma_transformation(self, df: pd.DataFrame, **kwargs) -> pd.DataFrame:
        # Votre logique de transformation
        return df_transformed

# Utiliser dans un pipeline
pipeline.add_step(MonTransformateur(), 'ma_transformation', param1='valeur')
```

## 📊 Monitoring et Logging

- **Logs rotatifs** avec rétention automatique
- **Métriques de performance** (CPU, mémoire, durée)
- **Notifications email** automatiques
- **Dashboard de statut** des jobs
- **Historique d'exécution** complet

## 🚨 Gestion d'Erreurs

- **Retry automatique** avec backoff exponentiel
- **Gestion des dépendances** entre jobs
- **Rollback** en cas d'échec partiel
- **Notifications d'alerte** configurables
- **Logs détaillés** pour le debugging

## 🔒 Sécurité

- **Variables d'environnement** pour les credentials
- **Chiffrement** des mots de passe
- **Validation d'entrée** stricte
- **Sandboxing** des transformations custom
- **Audit trail** complet

## 📈 Performance

- **Traitement par chunks** pour les gros volumes
- **Parallélisation** des tâches indépendantes
- **Cache intelligent** des résultats intermédiaires
- **Optimisation mémoire** automatique
- **Monitoring en temps réel**

## 🆘 Support et Maintenance

- **Tests unitaires** complets
- **Documentation** intégrée
- **Exemples** pratiques
- **Logs détaillés** pour le debugging
- **Communauté active** de développeurs

---

## 📧 Copyright & Contact

**© 2024 Block-it**  
Email: info@block-it.be  
Website: [https://block-it.be](https://block-it.be)

---

*Cette suite ETL Python est conçue pour être robuste, scalable et facile à utiliser. Elle couvre la majorité des besoins en ingénierie des données tout en restant extensible pour des cas d'usage spécifiques.*
