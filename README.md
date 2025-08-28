# 🚀 Frameworks ETL Multi-Langages

Suite complète de frameworks ETL couvrant **95% des cas d'usage enterprise** en ingénierie des données.

## 📁 Structure du Repository

```
Framworks/
├── Python/              # Suite ETL Python avec Pandas
├── Scala/               # Suite ETL Scala avec Apache Spark  
├── PySpark/             # Suite ETL PySpark avec connecteurs enterprise
└── README.md            # Ce fichier
```

## 🌟 Suites ETL Disponibles

### 🐍 **Python ETL Suite**
- **Framework** : Python + Pandas + SQLAlchemy
- **Cas d'usage** : ETL classiques, prototypage rapide, scripts automation
- **Sources/Destinations** : Fichiers (CSV, JSON, Excel, Parquet), SQL, MongoDB, APIs
- **Couverture** : ~80% des cas ETL standard

**[📖 Documentation Python →](Python/README.md)**

---

### 🔥 **Scala ETL Suite** 
- **Framework** : Scala + Apache Spark + Type Safety
- **Cas d'usage** : Big Data, performance critique, environnements Spark
- **Sources/Destinations** : Formats Big Data, bases distribuées, streaming
- **Couverture** : ~85% des cas Big Data

**[📖 Documentation Scala →](Scala/README.md)**

---

### ⚡ **PySpark ETL Suite**
- **Framework** : PySpark + Connecteurs Enterprise + Cloud Native
- **Cas d'usage** : Enterprise, multi-cloud, lakehouses modernes
- **Sources/Destinations** : **Snowflake, Databricks, Iceberg** + tous clouds (AWS, Azure, GCP)
- **Couverture** : ~95% des cas enterprise

**[📖 Documentation PySpark →](PySpark/README.md)**

## 🎯 Guide de Choix

| **Critère** | **Python** | **Scala** | **PySpark** |
|------------|------------|-----------|-------------|
| **Facilité d'apprentissage** | ⭐⭐⭐ | ⭐⭐ | ⭐⭐⭐ |
| **Performance Big Data** | ⭐ | ⭐⭐⭐ | ⭐⭐⭐ |
| **Connecteurs Enterprise** | ⭐⭐ | ⭐⭐ | ⭐⭐⭐ |
| **Écosystème ML** | ⭐⭐ | ⭐⭐ | ⭐⭐⭐ |
| **Type Safety** | ⭐ | ⭐⭐⭐ | ⭐ |
| **Communauté** | ⭐⭐⭐ | ⭐⭐ | ⭐⭐⭐ |

## 🚀 Démarrage Rapide

### Option 1: Python (Recommandé pour débuter)
```bash
cd Python/
pip install -r requirements.txt
python quick_start.py
```

### Option 2: Scala (Pour le Big Data)
```bash
cd Scala/
sbt compile
sbt "runMain etl.examples.ETLExamples"
```

### Option 3: PySpark (Pour l'Enterprise)
```bash
cd PySpark/
pip install -r requirements.txt
python quick_start.py
# Ou exemples avancés:
python examples_advanced.py 1  # Snowflake
```

## 🏢 Fonctionnalités Enterprise

### ☁️ **Connecteurs Cloud**
- **AWS** : S3, RDS, Redshift, Kinesis
- **Azure** : ADLS Gen2, Synapse Analytics, Blob Storage
- **GCP** : BigQuery, Cloud Storage, Datastore

### 🏛️ **Plateformes Data**
- **Snowflake** : Data warehouse cloud-native
- **Databricks** : Lakehouse avec Unity Catalog
- **Apache Iceberg** : Table format avec time travel

### 🌊 **Streaming & Real-time**
- **Apache Kafka** : Streaming haute performance
- **Delta Lake** : Lakehouse avec versioning
- **File Streaming** : Surveillance de répertoires

## 📊 Cas d'Usage par Industrie

### 🏦 **Finance**
- Reconciliation de données multi-sources
- Calculs de risque en temps réel
- Reporting réglementaire automatisé
- Détection de fraude

### 🛒 **E-commerce**
- Pipelines de recommandations
- Analytics comportementales
- Inventory management en temps réel
- Customer 360 views

### 🏥 **Santé**
- Intégration dossiers patients
- Analytics épidémiologiques  
- Conformité GDPR/HIPAA
- Recherche clinique

### 🏭 **Industrie**
- IoT et capteurs industriels
- Maintenance prédictive
- Supply chain optimization
- Quality control automatisé

## 🛠️ Fonctionnalités Avancées

### 🔍 **Qualité des Données**
- Règles de validation configurables
- Profilage automatique des datasets
- Détection d'anomalies en temps réel
- Audit trail complet

### 📈 **Monitoring & Observabilité**
- Métriques de performance Spark
- Dashboards temps réel
- Alerting intelligent
- Logging structuré

### 🎼 **Orchestration**
- Workflows avec dépendances
- Retry automatique avec backoff
- Planification cron-like
- Notifications multi-canaux

## 🗺️ Architecture Recommandée

```mermaid
graph TB
    A[Sources Diverses] --> B[Ingestion Layer]
    B --> C[Processing Layer]
    C --> D[Storage Layer]
    D --> E[Consumption Layer]
    
    B --> B1[Python ETL<br/>Scripts légers]
    B --> B2[Scala ETL<br/>Big Data]
    B --> B3[PySpark ETL<br/>Enterprise]
    
    C --> C1[Transformations]
    C --> C2[Validation Qualité]
    C --> C3[Enrichissement]
    
    D --> D1[Data Lake<br/>Iceberg/Delta]
    D --> D2[Data Warehouse<br/>Snowflake]
    D --> D3[OLTP Databases]
    
    E --> E1[BI Tools]
    E --> E2[ML Platforms]
    E --> E3[Applications]
```

## 📚 Exemples Complets

Chaque suite contient des exemples progressifs :

1. **🎯 ETL Simple** : CSV → Transformations → Parquet
2. **🔍 Contrôle Qualité** : Validation avancée + monitoring
3. **☁️ Cloud Native** : Multi-cloud avec authentification
4. **🎼 Orchestration** : Workflows complexes avec dépendances
5. **🌊 Streaming** : Temps réel avec Kafka + Delta Lake
6. **🏢 Enterprise** : Pipeline complet multi-plateforme

## 🔧 Configuration

Chaque suite utilise des variables d'environnement pour la configuration :

```env
# Bases de données
POSTGRES_HOST=localhost
MONGO_URI=mongodb://localhost:27017/

# Cloud providers
AWS_ACCESS_KEY_ID=your_key
AZURE_STORAGE_ACCOUNT=your_account
GCP_PROJECT_ID=your_project

# Enterprise platforms
SNOWFLAKE_ACCOUNT=your_account
DATABRICKS_SERVER_HOSTNAME=your_workspace
ICEBERG_WAREHOUSE_PATH=/path/to/warehouse
```

## 🤝 Contribution

1. **Fork** le repository
2. **Créer** une branche feature (`git checkout -b feature/amazing-feature`)
3. **Commit** vos changements (`git commit -m 'Add amazing feature'`)
4. **Push** vers la branche (`git push origin feature/amazing-feature`)
5. **Ouvrir** une Pull Request

## 📈 Roadmap

- [ ] **Connecteur Confluent** (Kafka managed)
- [ ] **Support Apache Airflow** natif
- [ ] **Interface Web** pour la gestion des pipelines
- [ ] **Templates industry-specific** (finance, santé, etc.)
- [ ] **Support Kubernetes** avec Helm charts
- [ ] **Integration MLOps** (MLflow, Kubeflow)

## 📧 Copyright & Contact

**© 2024 Block-it**  
Email: info@block-it.be  
Website: [https://block-it.be](https://block-it.be)

## 📄 Licence

MIT License - voir [LICENSE](LICENSE) pour les détails.

---

**🌟 Ces frameworks ETL vous permettent de couvrir 95% des cas d'usage en ingénierie des données, du prototypage rapide aux architectures enterprise les plus exigeantes !**
