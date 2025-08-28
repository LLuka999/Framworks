# Scripts ETL Scala - Suite Complète

Cette suite de scripts Scala couvre 80% des cas d'usage en ETL (Extract, Transform, Load) pour l'ingénierie des données, utilisant Apache Spark pour le traitement distribué.

## 📁 Structure du Projet

```
Scala/
├── build.sbt                          # Configuration SBT
├── src/main/
│   ├── scala/etl/
│   │   ├── config/ETLConfig.scala      # Configuration centralisée
│   │   ├── logger/ETLLogger.scala      # Système de logging
│   │   ├── extractors/Extractors.scala # Extracteurs de données
│   │   ├── transformers/Transformers.scala # Transformateurs de données
│   │   ├── loaders/Loaders.scala      # Chargeurs de données
│   │   ├── orchestrator/Orchestrator.scala # Orchestrateur ETL principal
│   │   ├── utilities/Utilities.scala  # Utilitaires (qualité, monitoring)
│   │   └── examples/ETLExamples.scala # Exemples d'utilisation
│   └── resources/
│       └── application.conf           # Configuration Typesafe
└── README.md                          # Cette documentation
```

## 🚀 Installation Rapide

1. **Prérequis :**
```bash
# Java 8 ou 11
java -version

# SBT (Scala Build Tool)
# Windows: choco install sbt
# MacOS: brew install sbt
# Linux: Voir https://www.scala-sbt.org/download.html
```

2. **Compiler le projet :**
```bash
cd Scala
sbt compile
```

3. **Tester l'installation :**
```bash
sbt "runMain etl.examples.ETLExamples"
```

## 📊 Fonctionnalités Principales

### 🔄 Extracteurs de Données (`Extractors.scala`)
- **Fichiers** : CSV, Excel, JSON, XML, Parquet
- **Bases de données** : PostgreSQL, MySQL via JDBC
- **NoSQL** : MongoDB
- **APIs REST** : Extraction avec STTP client
- **Cloud** : Amazon S3
- **Spark natif** : Optimisé pour le traitement distribué

**Exemple d'utilisation :**
```scala
import etl.extractors.ExtractorFactory

// Extraction CSV
val extractor = ExtractorFactory.createExtractor("file")
val df = extractor.extractCsv("data/sales.csv").get

// Extraction base de données
val dbExtractor = ExtractorFactory.createExtractor("database")
val df = dbExtractor.extractSql("SELECT * FROM customers", "postgresql").get
```

### 🔧 Transformateurs de Données (`Transformers.scala`)
- **Nettoyage** : Doublons, valeurs manquantes, valeurs aberrantes
- **Validation** : Types, plages, patterns avec Spark SQL
- **Transformation** : Agrégation, pivot, fusion, colonnes dérivées
- **Normalisation** : Min-Max, Z-score, robuste
- **Pipeline** : Chaînage des transformations avec gestion d'erreur

**Exemple d'utilisation :**
```scala
import etl.transformers.{TransformerPipeline, DataCleaner}

// Créer un pipeline
val pipeline = new TransformerPipeline()
val cleaner = new DataCleaner()

// Ajouter des étapes
pipeline
  .addStep(cleaner, "removeDuplicates", Map("subset" -> Seq("id")))
  .addStep(cleaner, "handleMissingValues", Map("strategy" -> "fill", "fillValue" -> 0))

// Exécuter
val dfClean = pipeline.execute(df).get
```

### 📤 Chargeurs de Données (`Loaders.scala`)
- **Fichiers** : CSV, Excel, JSON, Parquet avec coalescing
- **Bases de données** : Insertion parallèle, upsert, création de tables
- **NoSQL** : MongoDB avec Spark connector
- **APIs** : POST/PUT vers endpoints REST
- **Cloud** : Amazon S3 avec configuration automatique
- **Multi-destination** : Chargement simultané avec gestion d'erreur

**Exemple d'utilisation :**
```scala
import etl.loaders.LoaderFactory

// Chargement vers fichier
val loader = LoaderFactory.createLoader("file")
val success = loader.loadCsv(df, "output/processed_data.csv").get

// Chargement vers base de données
val dbLoader = LoaderFactory.createLoader("database")
val success = dbLoader.loadToSql(df, "customer_data", "postgresql").get
```

### 🎯 Orchestrateur ETL (`Orchestrator.scala`)
- **Jobs ETL** : Configuration complète E-T-L avec validation
- **Dépendances** : Gestion des prérequis entre jobs
- **Planification** : Scheduler avec expressions cron
- **Retry Logic** : Gestion automatique des échecs avec backoff
- **Monitoring** : Suivi en temps réel avec métriques Spark
- **Persistance** : Sauvegarde/chargement JSON avec Circe

**Exemple d'utilisation :**
```scala
import etl.orchestrator.{ETLJob, ETLOrchestrator}

// Créer un job
val job = new ETLJob("sales_etl", "Traitement des ventes")
job.setExtraction("database", Map("query" -> "SELECT * FROM sales"))
job.setTransformation(Seq(
  Map("type" -> "cleaner", "method" -> "removeDuplicates"),
  Map("type" -> "validator", "method" -> "validateDataTypes", "params" -> Map(...))
))
job.setLoading("file", Map("filePath" -> "output.csv"))
job.setSchedule("daily", Map("time" -> "02:00"))

// Exécuter
val orchestrator = ETLOrchestrator()
orchestrator.addJob(job)
val execution = orchestrator.executeJob("sales_etl").get
```

### 🔍 Utilitaires (`Utilities.scala`)
- **Qualité des données** : Scoring automatique avec algorithmes statistiques
- **Monitoring** : Métriques JVM, CPU, mémoire
- **Notifications** : Email automatique avec JavaMail
- **Profilage** : Analyse statistique complète des DataFrames
- **Helpers** : Gestion de fichiers, calcul de hash, nettoyage

## 📝 Exemples Pratiques

### Exemple 1 : ETL Simple Fichier à Fichier
```scala
import etl.extractors.ExtractorFactory
import etl.transformers.DataCleaner
import etl.loaders.LoaderFactory

// Extraction
val extractor = ExtractorFactory.createExtractor("file")
val df = extractor.extractCsv("data.csv").get

// Transformation
val cleaner = new DataCleaner()
val dfClean = cleaner.removeDuplicates(df).get

// Chargement
val loader = LoaderFactory.createLoader("database")
val success = loader.loadToSql(dfClean, "clean_data").get
```

### Exemple 2 : ETL Base de Données Complète avec Spark
```scala
import etl.orchestrator.{ETLJob, ETLOrchestrator}

// Configuration du job
val job = new ETLJob("customer_analysis", "Analyse des clients")

job.setExtraction("database", Map(
  "query" -> "SELECT * FROM customers WHERE created_date >= CURRENT_DATE - INTERVAL '30 days'",
  "dbType" -> "postgresql"
))

job.setTransformation(Seq(
  Map(
    "type" -> "cleaner",
    "method" -> "standardizeText",
    "params" -> Map("columns" -> Seq("name", "email"), "textOptions" -> Map("lowercase" -> true))
  ),
  Map(
    "type" -> "transformer",
    "method" -> "aggregateData",
    "params" -> Map(
      "groupBy" -> Seq("country"),
      "aggregations" -> Map("revenue" -> "sum", "orders" -> "count")
    )
  )
))

job.setLoading("database", Map(
  "tableName" -> "customer_analysis_monthly",
  "mode" -> "overwrite"
))

// Planification quotidienne
job.setSchedule("daily", Map("time" -> "02:00"))

// Exécution
val orchestrator = ETLOrchestrator()
orchestrator.addJob(job)
orchestrator.setupScheduler()
orchestrator.startScheduler() // Lance le planificateur
```

### Exemple 3 : Qualité et Monitoring avec Spark
```scala
import etl.utilities.{DataQualityChecker, PerformanceMonitor, DataProfiler}

// Vérification de qualité
val qualityChecker = DataQualityChecker()
val qualityReport = qualityChecker.checkDataQuality(df, Map(
  "age" -> Map("range" -> Seq(0, 120)),
  "email" -> Map("pattern" -> "^[^@]+@[^@]+\\.[^@]+$")
))

// Monitoring des performances
val monitor = PerformanceMonitor()
monitor.startMonitoring("etl_process")
// ... traitement ...
val metrics = monitor.stopMonitoring("etl_process")

// Profilage des données
val profiler = DataProfiler()
val profile = profiler.generateProfile(df)
```

## ⚙️ Configuration

### Configuration Typesafe (application.conf)
```hocon
# Base de données
database {
  postgresql {
    host = "localhost"
    host = ${?PG_HOST}
    port = 5432
    port = ${?PG_PORT}
    database = "etl_db"
    database = ${?PG_DATABASE}
    username = "postgres"
    username = ${?PG_USERNAME}
    password = ""
    password = ${?PG_PASSWORD}
  }
}

# Spark Configuration
spark {
  master = "local[*]"
  master = ${?SPARK_MASTER}
  appName = "ETL-Scala"
  sql.adaptive.enabled = true
  sql.adaptive.coalescePartitions.enabled = true
}
```

### Variables d'Environnement
```bash
# Base de données PostgreSQL
export PG_HOST=localhost
export PG_PORT=5432
export PG_DATABASE=etl_db
export PG_USERNAME=postgres
export PG_PASSWORD=password

# MongoDB
export MONGO_URI=mongodb://localhost:27017/
export MONGO_DATABASE=etl_db

# AWS S3
export AWS_REGION=eu-west-1
export AWS_ACCESS_KEY_ID=your_access_key
export AWS_SECRET_ACCESS_KEY=your_secret_key
export AWS_S3_BUCKET=your-bucket

# Email (notifications)
export SMTP_SERVER=smtp.gmail.com
export SMTP_PORT=587
export SMTP_USERNAME=your_email@gmail.com
export SMTP_PASSWORD=your_app_password
export SMTP_USE_TLS=true

# Logging
export LOG_LEVEL=INFO
```

## 🎯 Cas d'Usage Couverts (80%)

1. **Migration de données** entre systèmes avec Spark
2. **Nettoyage et standardisation** de gros datasets
3. **Agrégation et reporting** en temps réel
4. **Synchronisation** de données distribuées
5. **Validation et contrôle qualité** automatique à l'échelle
6. **Transformation de formats** avec optimisations Spark
7. **Intégration d'APIs** tierces avec parallélisation
8. **Sauvegarde et archivage** distribué
9. **Monitoring et alerting** des processus Big Data
10. **Traitement par lots** (batch processing) haute performance

## 🔧 Personnalisation

### Ajouter un Nouveau Type d'Extracteur
```scala
class MonExtracteur(implicit spark: SparkSession) extends BaseExtractor {
  def extract(source: String, options: Map[String, String] = Map.empty): Try[DataFrame] = {
    Try {
      // Votre logique d'extraction
      spark.read.format("votre_format").load(source)
    }
  }
}

// Enregistrer dans la factory
object ExtractorFactory {
  def createExtractor(sourceType: String)(implicit spark: SparkSession): BaseExtractor = {
    sourceType.toLowerCase match {
      case "mon_type" => new MonExtracteur()
      case _ => // autres types
    }
  }
}
```

### Créer une Transformation Personnalisée
```scala
class MonTransformateur extends BaseTransformer {
  def maTransformation(df: DataFrame, options: Map[String, Any] = Map.empty): Try[DataFrame] = {
    Try {
      // Votre logique de transformation avec Spark SQL
      df.select(...)
        .filter(...)
        .groupBy(...)
        .agg(...)
    }
  }
}

// Utiliser dans un pipeline
pipeline.addStep(new MonTransformateur(), "maTransformation", Map("param1" -> "valeur"))
```

## 📊 Monitoring et Logging

- **Logs structurés** avec Logback et Scala Logging
- **Métriques Spark** intégrées (stages, tasks, shuffle)
- **Métriques JVM** (CPU, mémoire, GC)
- **Dashboard de statut** des jobs
- **Historique d'exécution** persistant
- **Notifications email** configurables

## 🚨 Gestion d'Erreurs

- **Try/Success/Failure** pattern pour la gestion fonctionnelle des erreurs
- **Retry automatique** avec backoff exponentiel
- **Gestion des dépendances** entre jobs
- **Rollback** en cas d'échec partiel
- **Notifications d'alerte** configurables
- **Logs détaillés** avec stack traces

## 🔒 Sécurité

- **Configuration externalisée** avec Typesafe Config
- **Variables d'environnement** pour les credentials
- **Validation d'entrée** stricte avec types Scala
- **Isolation des transformations** custom
- **Audit trail** complet avec immutabilité

## 📈 Performance

- **Apache Spark** pour le traitement distribué
- **Partitioning intelligent** automatique
- **Cache et persistance** des DataFrames intermédiaires
- **Optimisations Catalyst** (projection pushdown, predicate pushdown)
- **Adaptive Query Execution** activé par défaut
- **Coalescing** automatique pour éviter la fragmentation

## 🆘 Support et Maintenance

- **Tests unitaires** avec ScalaTest
- **Documentation** Scaladoc intégrée
- **Exemples** pratiques complets
- **Logs détaillés** pour le debugging
- **Communauté Scala** active

## 🚀 Démarrage Rapide

```bash
# 1. Cloner ou créer le projet
cd Scala

# 2. Compiler
sbt compile

# 3. Exécuter les exemples
sbt "runMain etl.examples.ETLExamples"

# 4. Tests
sbt test

# 5. Créer un JAR exécutable
sbt assembly
```

## 📚 Documentation Avancée

- **Spark SQL** : Utilisation native pour les transformations
- **Scala Collections** : Immutabilité et performance
- **Type Safety** : Détection d'erreurs à la compilation
- **Functional Programming** : Composition et réutilisabilité
- **Concurrent Processing** : Futures et parallélisation

---

## 📧 Copyright & Contact

**© 2024 Block-it**  
Email: info@block-it.be  
Website: [https://block-it.be](https://block-it.be)

---

*Cette suite ETL Scala est conçue pour être robuste, scalable et performante, tirant parti de l'écosystème Apache Spark pour gérer des volumes de données importants tout en maintenant un code élégant et type-safe.*
