package etl.examples

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import com.typesafe.scalalogging.Logger
import etl.config.ETLConfig
import etl.extractors.ExtractorFactory
import etl.transformers.{DataCleaner, DataValidator, DataTransformer, TransformerPipeline}
import etl.loaders.LoaderFactory
import etl.orchestrator.{ETLJob, ETLOrchestrator}
import etl.utilities._
import scala.util.{Try, Success, Failure}

/**
 * Exemples d'utilisation des scripts ETL Scala
 */
object ETLExamples extends App {
  
  // Initialiser Spark
  implicit val spark: SparkSession = SparkSession.builder()
    .appName("ETL Scala Examples")
    .master("local[*]")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .getOrCreate()
    
  private val logger = Logger("ETLExamples")
  
  // Supprimer les logs verbeux de Spark
  spark.sparkContext.setLogLevel("WARN")
  
  def exempleExtractionCsv(): Try[DataFrame] = {
    logger.info("=== EXEMPLE: Extraction CSV ===")
    
    try {
      // Créer des données d'exemple
      import spark.implicits._
      val sampleData = Seq(
        (1, "Alice", 25, "alice@example.com", 50000),
        (2, "Bob", 30, "bob@example.com", 60000),
        (3, "Charlie", 35, "charlie@example.com", 70000),
        (4, "Diana", 28, "diana@example.com", 55000),
        (5, "Eve", 32, "eve@example.com", 65000)
      ).toDF("id", "nom", "age", "email", "salaire")
      
      // Créer les répertoires et sauvegarder
      ETLConfig.createDirectories()
      val sampleFile = ETLConfig.inputDir.resolve("employees.csv")
      
      sampleData.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(sampleFile.toString)
      
      // Extraction
      val extractor = ExtractorFactory.createExtractor("file")
      val extractResult = extractor.extract(sampleFile.toString, Map("fileType" -> "csv"))
      
      extractResult match {
        case Success(df) =>
          logger.info(s"Données extraites: ${df.count()} lignes")
          df.show()
          Success(df)
        case Failure(ex) =>
          logger.error(s"Erreur lors de l'extraction: ${ex.getMessage}")
          Failure(ex)
      }
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur dans l'exemple d'extraction: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def exempleTransformationComplete(): Try[DataFrame] = {
    logger.info("=== EXEMPLE: Transformation complète ===")
    
    try {
      // Données avec des problèmes de qualité
      import spark.implicits._
      val problematicData = Seq(
        (1, "Alice", 25, "alice@example.com", Some(50000)),
        (2, "BOB", 30, "invalid-email", Some(60000)),
        (3, "charlie ", -5, "charlie@example.com", None), // Âge invalide
        (4, " Diana", 28, "diana@example.com", Some(55000)),
        (5, "Eve", 150, "eve@example.com", Some(65000)), // Âge invalide
        (5, "Eve", 150, "eve@example.com", Some(65000)), // Doublon
        (6, null, 32, "test@example.com", Some(70000)) // Nom manquant
      ).toDF("id", "nom", "age", "email", "salaire")
      
      logger.info(s"Données originales: ${problematicData.count()} lignes")
      
      // Créer le pipeline de transformation
      val pipeline = new TransformerPipeline()
      
      // Étape 1: Nettoyage des doublons
      val cleaner = new DataCleaner()
      pipeline.addStep(cleaner, "removeDuplicates", Map("subset" -> Seq("id")))
      
      // Étape 2: Standardisation du texte
      pipeline.addStep(cleaner, "standardizeText", Map(
        "columns" -> Seq("nom"),
        "textOptions" -> Map(
          "lowercase" -> false, // Garder la casse pour les noms
          "trim" -> true,
          "normalizeSpaces" -> true
        )
      ))
      
      // Étape 3: Gestion des valeurs manquantes
      pipeline.addStep(cleaner, "handleMissingValues", Map(
        "strategy" -> "fill",
        "fillValue" -> Map("salaire" -> 0)
      ))
      
      // Étape 4: Suppression des valeurs aberrantes
      pipeline.addStep(cleaner, "removeOutliers", Map(
        "columns" -> Seq("age"),
        "method" -> "percentile",
        "outlierOptions" -> Map(
          "lowerPercentile" -> 1.0,
          "upperPercentile" -> 99.0
        )
      ))
      
      // Exécuter le pipeline
      val transformResult = pipeline.execute(problematicData)
      
      transformResult match {
        case Success(dfTransformed) =>
          logger.info(s"Données transformées: ${dfTransformed.count()} lignes")
          println("Données après transformation:")
          dfTransformed.show()
          Success(dfTransformed)
        case Failure(ex) =>
          logger.error(s"Erreur lors de la transformation: ${ex.getMessage}")
          Failure(ex)
      }
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur dans l'exemple de transformation: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def exempleValidationDonnees(): Try[DataFrame] = {
    logger.info("=== EXEMPLE: Validation des données ===")
    
    try {
      // Utiliser les données de l'exemple d'extraction
      val extractResult = exempleExtractionCsv()
      
      extractResult.flatMap { df =>
        // Définir des règles de validation
        val validationRules = Map(
          "age" -> Map(
            "range" -> Seq(18, 65)
          ),
          "salaire" -> Map(
            "range" -> Seq(20000, 200000)
          )
        )
        
        val patternRules = Map(
          "email" -> "^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$"
        )
        
        // Effectuer la validation
        val validator = new DataValidator()
        
        // Validation des types
        val typeMapping = Map(
          "id" -> "integer",
          "nom" -> "string",
          "age" -> "integer",
          "email" -> "string",
          "salaire" -> "integer"
        )
        
        val typeResult = validator.validateDataTypes(df, typeMapping)
        
        typeResult match {
          case Success((dfTyped, typeErrors)) =>
            logger.info(s"Erreurs de type: $typeErrors")
            
            // Validation des plages
            val rangeResult = validator.validateRanges(dfTyped, validationRules)
            
            rangeResult match {
              case Success((dfRanges, rangeErrors)) =>
                logger.info(s"Erreurs de plage: $rangeErrors")
                
                // Validation des patterns
                val patternResult = validator.validatePatterns(dfRanges, patternRules)
                
                patternResult match {
                  case Success((dfPatterns, patternErrors)) =>
                    logger.info(s"Erreurs de pattern: $patternErrors")
                    Success(dfPatterns)
                  case Failure(ex) =>
                    logger.error(s"Erreur lors de la validation des patterns: ${ex.getMessage}")
                    Failure(ex)
                }
              case Failure(ex) =>
                logger.error(s"Erreur lors de la validation des plages: ${ex.getMessage}")
                Failure(ex)
            }
          case Failure(ex) =>
            logger.error(s"Erreur lors de la validation des types: ${ex.getMessage}")
            Failure(ex)
        }
      }
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur dans l'exemple de validation: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def exempleChargementMultiple(): Try[Boolean] = {
    logger.info("=== EXEMPLE: Chargement multiple ===")
    
    try {
      // Données à charger
      val transformResult = exempleTransformationComplete()
      
      transformResult.flatMap { df =>
        // Chargement vers fichier CSV
        val fileLoader = LoaderFactory.createLoader("file")
        val outputCsv = ETLConfig.outputDir.resolve("processed_employees.csv")
        val csvResult = fileLoader.load(df, outputCsv.toString, Map("fileType" -> "csv"))
        
        csvResult.flatMap { csvSuccess =>
          logger.info(s"Chargement CSV: ${if (csvSuccess) "Réussi" else "Échoué"}")
          
          // Chargement vers JSON
          val outputJson = ETLConfig.outputDir.resolve("processed_employees.json")
          val jsonResult = fileLoader.load(df, outputJson.toString, Map("fileType" -> "json"))
          
          jsonResult.flatMap { jsonSuccess =>
            logger.info(s"Chargement JSON: ${if (jsonSuccess) "Réussi" else "Échoué"}")
            
            // Chargement vers Parquet
            val outputParquet = ETLConfig.outputDir.resolve("processed_employees.parquet")
            val parquetResult = fileLoader.load(df, outputParquet.toString, Map("fileType" -> "parquet"))
            
            parquetResult.map { parquetSuccess =>
              logger.info(s"Chargement Parquet: ${if (parquetSuccess) "Réussi" else "Échoué"}")
              csvSuccess && jsonSuccess && parquetSuccess
            }
          }
        }
      }
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur dans l'exemple de chargement: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def exempleJobETLComplet(): Try[etl.orchestrator.ETLExecution] = {
    logger.info("=== EXEMPLE: Job ETL complet ===")
    
    try {
      // Créer l'orchestrateur
      val orchestrator = ETLOrchestrator()
      
      // Définir un job ETL
      val job = new ETLJob(
        jobId = "example_employees_etl",
        name = "Traitement des données employés",
        description = "Extraction, transformation et chargement des données employés"
      )
      
      // Configuration de l'extraction
      val inputFile = ETLConfig.inputDir.resolve("employees.csv")
      job.setExtraction("file", Map(
        "fileType" -> "csv",
        "filePath" -> inputFile.toString
      ))
      
      // Configuration des transformations
      val transformations = Seq(
        Map(
          "type" -> "cleaner",
          "method" -> "removeDuplicates",
          "params" -> Map("subset" -> Seq("id"))
        ),
        Map(
          "type" -> "cleaner",
          "method" -> "standardizeText",
          "params" -> Map(
            "columns" -> Seq("nom"),
            "textOptions" -> Map(
              "trim" -> true,
              "normalizeSpaces" -> true
            )
          )
        ),
        Map(
          "type" -> "cleaner",
          "method" -> "handleMissingValues",
          "params" -> Map(
            "strategy" -> "fill",
            "fillValue" -> 0
          )
        )
      )
      job.setTransformation(transformations)
      
      // Configuration du chargement
      val outputFile = ETLConfig.outputDir.resolve("final_employees.csv")
      job.setLoading("file", Map(
        "fileType" -> "csv",
        "filePath" -> outputFile.toString
      ))
      
      // Ajouter le job à l'orchestrateur
      orchestrator.addJob(job)
      
      // Exécuter le job
      val executionResult = orchestrator.executeJob("example_employees_etl")
      
      executionResult match {
        case Success(execution) =>
          logger.info(s"Statut d'exécution: ${execution.status}")
          logger.info(s"Durée: ${execution.getDuration.map(_.toString).getOrElse("N/A")}")
          logger.info(s"Métriques: ${execution.metrics}")
          Success(execution)
        case Failure(ex) =>
          logger.error(s"Erreur lors de l'exécution du job: ${ex.getMessage}")
          Failure(ex)
      }
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur dans l'exemple de job ETL: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def exempleQualiteDonnees(): Try[DataQualityChecker#QualityReport] = {
    logger.info("=== EXEMPLE: Vérification de qualité ===")
    
    try {
      // Créer des données avec différents problèmes de qualité
      import spark.implicits._
      val qualityTestData = Seq(
        (Some(1), Some("Alice"), Some(25), Some("alice@example.com"), Some(50000)),
        (Some(2), Some("BOB"), Some(30), Some("invalid-email"), Some(60000)),
        (Some(3), Some("charlie"), Some(-5), Some("charlie@example.com"), None), // Âge invalide
        (Some(4), None, Some(28), Some("diana@example.com"), Some(55000)), // Nom manquant
        (Some(5), Some("Eve"), Some(150), Some("eve@example.com"), Some(1000000)), // Âge et salaire invalides
        (Some(6), Some("Frank"), Some(32), Some("frank@example.com"), Some(65000)),
        (Some(7), Some("Grace"), Some(45), None, Some(70000)), // Email manquant
        (Some(8), Some("Henry"), None, Some("henry@example.com"), Some(75000)) // Âge manquant
      ).toDF("id", "nom", "age", "email", "salaire")
      
      // Règles de qualité
      val qualityRules = Map(
        "age" -> Map(
          "range" -> Seq(18, 65)
        ),
        "salaire" -> Map(
          "range" -> Seq(20000, 200000)
        ),
        "email" -> Map(
          "pattern" -> "^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$"
        )
      )
      
      // Vérifier la qualité
      val qualityChecker = DataQualityChecker()
      val qualityReport = qualityChecker.checkDataQuality(qualityTestData, qualityRules)
      
      logger.info(f"Score de qualité: ${qualityReport.qualityScore}%.2f/100")
      logger.info("Détails du rapport de qualité:")
      
      qualityReport.checks.foreach { case (checkType, results) =>
        logger.info(s"  $checkType: $results")
      }
      
      Success(qualityReport)
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur dans l'exemple de qualité: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def exempleProfilageDonnees(): Try[DataProfiler#DataProfile] = {
    logger.info("=== EXEMPLE: Profilage des données ===")
    
    try {
      // Créer un dataset plus riche pour le profilage
      import spark.implicits._
      val profilingData = (1 to 1000).map { i =>
        (
          i, // client_id
          s"Client_$i", // nom
          20 + (i % 50), // age
          30000 + (i * 100) + (i % 1000), // salaire
          Seq("Paris", "Lyon", "Marseille", "Toulouse", "Nice")(i % 5), // ville
          java.sql.Date.valueOf(s"2020-01-01").toLocalDate.plusDays(i % 365), // date_inscription
          i % 3 == 0 // actif
        )
      }.toDF("client_id", "nom", "age", "salaire", "ville", "date_inscription", "actif")
      
      // Générer le profil
      val profiler = DataProfiler()
      val profile = profiler.generateProfile(profilingData, Some(500))
      
      logger.info("Informations du dataset:")
      logger.info(s"  Lignes: ${profile.datasetInfo("rows")}")
      logger.info(s"  Colonnes: ${profile.datasetInfo("columns")}")
      logger.info(s"  Mémoire: ${profile.datasetInfo("memoryUsageMB")} MB")
      logger.info(s"  Valeurs manquantes: ${profile.datasetInfo("missingPercentage")}%")
      
      logger.info("\nProfil des colonnes:")
      profile.columns.foreach { case (colName, colProfile) =>
        logger.info(s"  $colName:")
        logger.info(s"    Type: ${colProfile("dtype")}")
        logger.info(s"    Valeurs uniques: ${colProfile("uniqueValues")}")
        logger.info(s"    Valeurs manquantes: ${colProfile("missingPercentage")}%")
      }
      
      // Sauvegarder le profil
      val profileFile = ETLConfig.outputDir.resolve("data_profile.json")
      try {
        import io.circe.syntax._
        import io.circe.generic.auto._
        val jsonString = profile.asJson.spaces2
        
        val file = new java.io.PrintWriter(profileFile.toString)
        file.write(jsonString)
        file.close()
        
        logger.info(s"Profil sauvegardé: $profileFile")
      } catch {
        case ex: Exception =>
          logger.warn(s"Impossible de sauvegarder le profil: ${ex.getMessage}")
      }
      
      Success(profile)
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur dans l'exemple de profilage: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def exempleMonitoringPerformance(): Try[Map[String, Any]] = {
    logger.info("=== EXEMPLE: Monitoring des performances ===")
    
    try {
      // Créer le moniteur
      val monitor = PerformanceMonitor()
      
      // Démarrer le monitoring
      monitor.startMonitoring("exemple_etl_process")
      
      // Simuler un processus ETL
      Thread.sleep(1000) // Extraction (simulation)
      val df = exempleExtractionCsv().get
      
      Thread.sleep(500) // Transformation (simulation)
      val dfTransformed = exempleTransformationComplete().get
      
      Thread.sleep(300) // Chargement (simulation)
      exempleChargementMultiple()
      
      // Arrêter le monitoring
      val metrics = monitor.stopMonitoring("exemple_etl_process")
      
      logger.info("Métriques de performance:")
      logger.info(s"  Durée totale: ${metrics("duration")} secondes")
      logger.info(s"  Mémoire début: ${metrics("startMemory")} MB")
      logger.info(s"  Mémoire fin: ${metrics("endMemory")} MB")
      logger.info(s"  Delta mémoire: ${metrics("memoryDelta")} MB")
      
      // Métriques système
      val systemMetrics = monitor.getSystemMetrics()
      logger.info("\nMétriques système:")
      logger.info(f"  CPU: ${systemMetrics.cpuPercent}%.1f%%")
      logger.info(f"  Mémoire: ${systemMetrics.memoryPercent}%.1f%%")
      logger.info(f"  Mémoire disponible: ${systemMetrics.availableMemoryGB}%.2f GB")
      
      Success(metrics)
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur dans l'exemple de monitoring: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def exempleETLPlanifie(): Try[ETLOrchestrator] = {
    logger.info("=== EXEMPLE: Job ETL planifié ===")
    
    try {
      // Créer l'orchestrateur
      val orchestrator = ETLOrchestrator()
      
      // Créer un job quotidien
      val dailyJob = new ETLJob(
        jobId = "daily_report",
        name = "Rapport quotidien",
        description = "Génération du rapport quotidien des ventes"
      )
      
      // Configuration basique du job
      dailyJob.setExtraction("file", Map(
        "fileType" -> "csv",
        "filePath" -> ETLConfig.inputDir.resolve("employees.csv").toString
      ))
      
      dailyJob.setLoading("file", Map(
        "fileType" -> "csv",
        "filePath" -> ETLConfig.outputDir.resolve("daily_report.csv").toString
      ))
      
      // Planifier pour s'exécuter tous les jours à 08:00
      dailyJob.setSchedule("daily", Map("time" -> "08:00"))
      
      // Ajouter à l'orchestrateur
      orchestrator.addJob(dailyJob)
      
      // Configurer le planificateur (sans le démarrer pour cet exemple)
      orchestrator.setupScheduler()
      
      logger.info("Job planifié configuré - s'exécuterait tous les jours à 08:00")
      logger.info("Pour démarrer le planificateur: orchestrator.startScheduler()")
      
      // Exécuter une fois manuellement pour démonstration
      val executionResult = orchestrator.executeJob("daily_report")
      
      executionResult match {
        case Success(execution) =>
          logger.info(s"Exécution manuelle: ${execution.status}")
        case Failure(ex) =>
          logger.warn(s"Échec de l'exécution manuelle: ${ex.getMessage}")
      }
      
      Success(orchestrator)
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur dans l'exemple ETL planifié: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def exempleIntegrationComplete(): Try[Boolean] = {
    logger.info("=== EXEMPLE: Intégration complète ===")
    
    try {
      // 1. Vérifier la configuration
      ETLConfig.createDirectories()
      logger.info("✓ Configuration initialisée")
      
      // 2. Créer des données d'exemple
      val dfSource = exempleExtractionCsv().get
      logger.info("✓ Données source créées")
      
      // 3. Vérifier la qualité des données
      val qualityReport = exempleQualiteDonnees().get
      logger.info(f"✓ Qualité vérifiée - Score: ${qualityReport.qualityScore}%.1f")
      
      // 4. Profiler les données
      val profile = exempleProfilageDonnees().get
      logger.info("✓ Profilage terminé")
      
      // 5. Exécuter le pipeline ETL complet
      val execution = exempleJobETLComplet().get
      logger.info(s"✓ Job ETL terminé - Statut: ${execution.status}")
      
      // 6. Monitoring des performances
      val metrics = exempleMonitoringPerformance().get
      logger.info(f"✓ Performance monitorée - Durée: ${metrics("duration")}s")
      
      // 7. Configurer la planification
      val orchestrator = exempleETLPlanifie().get
      logger.info("✓ Planification configurée")
      
      logger.info("\n🎉 INTÉGRATION COMPLÈTE RÉUSSIE! 🎉")
      logger.info("Tous les composants ETL fonctionnent correctement.")
      
      Success(true)
      
    } catch {
      case ex: Exception =>
        logger.error(s"❌ Erreur dans l'intégration: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  // Exécuter tous les exemples
  logger.info("Démarrage des exemples ETL Scala...")
  
  // Exécuter l'exemple d'intégration complète
  val success = exempleIntegrationComplete()
  
  success match {
    case Success(true) =>
      logger.info("\n✅ Tous les exemples ont été exécutés avec succès!")
      logger.info("Vous pouvez maintenant utiliser ces scripts pour vos propres projets ETL.")
    case Success(false) =>
      logger.warn("\n⚠️ Certains exemples ont eu des problèmes.")
    case Failure(ex) =>
      logger.error(s"\n❌ Certains exemples ont échoué: ${ex.getMessage}")
      logger.error("Vérifiez les logs pour plus de détails.")
  }
  
  // Arrêter Spark
  spark.stop()
}
