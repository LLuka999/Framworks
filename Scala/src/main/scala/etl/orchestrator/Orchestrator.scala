package etl.orchestrator

import org.apache.spark.sql.{DataFrame, SparkSession}
import com.typesafe.scalalogging.Logger
import etl.config.ETLConfig
import etl.extractors.ExtractorFactory
import etl.transformers.{DataCleaner, DataValidator, DataTransformer, TransformerPipeline}
import etl.loaders.LoaderFactory
import scala.util.{Try, Success, Failure}
import java.time.{LocalDateTime, Duration}
import scala.concurrent.{Future, ExecutionContext}
import cron4s.Cron
import cron4s.expr.CronExpr
import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}
import scala.collection.mutable
import io.circe.generic.auto._
import io.circe.syntax._
import io.circe.parser._

/**
 * Orchestrateur ETL principal pour coordonner les processus d'extraction, transformation et chargement
 */

// Configuration d'un job ETL
case class ETLJobConfig(
  jobId: String,
  name: String,
  description: String = "",
  extractionConfig: Map[String, Any] = Map.empty,
  transformationConfig: Map[String, Any] = Map.empty,
  loadingConfig: Map[String, Any] = Map.empty,
  dependencies: Seq[String] = Seq.empty,
  scheduleConfig: Map[String, String] = Map.empty,
  enabled: Boolean = true,
  retryConfig: Map[String, Int] = Map("maxRetries" -> 3, "delay" -> 60)
)

// Job ETL avec méthodes de configuration
class ETLJob(
  val jobId: String,
  val name: String,
  val description: String = ""
) {
  private var _extractionConfig: Map[String, Any] = Map.empty
  private var _transformationConfig: Map[String, Any] = Map.empty
  private var _loadingConfig: Map[String, Any] = Map.empty
  private var _dependencies: Seq[String] = Seq.empty
  private var _scheduleConfig: Map[String, String] = Map.empty
  private var _enabled: Boolean = true
  private var _retryConfig: Map[String, Int] = Map("maxRetries" -> 3, "delay" -> 60)
  
  def setExtraction(sourceType: String, config: Map[String, Any]): ETLJob = {
    _extractionConfig = Map("sourceType" -> sourceType) ++ config
    this
  }
  
  def setTransformation(transformations: Seq[Map[String, Any]]): ETLJob = {
    _transformationConfig = Map("transformations" -> transformations)
    this
  }
  
  def setLoading(destinationType: String, config: Map[String, Any]): ETLJob = {
    _loadingConfig = Map("destinationType" -> destinationType) ++ config
    this
  }
  
  def addDependency(jobId: String): ETLJob = {
    _dependencies = _dependencies :+ jobId
    this
  }
  
  def setSchedule(scheduleType: String, config: Map[String, String]): ETLJob = {
    _scheduleConfig = Map("type" -> scheduleType) ++ config
    this
  }
  
  def setRetry(maxRetries: Int, delay: Int): ETLJob = {
    _retryConfig = Map("maxRetries" -> maxRetries, "delay" -> delay)
    this
  }
  
  def setEnabled(enabled: Boolean): ETLJob = {
    _enabled = enabled
    this
  }
  
  // Getters
  def extractionConfig: Map[String, Any] = _extractionConfig
  def transformationConfig: Map[String, Any] = _transformationConfig
  def loadingConfig: Map[String, Any] = _loadingConfig
  def dependencies: Seq[String] = _dependencies
  def scheduleConfig: Map[String, String] = _scheduleConfig
  def enabled: Boolean = _enabled
  def retryConfig: Map[String, Int] = _retryConfig
  
  def toConfig: ETLJobConfig = ETLJobConfig(
    jobId, name, description, _extractionConfig, _transformationConfig,
    _loadingConfig, _dependencies, _scheduleConfig, _enabled, _retryConfig
  )
}

// Exécution d'un job ETL
case class ETLExecution(
  jobId: String,
  executionId: String,
  var startTime: Option[LocalDateTime] = None,
  var endTime: Option[LocalDateTime] = None,
  var status: String = "pending", // pending, running, success, failed
  var errorMessage: Option[String] = None,
  var metrics: Map[String, Any] = Map.empty,
  var logs: List[String] = List.empty
) {
  
  def start(): Unit = {
    startTime = Some(LocalDateTime.now())
    status = "running"
  }
  
  def complete(success: Boolean, errorMsg: Option[String] = None, metricsUpdate: Map[String, Any] = Map.empty): Unit = {
    endTime = Some(LocalDateTime.now())
    status = if (success) "success" else "failed"
    errorMessage = errorMsg
    metrics = metrics ++ metricsUpdate
  }
  
  def getDuration: Option[Duration] = {
    for {
      start <- startTime
      end <- endTime
    } yield Duration.between(start, end)
  }
}

// Orchestrateur principal
class ETLOrchestrator(implicit spark: SparkSession) {
  
  private val logger = Logger("ETLOrchestrator")
  private val jobs = mutable.Map[String, ETLJob]()
  private val executions = mutable.ListBuffer[ETLExecution]()
  private val runningJobs = mutable.Map[String, ETLExecution]()
  private val scheduler: ScheduledExecutorService = Executors.newScheduledThreadPool(4)
  private var schedulerRunning = false
  
  implicit val ec: ExecutionContext = ExecutionContext.global
  
  // Initialisation
  ETLConfig.createDirectories()
  
  def addJob(job: ETLJob): ETLOrchestrator = {
    jobs(job.jobId) = job
    logger.info(s"Job ajouté: ${job.jobId} - ${job.name}")
    this
  }
  
  def removeJob(jobId: String): Boolean = {
    jobs.remove(jobId) match {
      case Some(_) =>
        logger.info(s"Job supprimé: $jobId")
        true
      case None =>
        false
    }
  }
  
  def getJob(jobId: String): Option[ETLJob] = jobs.get(jobId)
  
  def executeJob(jobId: String, options: Map[String, Any] = Map.empty): Try[ETLExecution] = {
    jobs.get(jobId) match {
      case Some(job) =>
        val executionId = s"${jobId}_${LocalDateTime.now().toString.replace(":", "-")}"
        val execution = ETLExecution(jobId, executionId)
        
        executions += execution
        runningJobs(jobId) = execution
        
        try {
          execution.start()
          logger.info(s"Démarrage du job: ${job.name} (ID: $executionId)")
          
          // Vérifier les dépendances
          if (!checkDependencies(job)) {
            throw new RuntimeException("Dépendances non satisfaites")
          }
          
          // Phase d'extraction
          logger.info("Phase d'extraction...")
          val extractResult = executeExtraction(job, options)
          
          extractResult match {
            case Success(df) =>
              if (df.isEmpty) {
                throw new RuntimeException("Aucune donnée extraite")
              }
              
              val extractedRows = df.count()
              execution.metrics = execution.metrics + ("extractedRows" -> extractedRows)
              logger.info(s"Extraction terminée: $extractedRows lignes")
              
              // Phase de transformation
              logger.info("Phase de transformation...")
              val transformResult = executeTransformation(job, df, options)
              
              transformResult match {
                case Success(transformedDf) =>
                  val transformedRows = transformedDf.count()
                  execution.metrics = execution.metrics + ("transformedRows" -> transformedRows)
                  logger.info(s"Transformation terminée: $transformedRows lignes")
                  
                  // Phase de chargement
                  logger.info("Phase de chargement...")
                  val loadResult = executeLoading(job, transformedDf, options)
                  
                  loadResult match {
                    case Success(true) =>
                      execution.metrics = execution.metrics + ("loadedRows" -> transformedRows)
                      logger.info(s"Chargement terminé: $transformedRows lignes")
                      
                      // Succès
                      execution.complete(true, None, execution.metrics)
                      logger.info(s"Job terminé avec succès: ${job.name} en ${execution.getDuration.map(_.toString).getOrElse("N/A")}")
                      
                    case Success(false) =>
                      throw new RuntimeException("Échec du chargement")
                      
                    case Failure(ex) =>
                      throw ex
                  }
                  
                case Failure(ex) =>
                  throw ex
              }
              
            case Failure(ex) =>
              throw ex
          }
          
          Success(execution)
          
        } catch {
          case ex: Exception =>
            val errorMsg = ex.getMessage
            execution.complete(false, Some(errorMsg))
            logger.error(s"Échec du job ${job.name}: $errorMsg")
            
            // Tentatives de reprise
            if (options.getOrElse("autoRetry", true).asInstanceOf[Boolean]) {
              handleRetry(job, execution, options)
            }
            
            Failure(ex)
        } finally {
          runningJobs.remove(jobId)
        }
        
      case None =>
        Failure(new IllegalArgumentException(s"Job non trouvé: $jobId"))
    }
  }
  
  private def executeExtraction(job: ETLJob, options: Map[String, Any]): Try[DataFrame] = {
    val config = job.extractionConfig
    val sourceType = config.get("sourceType").map(_.toString)
    
    sourceType match {
      case Some(sType) =>
        val extractor = ExtractorFactory.createExtractor(sType)
        val extractOptions = config.filter(_._1 != "sourceType").map { case (k, v) => k -> v.toString }
        
        sType match {
          case "file" =>
            val fileType = config.getOrElse("fileType", "csv").toString
            val filePath = config.getOrElse("filePath", "").toString
            extractor.extract(filePath, extractOptions + ("fileType" -> fileType))
            
          case "database" =>
            config.get("query") match {
              case Some(query) =>
                extractor.extract(query.toString, extractOptions)
              case None =>
                val tableName = config.getOrElse("tableName", "").toString
                extractor.extract(tableName, extractOptions)
            }
            
          case "mongodb" =>
            val collectionName = config.getOrElse("collectionName", "").toString
            extractor.extract(collectionName, extractOptions)
            
          case "api" =>
            val url = config.getOrElse("url", "").toString
            extractor.extract(url, extractOptions)
            
          case "s3" =>
            val key = config.getOrElse("key", "").toString
            extractor.extract(key, extractOptions)
            
          case _ =>
            Failure(new IllegalArgumentException(s"Type de source non supporté: $sType"))
        }
        
      case None =>
        Failure(new IllegalArgumentException("Type de source non spécifié"))
    }
  }
  
  private def executeTransformation(job: ETLJob, df: DataFrame, options: Map[String, Any]): Try[DataFrame] = {
    val config = job.transformationConfig
    val transformations = config.get("transformations").map(_.asInstanceOf[Seq[Map[String, Any]]]).getOrElse(Seq.empty)
    
    if (transformations.isEmpty) {
      logger.info("Aucune transformation configurée")
      Success(df)
    } else {
      val pipeline = new TransformerPipeline()
      
      transformations.foreach { transformConfig =>
        val transformerType = transformConfig.getOrElse("type", "").toString
        val method = transformConfig.getOrElse("method", "").toString
        val params = transformConfig.getOrElse("params", Map.empty).asInstanceOf[Map[String, Any]]
        
        val transformer = transformerType match {
          case "cleaner" => new DataCleaner()
          case "validator" => new DataValidator()
          case "transformer" => new DataTransformer()
          case _ => throw new IllegalArgumentException(s"Type de transformateur non supporté: $transformerType")
        }
        
        pipeline.addStep(transformer, method, params)
      }
      
      pipeline.execute(df)
    }
  }
  
  private def executeLoading(job: ETLJob, df: DataFrame, options: Map[String, Any]): Try[Boolean] = {
    val config = job.loadingConfig
    val destinationType = config.get("destinationType").map(_.toString)
    
    destinationType match {
      case Some(dType) =>
        val loader = LoaderFactory.createLoader(dType)
        val loadOptions = config.filter(_._1 != "destinationType").map { case (k, v) => k -> v.toString }
        
        dType match {
          case "file" =>
            val filePath = config.getOrElse("filePath", "").toString
            loader.load(df, filePath, loadOptions)
            
          case "database" =>
            val tableName = config.getOrElse("tableName", "").toString
            loader.load(df, tableName, loadOptions)
            
          case "mongodb" =>
            val collectionName = config.getOrElse("collectionName", "").toString
            loader.load(df, collectionName, loadOptions)
            
          case "api" =>
            val endpoint = config.getOrElse("endpoint", "").toString
            loader.load(df, endpoint, loadOptions)
            
          case "s3" =>
            val key = config.getOrElse("key", "").toString
            loader.load(df, key, loadOptions)
            
          case _ =>
            Failure(new IllegalArgumentException(s"Type de destination non supporté: $dType"))
        }
        
      case None =>
        Failure(new IllegalArgumentException("Type de destination non spécifié"))
    }
  }
  
  private def checkDependencies(job: ETLJob): Boolean = {
    job.dependencies.forall { depJobId =>
      val recentExecutions = executions.filter(exec => 
        exec.jobId == depJobId && exec.status == "success"
      )
      
      if (recentExecutions.isEmpty) {
        logger.error(s"Dépendance non satisfaite: $depJobId")
        false
      } else {
        // Vérifier si l'exécution est récente (dans les 24h par défaut)
        val latestExecution = recentExecutions.maxBy(_.endTime.getOrElse(LocalDateTime.MIN))
        val maxAge = Duration.ofHours(24) // Configurable
        
        latestExecution.endTime match {
          case Some(endTime) =>
            val age = Duration.between(endTime, LocalDateTime.now())
            if (age.compareTo(maxAge) > 0) {
              logger.error(s"Dépendance trop ancienne: $depJobId")
              false
            } else {
              true
            }
          case None =>
            false
        }
      }
    }
  }
  
  private def handleRetry(job: ETLJob, failedExecution: ETLExecution, options: Map[String, Any]): Unit = {
    val retryConfig = job.retryConfig
    val maxRetries = retryConfig.getOrElse("maxRetries", 3)
    val delay = retryConfig.getOrElse("delay", 60)
    
    // Compter les tentatives précédentes
    val retryCount = executions.count(exec => 
      exec.jobId == job.jobId && 
      exec.startTime.exists(_.isAfter(failedExecution.startTime.getOrElse(LocalDateTime.MIN).minusHours(1)))
    ) - 1
    
    if (retryCount < maxRetries) {
      logger.info(s"Tentative de reprise ${retryCount + 1}/$maxRetries dans ${delay}s")
      
      scheduler.schedule(new Runnable {
        def run(): Unit = {
          executeJob(job.jobId, options + ("autoRetry" -> false))
        }
      }, delay, TimeUnit.SECONDS)
    } else {
      logger.error(s"Nombre maximum de tentatives atteint pour ${job.jobId}")
    }
  }
  
  def executeJobsInOrder(jobIds: Seq[String], options: Map[String, Any] = Map.empty): Seq[ETLExecution] = {
    val continueOnError = options.getOrElse("continueOnError", false).asInstanceOf[Boolean]
    val results = mutable.ListBuffer[ETLExecution]()
    
    jobIds.foreach { jobId =>
      executeJob(jobId, options) match {
        case Success(execution) =>
          results += execution
          if (execution.status == "failed" && !continueOnError) {
            logger.error(s"Arrêt de l'exécution à cause de l'échec de $jobId")
            return results.toSeq
          }
          
        case Failure(ex) =>
          logger.error(s"Erreur lors de l'exécution de $jobId: ${ex.getMessage}")
          if (!continueOnError) {
            return results.toSeq
          }
      }
    }
    
    results.toSeq
  }
  
  def setupScheduler(): Unit = {
    jobs.values.foreach { job =>
      if (job.enabled && job.scheduleConfig.nonEmpty) {
        val scheduleType = job.scheduleConfig.getOrElse("type", "")
        
        scheduleType match {
          case "daily" =>
            val time = job.scheduleConfig.getOrElse("time", "00:00")
            val cronExpr = s"0 ${time.split(":")(1)} ${time.split(":")(0)} * * ?"
            scheduleJob(job.jobId, cronExpr)
            
          case "hourly" =>
            val cronExpr = "0 0 * * * ?"
            scheduleJob(job.jobId, cronExpr)
            
          case "weekly" =>
            val day = job.scheduleConfig.getOrElse("day", "monday")
            val time = job.scheduleConfig.getOrElse("time", "00:00")
            val dayNum = dayToNumber(day)
            val cronExpr = s"0 ${time.split(":")(1)} ${time.split(":")(0)} * * $dayNum"
            scheduleJob(job.jobId, cronExpr)
            
          case "interval" =>
            val interval = job.scheduleConfig.getOrElse("interval", "60").toInt
            scheduler.scheduleAtFixedRate(new Runnable {
              def run(): Unit = scheduledJob(job.jobId)
            }, 0, interval, TimeUnit.MINUTES)
            
          case "cron" =>
            val cronExpr = job.scheduleConfig.getOrElse("expression", "0 0 * * * ?")
            scheduleJob(job.jobId, cronExpr)
        }
      }
    }
    
    logger.info(s"Planificateur configuré pour ${jobs.size} jobs")
  }
  
  private def scheduleJob(jobId: String, cronExpression: String): Unit = {
    // Implémentation simplifiée - dans un vrai projet, utilisez Quartz ou Akka
    logger.info(s"Job $jobId planifié avec l'expression cron: $cronExpression")
  }
  
  private def scheduledJob(jobId: String): Unit = {
    try {
      logger.info(s"Exécution planifiée du job: $jobId")
      executeJob(jobId)
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur lors de l'exécution planifiée de $jobId: ${ex.getMessage}")
    }
  }
  
  private def dayToNumber(day: String): Int = {
    day.toLowerCase match {
      case "sunday" => 1
      case "monday" => 2
      case "tuesday" => 3
      case "wednesday" => 4
      case "thursday" => 5
      case "friday" => 6
      case "saturday" => 7
      case _ => 2 // Default to Monday
    }
  }
  
  def startScheduler(): Unit = {
    schedulerRunning = true
    logger.info("Planificateur démarré")
  }
  
  def stopScheduler(): Unit = {
    schedulerRunning = false
    scheduler.shutdown()
    logger.info("Planificateur arrêté")
  }
  
  def getJobStatus(jobId: Option[String] = None): Map[String, Any] = {
    jobId match {
      case Some(id) =>
        jobs.get(id) match {
          case Some(job) =>
            val recentExecutions = executions.filter(_.jobId == id).sortBy(_.startTime)(Ordering[Option[LocalDateTime]].reverse)
            
            Map(
              "job" -> Map(
                "id" -> job.jobId,
                "name" -> job.name,
                "enabled" -> job.enabled
              ),
              "lastExecution" -> recentExecutions.headOption.map(exec => Map(
                "status" -> exec.status,
                "startTime" -> exec.startTime.map(_.toString),
                "endTime" -> exec.endTime.map(_.toString),
                "duration" -> exec.getDuration.map(_.toString),
                "metrics" -> exec.metrics
              )),
              "running" -> runningJobs.contains(id)
            )
          case None =>
            Map.empty
        }
        
      case None =>
        jobs.keys.map(jobId => jobId -> getJobStatus(Some(jobId))).toMap
    }
  }
  
  def saveJobsConfig(filePath: String): Try[Unit] = {
    Try {
      val config = jobs.values.map(_.toConfig).toSeq
      val jsonString = config.asJson.spaces2
      
      val file = new java.io.PrintWriter(filePath)
      file.write(jsonString)
      file.close()
      
      logger.info(s"Configuration sauvegardée: $filePath")
    }
  }
  
  def loadJobsConfig(filePath: String): Try[Unit] = {
    Try {
      val source = scala.io.Source.fromFile(filePath)
      val jsonString = source.mkString
      source.close()
      
      decode[Seq[ETLJobConfig]](jsonString) match {
        case Right(configs) =>
          configs.foreach { config =>
            val job = new ETLJob(config.jobId, config.name, config.description)
            job.setExtraction(
              config.extractionConfig.getOrElse("sourceType", "").toString,
              config.extractionConfig
            )
            job.setTransformation(
              config.transformationConfig.getOrElse("transformations", Seq.empty).asInstanceOf[Seq[Map[String, Any]]]
            )
            job.setLoading(
              config.loadingConfig.getOrElse("destinationType", "").toString,
              config.loadingConfig
            )
            config.dependencies.foreach(job.addDependency)
            if (config.scheduleConfig.nonEmpty) {
              job.setSchedule(
                config.scheduleConfig.getOrElse("type", ""),
                config.scheduleConfig
              )
            }
            job.setRetry(
              config.retryConfig.getOrElse("maxRetries", 3),
              config.retryConfig.getOrElse("delay", 60)
            )
            job.setEnabled(config.enabled)
            
            jobs(job.jobId) = job
          }
          
          logger.info(s"Configuration chargée: ${jobs.size} jobs")
          
        case Left(error) =>
          throw new RuntimeException(s"Erreur lors du parsing JSON: $error")
      }
    }
  }
}

// Instance globale
object ETLOrchestrator {
  def apply()(implicit spark: SparkSession): ETLOrchestrator = new ETLOrchestrator()
}
