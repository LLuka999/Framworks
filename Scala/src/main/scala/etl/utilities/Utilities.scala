package etl.utilities

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import com.typesafe.scalalogging.Logger
import etl.config.ETLConfig
import scala.util.{Try, Success, Failure}
import java.time.LocalDateTime
import java.io.File
import java.security.MessageDigest
import javax.mail._
import javax.mail.internet._
import java.util.Properties
import scala.collection.mutable
import scala.util.matching.Regex

/**
 * Utilitaires pour les processus ETL - monitoring, validation, helpers
 */

// Vérificateur de qualité des données
class DataQualityChecker {
  
  private val logger = Logger("DataQualityChecker")
  
  case class QualityReport(
    timestamp: String,
    totalRows: Long,
    totalColumns: Int,
    checks: Map[String, Any],
    qualityScore: Double
  )
  
  def checkDataQuality(df: DataFrame, rules: Map[String, Map[String, Any]] = Map.empty): QualityReport = {
    try {
      logger.info("Démarrage de la vérification de qualité des données")
      
      val checks = Map(
        "completeness" -> checkCompleteness(df),
        "consistency" -> checkConsistency(df),
        "validity" -> checkValidity(df, rules),
        "uniqueness" -> checkUniqueness(df),
        "accuracy" -> checkAccuracy(df, rules)
      )
      
      val qualityScore = calculateQualityScore(checks)
      
      val report = QualityReport(
        timestamp = LocalDateTime.now().toString,
        totalRows = df.count(),
        totalColumns = df.columns.length,
        checks = checks,
        qualityScore = qualityScore
      )
      
      logger.info(f"Vérification qualité terminée - Score: $qualityScore%.2f")
      report
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur lors de la vérification qualité: ${ex.getMessage}")
        QualityReport(
          timestamp = LocalDateTime.now().toString,
          totalRows = 0,
          totalColumns = 0,
          checks = Map.empty,
          qualityScore = 0.0
        )
    }
  }
  
  private def checkCompleteness(df: DataFrame): Map[String, Any] = {
    val totalCells = df.count() * df.columns.length
    val missingByColumn = df.columns.map { col =>
      col -> df.filter(df(col).isNull || df(col) === "").count()
    }.toMap
    
    val totalMissing = missingByColumn.values.sum
    val missingPercentage = if (totalCells > 0) (totalMissing.toDouble / totalCells) * 100 else 0.0
    
    Map(
      "totalMissing" -> totalMissing,
      "missingPercentage" -> missingPercentage,
      "columnsWithMissing" -> missingByColumn.filter(_._2 > 0),
      "missingPercentageByColumn" -> missingByColumn.map { case (col, missing) =>
        col -> (if (df.count() > 0) (missing.toDouble / df.count()) * 100 else 0.0)
      }.filter(_._2 > 0)
    )
  }
  
  private def checkConsistency(df: DataFrame): Map[String, Any] = {
    val consistencyIssues = mutable.Map[String, Any]()
    
    df.schema.fields.foreach { field =>
      if (field.dataType == StringType) {
        val col = field.name
        
        // Détecter les variations de casse
        val distinctValues = df.select(col).distinct().collect().map(_.getString(0)).filter(_ != null)
        val caseVariations = detectCaseVariations(distinctValues)
        if (caseVariations.nonEmpty) {
          consistencyIssues(s"${col}_case_variations") = caseVariations.take(5)
        }
        
        // Détecter les problèmes d'espaces
        val spaceIssues = detectSpaceIssues(df, col)
        if (spaceIssues.nonEmpty) {
          consistencyIssues(s"${col}_space_issues") = spaceIssues
        }
      }
    }
    
    consistencyIssues.toMap
  }
  
  private def checkValidity(df: DataFrame, rules: Map[String, Map[String, Any]]): Map[String, Any] = {
    val validityIssues = mutable.Map[String, List[String]]()
    
    rules.foreach { case (column, ruleSet) =>
      if (df.columns.contains(column)) {
        val columnIssues = mutable.ListBuffer[String]()
        
        // Vérifier les plages de valeurs
        ruleSet.get("range") match {
          case Some(range: Seq[Any]) if range.length == 2 =>
            val minVal = range.head.toString.toDouble
            val maxVal = range(1).toString.toDouble
            val outOfRange = df.filter(df(column) < minVal || df(column) > maxVal).count()
            if (outOfRange > 0) {
              columnIssues += s"$outOfRange valeurs hors plage [$minVal, $maxVal]"
            }
          case _ =>
        }
        
        // Vérifier les valeurs autorisées
        ruleSet.get("allowedValues") match {
          case Some(allowedValues: Seq[Any]) =>
            val invalidValues = df.filter(!df(column).isin(allowedValues: _*)).count()
            if (invalidValues > 0) {
              columnIssues += s"$invalidValues valeurs non autorisées"
            }
          case _ =>
        }
        
        // Vérifier les patterns regex
        ruleSet.get("pattern") match {
          case Some(pattern: String) =>
            val patternViolations = df.filter(!df(column).rlike(pattern)).count()
            if (patternViolations > 0) {
              columnIssues += s"$patternViolations violations de pattern"
            }
          case _ =>
        }
        
        if (columnIssues.nonEmpty) {
          validityIssues(column) = columnIssues.toList
        }
      }
    }
    
    validityIssues.toMap
  }
  
  private def checkUniqueness(df: DataFrame): Map[String, Any] = {
    val duplicateRows = df.count() - df.distinct().count()
    val duplicatePercentage = if (df.count() > 0) (duplicateRows.toDouble / df.count()) * 100 else 0.0
    
    val columnUniqueness = df.columns.map { col =>
      val uniqueCount = df.select(col).distinct().count()
      val totalCount = df.select(col).filter(df(col).isNotNull).count()
      val uniquenessPercentage = if (totalCount > 0) (uniqueCount.toDouble / totalCount) * 100 else 0.0
      
      col -> Map(
        "uniqueValues" -> uniqueCount,
        "totalValues" -> totalCount,
        "uniquenessPercentage" -> uniquenessPercentage
      )
    }.toMap
    
    Map(
      "duplicateRows" -> duplicateRows,
      "duplicatePercentage" -> duplicatePercentage,
      "columnUniqueness" -> columnUniqueness
    )
  }
  
  private def checkAccuracy(df: DataFrame, rules: Map[String, Map[String, Any]]): Map[String, Any] = {
    val accuracyIssues = mutable.Map[String, Long]()
    
    // Détecter les valeurs aberrantes numériques
    df.schema.fields.foreach { field =>
      if (field.dataType.isInstanceOf[NumericType]) {
        val col = field.name
        val outliers = detectOutliers(df, col)
        if (outliers > 0) {
          accuracyIssues(s"${col}_outliers") = outliers
        }
      }
    }
    
    accuracyIssues.toMap
  }
  
  private def detectCaseVariations(values: Array[String]): List[String] = {
    val variations = mutable.ListBuffer[String]()
    
    values.foreach { value =>
      val similarValues = values.filter(v => v.toLowerCase == value.toLowerCase && v != value)
      if (similarValues.nonEmpty) {
        variations += s"'$value' similaire à ${similarValues.mkString(", ")}"
      }
    }
    
    variations.toList.distinct.take(5)
  }
  
  private def detectSpaceIssues(df: DataFrame, col: String): List[String] = {
    val issues = mutable.ListBuffer[String]()
    
    val leadingSpaces = df.filter(df(col).startsWith(" ")).count()
    val trailingSpaces = df.filter(df(col).endsWith(" ")).count()
    
    if (leadingSpaces > 0) {
      issues += s"$leadingSpaces valeurs avec espaces en début"
    }
    if (trailingSpaces > 0) {
      issues += s"$trailingSpaces valeurs avec espaces en fin"
    }
    
    issues.toList
  }
  
  private def detectOutliers(df: DataFrame, col: String, method: String = "iqr"): Long = {
    method.toLowerCase match {
      case "iqr" =>
        val quantiles = df.stat.approxQuantile(col, Array(0.25, 0.75), 0.01)
        if (quantiles.length == 2) {
          val q1 = quantiles(0)
          val q3 = quantiles(1)
          val iqr = q3 - q1
          val lowerBound = q1 - 1.5 * iqr
          val upperBound = q3 + 1.5 * iqr
          
          df.filter(df(col) < lowerBound || df(col) > upperBound).count()
        } else {
          0L
        }
      case _ => 0L
    }
  }
  
  private def calculateQualityScore(checks: Map[String, Any]): Double = {
    var score = 100.0
    
    // Pénalités pour les problèmes de qualité
    val completeness = checks.getOrElse("completeness", Map.empty).asInstanceOf[Map[String, Any]]
    val missingPercentage = completeness.getOrElse("missingPercentage", 0.0).asInstanceOf[Double]
    score -= missingPercentage * 0.5
    
    val uniqueness = checks.getOrElse("uniqueness", Map.empty).asInstanceOf[Map[String, Any]]
    val duplicatePercentage = uniqueness.getOrElse("duplicatePercentage", 0.0).asInstanceOf[Double]
    score -= duplicatePercentage * 0.3
    
    val validityIssues = checks.getOrElse("validity", Map.empty).asInstanceOf[Map[String, Any]].size
    val consistencyIssues = checks.getOrElse("consistency", Map.empty).asInstanceOf[Map[String, Any]].size
    val accuracyIssues = checks.getOrElse("accuracy", Map.empty).asInstanceOf[Map[String, Any]].size
    
    score -= (validityIssues + consistencyIssues + accuracyIssues) * 2
    
    Math.max(0, Math.min(100, score))
  }
}

// Moniteur de performances
class PerformanceMonitor {
  
  private val logger = Logger("PerformanceMonitor")
  private val metrics = mutable.Map[String, Map[String, Any]]()
  private var startTime: Option[Long] = None
  
  case class SystemMetrics(
    cpuPercent: Double,
    memoryPercent: Double,
    availableMemoryGB: Double,
    diskUsagePercent: Double
  )
  
  def startMonitoring(processName: String): Unit = {
    startTime = Some(System.currentTimeMillis())
    metrics(processName) = Map(
      "startTime" -> LocalDateTime.now().toString,
      "startMemory" -> getMemoryUsage(),
      "startCpu" -> getCpuUsage()
    )
    logger.info(s"Monitoring démarré pour: $processName")
  }
  
  def stopMonitoring(processName: String): Map[String, Any] = {
    metrics.get(processName) match {
      case Some(processMetrics) =>
        val endTime = System.currentTimeMillis()
        val duration = startTime.map(start => (endTime - start) / 1000.0).getOrElse(0.0)
        
        val finalMetrics = processMetrics ++ Map(
          "endTime" -> LocalDateTime.now().toString,
          "duration" -> duration,
          "endMemory" -> getMemoryUsage(),
          "endCpu" -> getCpuUsage(),
          "memoryDelta" -> (getMemoryUsage() - processMetrics.getOrElse("startMemory", 0.0).asInstanceOf[Double]),
          "peakMemory" -> getPeakMemoryUsage()
        )
        
        metrics(processName) = finalMetrics
        logger.info(f"Monitoring terminé pour $processName: ${duration}%.2fs")
        finalMetrics
        
      case None =>
        Map.empty
    }
  }
  
  private def getMemoryUsage(): Double = {
    val runtime = Runtime.getRuntime
    val usedMemory = runtime.totalMemory() - runtime.freeMemory()
    usedMemory / (1024.0 * 1024.0) // MB
  }
  
  private def getCpuUsage(): Double = {
    // Implémentation simplifiée - dans un vrai projet, utilisez des métriques système
    val bean = java.lang.management.ManagementFactory.getOperatingSystemMXBean
    bean match {
      case osBean: com.sun.management.OperatingSystemMXBean =>
        osBean.getProcessCpuLoad * 100.0
      case _ =>
        0.0
    }
  }
  
  private def getPeakMemoryUsage(): Double = {
    val bean = java.lang.management.ManagementFactory.getMemoryMXBean
    bean.getHeapMemoryUsage.getUsed / (1024.0 * 1024.0) // MB
  }
  
  def getSystemMetrics(): SystemMetrics = {
    val bean = java.lang.management.ManagementFactory.getOperatingSystemMXBean
    val memoryBean = java.lang.management.ManagementFactory.getMemoryMXBean
    
    val cpuPercent = bean match {
      case osBean: com.sun.management.OperatingSystemMXBean =>
        osBean.getSystemCpuLoad * 100.0
      case _ =>
        0.0
    }
    
    val memoryUsage = memoryBean.getHeapMemoryUsage
    val memoryPercent = (memoryUsage.getUsed.toDouble / memoryUsage.getMax.toDouble) * 100.0
    val availableMemoryGB = (memoryUsage.getMax - memoryUsage.getUsed) / (1024.0 * 1024.0 * 1024.0)
    
    SystemMetrics(
      cpuPercent = cpuPercent,
      memoryPercent = memoryPercent,
      availableMemoryGB = availableMemoryGB,
      diskUsagePercent = 0.0 // Simplifié
    )
  }
}

// Gestionnaire de notifications
class NotificationManager {
  
  private val logger = Logger("NotificationManager")
  
  def sendEmailNotification(
    subject: String,
    message: String,
    recipients: List[String],
    htmlFormat: Boolean = false,
    sender: Option[String] = None
  ): Boolean = {
    try {
      val emailConfig = ETLConfig.Email
      
      val props = new Properties()
      props.put("mail.smtp.host", emailConfig.smtpServer)
      props.put("mail.smtp.port", emailConfig.smtpPort.toString)
      props.put("mail.smtp.auth", "true")
      if (emailConfig.useTls) {
        props.put("mail.smtp.starttls.enable", "true")
      }
      
      val session = Session.getInstance(props, new Authenticator() {
        override def getPasswordAuthentication: PasswordAuthentication = {
          new PasswordAuthentication(emailConfig.username, emailConfig.password)
        }
      })
      
      val msg = new MimeMessage(session)
      msg.setFrom(new InternetAddress(sender.getOrElse(emailConfig.username)))
      
      val addresses = recipients.map(new InternetAddress(_)).toArray
      msg.setRecipients(Message.RecipientType.TO, addresses)
      
      msg.setSubject(subject)
      
      if (htmlFormat) {
        msg.setContent(message, "text/html; charset=utf-8")
      } else {
        msg.setText(message, "utf-8")
      }
      
      Transport.send(msg)
      
      logger.info(s"Notification envoyée à ${recipients.length} destinataires")
      true
      
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur lors de l'envoi de notification: ${ex.getMessage}")
        false
    }
  }
  
  def sendJobCompletionNotification(
    jobName: String,
    executionResult: Map[String, Any],
    recipients: List[String]
  ): Unit = {
    val status = executionResult.getOrElse("status", "unknown").toString
    val duration = executionResult.getOrElse("duration", "N/A").toString
    
    val (subject, message) = if (status == "success") {
      (
        s"✅ Job ETL réussi: $jobName",
        s"""
           |Le job ETL '$jobName' s'est terminé avec succès.
           |
           |Détails:
           |- Durée: $duration
           |- Lignes traitées: ${executionResult.getOrElse("metrics", Map.empty).asInstanceOf[Map[String, Any]].getOrElse("loadedRows", "N/A")}
           |- Fin: ${executionResult.getOrElse("endTime", "N/A")}
           |""".stripMargin
      )
    } else {
      (
        s"❌ Échec du job ETL: $jobName",
        s"""
           |Le job ETL '$jobName' a échoué.
           |
           |Détails:
           |- Erreur: ${executionResult.getOrElse("errorMessage", "Erreur inconnue")}
           |- Durée: $duration
           |- Fin: ${executionResult.getOrElse("endTime", "N/A")}
           |""".stripMargin
      )
    }
    
    sendEmailNotification(subject, message, recipients)
  }
}

// Utilitaires pour la gestion des fichiers
object FileHelper {
  
  private val logger = Logger("FileHelper")
  
  def calculateFileHash(filePath: String, algorithm: String = "MD5"): String = {
    val file = new File(filePath)
    val digest = MessageDigest.getInstance(algorithm)
    val fis = new java.io.FileInputStream(file)
    val buffer = new Array[Byte](4096)
    
    try {
      var bytesRead = fis.read(buffer)
      while (bytesRead != -1) {
        digest.update(buffer, 0, bytesRead)
        bytesRead = fis.read(buffer)
      }
      
      digest.digest().map("%02x".format(_)).mkString
    } finally {
      fis.close()
    }
  }
  
  def ensureDirectory(filePath: String): Unit = {
    val file = new File(filePath)
    val parent = file.getParentFile
    if (parent != null && !parent.exists()) {
      parent.mkdirs()
    }
  }
  
  def cleanupOldFiles(directory: String, maxAgeDays: Int = 30, pattern: String = ".*"): Int = {
    val dir = new File(directory)
    if (!dir.exists() || !dir.isDirectory) {
      return 0
    }
    
    val cutoffTime = System.currentTimeMillis() - (maxAgeDays * 24 * 60 * 60 * 1000L)
    val regex = pattern.r
    
    var deletedCount = 0
    dir.listFiles().foreach { file =>
      if (file.isFile && 
          regex.pattern.matcher(file.getName).matches() && 
          file.lastModified() < cutoffTime) {
        if (file.delete()) {
          deletedCount += 1
        }
      }
    }
    
    logger.info(s"Nettoyage terminé: $deletedCount fichiers supprimés de $directory")
    deletedCount
  }
  
  def getFileInfo(filePath: String): Map[String, Any] = {
    val file = new File(filePath)
    if (!file.exists()) {
      Map.empty
    } else {
      Map(
        "sizeBytes" -> file.length(),
        "sizeMB" -> (file.length() / (1024.0 * 1024.0)),
        "lastModified" -> new java.util.Date(file.lastModified()).toString,
        "name" -> file.getName,
        "extension" -> {
          val name = file.getName
          val dotIndex = name.lastIndexOf('.')
          if (dotIndex > 0) name.substring(dotIndex + 1) else ""
        },
        "hashMD5" -> calculateFileHash(filePath, "MD5")
      )
    }
  }
}

// Générateur de profils de données
class DataProfiler(implicit spark: SparkSession) {
  
  private val logger = Logger("DataProfiler")
  
  case class DataProfile(
    timestamp: String,
    datasetInfo: Map[String, Any],
    columns: Map[String, Map[String, Any]],
    correlations: Map[String, Any],
    dataTypes: Map[String, String]
  )
  
  def generateProfile(df: DataFrame, sampleSize: Option[Int] = None): DataProfile = {
    val dfSample = sampleSize match {
      case Some(size) if df.count() > size =>
        logger.info(s"Profilage sur un échantillon de $size lignes")
        df.sample(withReplacement = false, size.toDouble / df.count(), seed = 42)
      case _ =>
        df
    }
    
    val profile = DataProfile(
      timestamp = LocalDateTime.now().toString,
      datasetInfo = getDatasetInfo(df),
      columns = df.columns.map(col => col -> profileColumn(dfSample, col)).toMap,
      correlations = calculateCorrelations(dfSample),
      dataTypes = df.schema.fields.map(field => field.name -> field.dataType.simpleString).toMap
    )
    
    logger.info(s"Profil généré pour ${df.columns.length} colonnes")
    profile
  }
  
  private def getDatasetInfo(df: DataFrame): Map[String, Any] = {
    val totalRows = df.count()
    val totalCells = totalRows * df.columns.length
    val missingCells = df.columns.map(col => df.filter(df(col).isNull).count()).sum
    val duplicateRows = totalRows - df.distinct().count()
    
    Map(
      "rows" -> totalRows,
      "columns" -> df.columns.length,
      "memoryUsageMB" -> estimateMemoryUsage(df),
      "missingCells" -> missingCells,
      "missingPercentage" -> (if (totalCells > 0) (missingCells.toDouble / totalCells) * 100 else 0.0),
      "duplicateRows" -> duplicateRows
    )
  }
  
  private def profileColumn(df: DataFrame, columnName: String): Map[String, Any] = {
    val col = df.col(columnName)
    val dataType = df.schema(columnName).dataType
    
    val baseProfile = Map(
      "dtype" -> dataType.simpleString,
      "count" -> df.select(col).filter(col.isNotNull).count(),
      "missing" -> df.select(col).filter(col.isNull).count(),
      "missingPercentage" -> {
        val total = df.count()
        val missing = df.select(col).filter(col.isNull).count()
        if (total > 0) (missing.toDouble / total) * 100 else 0.0
      },
      "uniqueValues" -> df.select(col).distinct().count(),
      "uniquePercentage" -> {
        val total = df.select(col).filter(col.isNotNull).count()
        val unique = df.select(col).distinct().count()
        if (total > 0) (unique.toDouble / total) * 100 else 0.0
      }
    )
    
    // Profil spécifique selon le type
    val specificProfile = dataType match {
      case _: NumericType =>
        val stats = df.select(
          avg(col).alias("mean"),
          expr(s"percentile_approx($columnName, 0.5)").alias("median"),
          stddev(col).alias("std"),
          min(col).alias("min"),
          max(col).alias("max"),
          expr(s"percentile_approx($columnName, 0.25)").alias("q25"),
          expr(s"percentile_approx($columnName, 0.75)").alias("q75")
        ).collect()(0)
        
        Map(
          "mean" -> Option(stats.getAs[Double]("mean")),
          "median" -> Option(stats.getAs[Double]("median")),
          "std" -> Option(stats.getAs[Double]("std")),
          "min" -> Option(stats.getAs[Any]("min")),
          "max" -> Option(stats.getAs[Any]("max")),
          "quantiles" -> Map(
            "25%" -> Option(stats.getAs[Double]("q25")),
            "75%" -> Option(stats.getAs[Double]("q75"))
          )
        )
        
      case StringType =>
        val lengthStats = df.select(
          avg(length(col)).alias("avgLength"),
          min(length(col)).alias("minLength"),
          max(length(col)).alias("maxLength")
        ).collect()(0)
        
        val mostCommon = df.groupBy(col)
          .count()
          .orderBy(desc("count"))
          .limit(5)
          .collect()
          .map(row => row.getString(0) -> row.getLong(1))
          .toMap
        
        Map(
          "avgLength" -> Option(lengthStats.getAs[Double]("avgLength")),
          "minLength" -> Option(lengthStats.getAs[Int]("minLength")),
          "maxLength" -> Option(lengthStats.getAs[Int]("maxLength")),
          "mostCommon" -> mostCommon
        )
        
      case DateType | TimestampType =>
        val dateStats = df.select(
          min(col).alias("earliest"),
          max(col).alias("latest")
        ).collect()(0)
        
        Map(
          "earliest" -> Option(dateStats.getAs[Any]("earliest")).map(_.toString),
          "latest" -> Option(dateStats.getAs[Any]("latest")).map(_.toString)
        )
        
      case _ =>
        Map.empty
    }
    
    baseProfile ++ specificProfile
  }
  
  private def calculateCorrelations(df: DataFrame): Map[String, Any] = {
    val numericCols = df.schema.fields
      .filter(_.dataType.isInstanceOf[NumericType])
      .map(_.name)
    
    if (numericCols.length < 2) {
      Map.empty
    } else {
      val correlations = mutable.ListBuffer[Map[String, Any]]()
      
      for {
        i <- numericCols.indices
        j <- (i + 1) until numericCols.length
      } {
        val col1 = numericCols(i)
        val col2 = numericCols(j)
        
        try {
          val corrValue = df.stat.corr(col1, col2)
          if (!corrValue.isNaN && Math.abs(corrValue) > 0.5) {
            correlations += Map(
              "column1" -> col1,
              "column2" -> col2,
              "correlation" -> corrValue
            )
          }
        } catch {
          case _: Exception => // Ignorer les erreurs de corrélation
        }
      }
      
      Map(
        "strongCorrelations" -> correlations.sortBy(-_("correlation").asInstanceOf[Double]).take(10).toList
      )
    }
  }
  
  private def estimateMemoryUsage(df: DataFrame): Double = {
    // Estimation simplifiée basée sur le nombre de lignes et colonnes
    val rows = df.count()
    val cols = df.columns.length
    val avgBytesPerCell = 8.0 // Estimation
    
    (rows * cols * avgBytesPerCell) / (1024.0 * 1024.0) // MB
  }
}

// Collecteur de métriques ETL
class ETLMetrics {
  
  private val logger = Logger("ETLMetrics")
  private val metrics = mutable.Map[String, Map[String, Any]]()
  
  def recordExtractionMetrics(source: String, recordsExtracted: Long, duration: Double): Unit = {
    metrics("extraction") = Map(
      "source" -> source,
      "recordsExtracted" -> recordsExtracted,
      "durationSeconds" -> duration,
      "recordsPerSecond" -> (if (duration > 0) recordsExtracted / duration else 0.0),
      "timestamp" -> LocalDateTime.now().toString
    )
  }
  
  def recordTransformationMetrics(
    transformationsApplied: Int,
    recordsIn: Long,
    recordsOut: Long,
    duration: Double
  ): Unit = {
    metrics("transformation") = Map(
      "transformationsApplied" -> transformationsApplied,
      "recordsIn" -> recordsIn,
      "recordsOut" -> recordsOut,
      "dataLossPercentage" -> (if (recordsIn > 0) ((recordsIn - recordsOut).toDouble / recordsIn) * 100 else 0.0),
      "durationSeconds" -> duration,
      "recordsPerSecond" -> (if (duration > 0) recordsOut / duration else 0.0),
      "timestamp" -> LocalDateTime.now().toString
    )
  }
  
  def recordLoadingMetrics(destination: String, recordsLoaded: Long, duration: Double, success: Boolean): Unit = {
    metrics("loading") = Map(
      "destination" -> destination,
      "recordsLoaded" -> recordsLoaded,
      "durationSeconds" -> duration,
      "recordsPerSecond" -> (if (duration > 0) recordsLoaded / duration else 0.0),
      "success" -> success,
      "timestamp" -> LocalDateTime.now().toString
    )
  }
  
  def getSummary(): Map[String, Any] = {
    val totalDuration = metrics.values.map(_.getOrElse("durationSeconds", 0.0).asInstanceOf[Double]).sum
    val totalRecordsProcessed = metrics.get("extraction").map(_.getOrElse("recordsExtracted", 0L).asInstanceOf[Long]).getOrElse(0L)
    val overallThroughput = if (totalDuration > 0) totalRecordsProcessed / totalDuration else 0.0
    
    Map(
      "totalDuration" -> totalDuration,
      "totalRecordsProcessed" -> totalRecordsProcessed,
      "overallThroughput" -> overallThroughput,
      "phases" -> metrics.toMap
    )
  }
  
  def exportMetrics(filePath: String): Unit = {
    try {
      import io.circe.syntax._
      val jsonString = getSummary().asJson.spaces2
      
      val file = new java.io.PrintWriter(filePath)
      file.write(jsonString)
      file.close()
      
      logger.info(s"Métriques exportées vers: $filePath")
    } catch {
      case ex: Exception =>
        logger.error(s"Erreur lors de l'export des métriques: ${ex.getMessage}")
    }
  }
}

// Instances globales
object DataQualityChecker {
  def apply(): DataQualityChecker = new DataQualityChecker()
}

object PerformanceMonitor {
  def apply(): PerformanceMonitor = new PerformanceMonitor()
}

object NotificationManager {
  def apply(): NotificationManager = new NotificationManager()
}

object DataProfiler {
  def apply()(implicit spark: SparkSession): DataProfiler = new DataProfiler()
}

object ETLMetrics {
  def apply(): ETLMetrics = new ETLMetrics()
}
