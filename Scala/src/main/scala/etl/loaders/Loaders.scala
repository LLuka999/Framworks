package etl.loaders

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import com.typesafe.scalalogging.Logger
import etl.config.ETLConfig
import scala.util.{Try, Success, Failure}
import com.amazonaws.services.s3.AmazonS3ClientBuilder
import com.amazonaws.auth.{AWSStaticCredentialsProvider, BasicAWSCredentials}
import javax.mail._
import javax.mail.internet._
import java.util.Properties
import sttp.client3._
import io.circe.syntax._
import io.circe.generic.auto._

/**
 * Chargeurs de données pour différentes destinations
 */

// Trait de base pour tous les chargeurs
trait BaseLoader {
  protected val logger: Logger = Logger(this.getClass.getName)
  def load(df: DataFrame, destination: String, options: Map[String, String] = Map.empty): Try[Boolean]
}

// Chargeur pour les fichiers locaux
class FileLoader extends BaseLoader {
  
  def loadCsv(df: DataFrame, filePath: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    Try {
      logger.info(s"Chargement vers CSV: $filePath")
      
      val defaultOptions = Map(
        "header" -> "true",
        "encoding" -> "UTF-8",
        "delimiter" -> ","
      )
      
      val saveMode = options.getOrElse("mode", "overwrite") match {
        case "overwrite" => SaveMode.Overwrite
        case "append" => SaveMode.Append
        case "ignore" => SaveMode.Ignore
        case "error" => SaveMode.ErrorIfExists
        case _ => SaveMode.Overwrite
      }
      
      val finalOptions = defaultOptions ++ options
      
      // Créer le répertoire parent si nécessaire
      val path = new java.io.File(filePath)
      path.getParentFile.mkdirs()
      
      df.coalesce(1) // Éviter la fragmentation en plusieurs fichiers
        .write
        .mode(saveMode)
        .options(finalOptions)
        .csv(filePath)
      
      logger.info(s"Chargement CSV réussi: ${df.count()} lignes vers $filePath")
      true
    } match {
      case Success(result) => Success(result)
      case Failure(ex) =>
        logger.error(s"Erreur lors du chargement CSV: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def loadJson(df: DataFrame, filePath: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    Try {
      logger.info(s"Chargement vers JSON: $filePath")
      
      val saveMode = options.getOrElse("mode", "overwrite") match {
        case "overwrite" => SaveMode.Overwrite
        case "append" => SaveMode.Append
        case _ => SaveMode.Overwrite
      }
      
      // Créer le répertoire parent si nécessaire
      val path = new java.io.File(filePath)
      path.getParentFile.mkdirs()
      
      df.coalesce(1)
        .write
        .mode(saveMode)
        .options(options)
        .json(filePath)
      
      logger.info(s"Chargement JSON réussi: ${df.count()} lignes vers $filePath")
      true
    }
  }
  
  def loadParquet(df: DataFrame, filePath: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    Try {
      logger.info(s"Chargement vers Parquet: $filePath")
      
      val saveMode = options.getOrElse("mode", "overwrite") match {
        case "overwrite" => SaveMode.Overwrite
        case "append" => SaveMode.Append
        case _ => SaveMode.Overwrite
      }
      
      val compression = options.getOrElse("compression", "snappy")
      
      // Créer le répertoire parent si nécessaire
      val path = new java.io.File(filePath)
      path.getParentFile.mkdirs()
      
      df.write
        .mode(saveMode)
        .option("compression", compression)
        .options(options)
        .parquet(filePath)
      
      logger.info(s"Chargement Parquet réussi: ${df.count()} lignes vers $filePath")
      true
    }
  }
  
  def loadExcel(df: DataFrame, filePath: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    Try {
      logger.info(s"Chargement vers Excel: $filePath")
      
      val sheetName = options.getOrElse("sheetName", "Sheet1")
      val header = options.getOrElse("header", "true")
      
      // Créer le répertoire parent si nécessaire
      val path = new java.io.File(filePath)
      path.getParentFile.mkdirs()
      
      df.coalesce(1)
        .write
        .format("com.crealytics.spark.excel")
        .option("header", header)
        .option("dataAddress", s"'$sheetName'!")
        .mode(SaveMode.Overwrite)
        .options(options)
        .save(filePath)
      
      logger.info(s"Chargement Excel réussi: ${df.count()} lignes vers $filePath")
      true
    }
  }
  
  override def load(df: DataFrame, destination: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    val fileType = options.getOrElse("fileType", "csv")
    fileType.toLowerCase match {
      case "csv" => loadCsv(df, destination, options)
      case "json" => loadJson(df, destination, options)
      case "parquet" => loadParquet(df, destination, options)
      case "excel" | "xlsx" | "xls" => loadExcel(df, destination, options)
      case _ => Failure(new IllegalArgumentException(s"Type de fichier non supporté: $fileType"))
    }
  }
}

// Chargeur de base de données
class DatabaseLoader extends BaseLoader {
  
  def loadToSql(df: DataFrame, tableName: String, dbType: String = "postgresql", options: Map[String, String] = Map.empty): Try[Boolean] = {
    Try {
      logger.info(s"Chargement vers $dbType, table: $tableName")
      
      val connectionString = ETLConfig.Database.getConnectionString(dbType)
      val dbConfig = if (dbType == "postgresql") ETLConfig.Database.postgresql else ETLConfig.Database.mysql
      
      val driver = dbType.toLowerCase match {
        case "postgresql" => "org.postgresql.Driver"
        case "mysql" => "com.mysql.cj.jdbc.Driver"
        case _ => throw new IllegalArgumentException(s"Type de base de données non supporté: $dbType")
      }
      
      val saveMode = options.getOrElse("mode", "append") match {
        case "overwrite" => SaveMode.Overwrite
        case "append" => SaveMode.Append
        case "ignore" => SaveMode.Ignore
        case "error" => SaveMode.ErrorIfExists
        case _ => SaveMode.Append
      }
      
      val batchSize = options.getOrElse("batchSize", "1000").toInt
      val numPartitions = options.getOrElse("numPartitions", "4").toInt
      
      df.repartition(numPartitions)
        .write
        .format("jdbc")
        .option("url", connectionString)
        .option("dbtable", tableName)
        .option("user", dbConfig.username)
        .option("password", dbConfig.password)
        .option("driver", driver)
        .option("batchsize", batchSize)
        .options(options)
        .mode(saveMode)
        .save()
      
      logger.info(s"Chargement SQL réussi: ${df.count()} lignes vers $tableName")
      true
    }
  }
  
  def createTableFromDf(df: DataFrame, tableName: String, dbType: String = "postgresql", options: Map[String, String] = Map.empty): Try[Boolean] = {
    Try {
      logger.info(s"Création de la table $tableName sur $dbType")
      
      // Mapping des types Spark vers SQL
      val dtypesMapping = Map(
        "StringType" -> "TEXT",
        "IntegerType" -> "INTEGER",
        "LongType" -> "BIGINT",
        "DoubleType" -> "DOUBLE PRECISION",
        "FloatType" -> "REAL",
        "BooleanType" -> "BOOLEAN",
        "DateType" -> "DATE",
        "TimestampType" -> "TIMESTAMP"
      )
      
      val columnsDef = df.schema.fields.map { field =>
        val sqlType = dtypesMapping.getOrElse(field.dataType.simpleString, "TEXT")
        s"${field.name} $sqlType"
      }.mkString(", ")
      
      val createSql = s"CREATE TABLE IF NOT EXISTS $tableName ($columnsDef)"
      
      // Exécuter la création via JDBC
      val connectionString = ETLConfig.Database.getConnectionString(dbType)
      val dbConfig = if (dbType == "postgresql") ETLConfig.Database.postgresql else ETLConfig.Database.mysql
      
      val driver = dbType.toLowerCase match {
        case "postgresql" => "org.postgresql.Driver"
        case "mysql" => "com.mysql.cj.jdbc.Driver"
        case _ => throw new IllegalArgumentException(s"Type de base de données non supporté: $dbType")
      }
      
      Class.forName(driver)
      val connection = java.sql.DriverManager.getConnection(connectionString, dbConfig.username, dbConfig.password)
      val statement = connection.createStatement()
      statement.execute(createSql)
      statement.close()
      connection.close()
      
      logger.info(s"Table $tableName créée avec succès")
      true
    }
  }
  
  override def load(df: DataFrame, destination: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    val dbType = options.getOrElse("dbType", "postgresql")
    
    if (options.getOrElse("createTable", "false").toBoolean) {
      createTableFromDf(df, destination, dbType, options).flatMap { _ =>
        loadToSql(df, destination, dbType, options)
      }
    } else {
      loadToSql(df, destination, dbType, options)
    }
  }
}

// Chargeur pour MongoDB
class MongoLoader extends BaseLoader {
  
  def loadToCollection(df: DataFrame, collectionName: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    Try {
      logger.info(s"Chargement vers MongoDB, collection: $collectionName")
      
      val mongoConfig = ETLConfig.MongoDB
      val uri = s"${mongoConfig.connectionString}${mongoConfig.database}.$collectionName"
      
      val saveMode = options.getOrElse("mode", "append") match {
        case "overwrite" => SaveMode.Overwrite
        case "append" => SaveMode.Append
        case _ => SaveMode.Append
      }
      
      df.write
        .format("com.mongodb.spark.sql.DefaultSource")
        .option("uri", uri)
        .options(options)
        .mode(saveMode)
        .save()
      
      logger.info(s"Chargement MongoDB réussi: ${df.count()} documents vers $collectionName")
      true
    }
  }
  
  override def load(df: DataFrame, destination: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    loadToCollection(df, destination, options)
  }
}

// Chargeur pour les APIs REST
class ApiLoader extends BaseLoader {
  
  private val backend = HttpURLConnectionBackend()
  
  def loadToApi(df: DataFrame, endpoint: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    Try {
      logger.info(s"Chargement vers API: $endpoint")
      
      val method = options.getOrElse("method", "POST")
      val batchSize = options.getOrElse("batchSize", "100").toInt
      val continueOnError = options.getOrElse("continueOnError", "true").toBoolean
      
      // Collecter les données en JSON
      val records = df.collect().map(_.json).toList
      
      var successCount = 0
      var errorCount = 0
      
      // Envoyer par lots
      records.grouped(batchSize).foreach { batch =>
        try {
          val jsonPayload = batch.mkString("[", ",", "]")
          
          val request = basicRequest
            .method(Method.POST, uri"$endpoint")
            .header("Content-Type", "application/json")
            .body(jsonPayload)
          
          val response = request.send(backend)
          
          if (response.code.isSuccess) {
            successCount += batch.size
            logger.info(s"Lot envoyé avec succès (${batch.size} enregistrements)")
          } else {
            errorCount += batch.size
            logger.error(s"Erreur lors de l'envoi du lot: ${response.code}")
            if (!continueOnError) {
              throw new RuntimeException(s"Erreur API: ${response.code}")
            }
          }
          
        } catch {
          case ex: Exception =>
            errorCount += batch.size
            logger.error(s"Erreur lors de l'envoi du lot: ${ex.getMessage}")
            if (!continueOnError) {
              throw ex
            }
        }
      }
      
      logger.info(s"Chargement API terminé: $successCount réussis, $errorCount erreurs")
      errorCount == 0
    }
  }
  
  override def load(df: DataFrame, destination: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    loadToApi(df, destination, options)
  }
}

// Chargeur pour Amazon S3
class S3Loader extends BaseLoader {
  
  def loadToS3(df: DataFrame, key: String, fileFormat: String = "csv", options: Map[String, String] = Map.empty): Try[Boolean] = {
    Try {
      val bucket = ETLConfig.AWS.s3Bucket
      logger.info(s"Chargement vers S3: s3://$bucket/$key")
      
      // Configuration S3 pour Spark
      val spark = df.sparkSession
      spark.sparkContext.hadoopConfiguration.set("fs.s3a.access.key", ETLConfig.AWS.accessKey)
      spark.sparkContext.hadoopConfiguration.set("fs.s3a.secret.key", ETLConfig.AWS.secretKey)
      spark.sparkContext.hadoopConfiguration.set("fs.s3a.endpoint", s"s3.${ETLConfig.AWS.region}.amazonaws.com")
      
      val s3Path = s"s3a://$bucket/$key"
      
      val saveMode = options.getOrElse("mode", "overwrite") match {
        case "overwrite" => SaveMode.Overwrite
        case "append" => SaveMode.Append
        case _ => SaveMode.Overwrite
      }
      
      fileFormat.toLowerCase match {
        case "csv" =>
          df.coalesce(1)
            .write
            .mode(saveMode)
            .options(options)
            .csv(s3Path)
            
        case "json" =>
          df.coalesce(1)
            .write
            .mode(saveMode)
            .options(options)
            .json(s3Path)
            
        case "parquet" =>
          df.write
            .mode(saveMode)
            .options(options)
            .parquet(s3Path)
            
        case _ =>
          throw new IllegalArgumentException(s"Format S3 non supporté: $fileFormat")
      }
      
      logger.info(s"Chargement S3 réussi: ${df.count()} lignes vers s3://$bucket/$key")
      true
    }
  }
  
  override def load(df: DataFrame, destination: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    val fileFormat = options.getOrElse("fileFormat", "csv")
    loadToS3(df, destination, fileFormat, options)
  }
}

// Chargeur pour plusieurs destinations simultanément
class MultiDestinationLoader extends BaseLoader {
  
  private var destinations: List[(BaseLoader, String, Map[String, String])] = List.empty
  
  def addDestination(loader: BaseLoader, destination: String, options: Map[String, String] = Map.empty): MultiDestinationLoader = {
    destinations = destinations :+ (loader, destination, options)
    logger.info(s"Destination ajoutée: ${loader.getClass.getSimpleName}")
    this
  }
  
  def loadAll(df: DataFrame, options: Map[String, String] = Map.empty): Try[Map[String, Boolean]] = {
    Try {
      logger.info(s"Chargement vers ${destinations.length} destinations")
      
      val continueOnError = options.getOrElse("continueOnError", "true").toBoolean
      var results = Map.empty[String, Boolean]
      
      destinations.zipWithIndex.foreach { case ((loader, destination, destOptions), index) =>
        val destName = s"${loader.getClass.getSimpleName}.$destination"
        
        try {
          logger.info(s"Chargement destination ${index + 1}/${destinations.length}: $destName")
          
          val finalOptions = destOptions ++ options
          val result = loader.load(df, destination, finalOptions)
          
          result match {
            case Success(success) =>
              results = results + (destName -> success)
              if (success) {
                logger.info(s"Destination $destName chargée avec succès")
              } else {
                logger.error(s"Échec du chargement pour $destName")
              }
              
            case Failure(ex) =>
              results = results + (destName -> false)
              logger.error(s"Erreur lors du chargement $destName: ${ex.getMessage}")
              if (!continueOnError) {
                throw ex
              }
          }
          
        } catch {
          case ex: Exception =>
            results = results + (destName -> false)
            logger.error(s"Erreur lors du chargement $destName: ${ex.getMessage}")
            if (!continueOnError) {
              throw ex
            }
        }
      }
      
      val successCount = results.values.count(identity)
      logger.info(s"Chargement terminé: $successCount/${destinations.length} destinations réussies")
      
      results
    }
  }
  
  override def load(df: DataFrame, destination: String, options: Map[String, String] = Map.empty): Try[Boolean] = {
    loadAll(df, options).map(_.values.forall(identity))
  }
}

// Factory pour créer les chargeurs appropriés
object LoaderFactory {
  
  def createLoader(destinationType: String): BaseLoader = {
    destinationType.toLowerCase match {
      case "file" => new FileLoader()
      case "database" => new DatabaseLoader()
      case "mongodb" => new MongoLoader()
      case "api" => new ApiLoader()
      case "s3" => new S3Loader()
      case "multi" => new MultiDestinationLoader()
      case _ => throw new IllegalArgumentException(s"Type de chargeur non supporté: $destinationType")
    }
  }
}
