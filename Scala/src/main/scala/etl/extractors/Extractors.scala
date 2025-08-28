package etl.extractors

import org.apache.spark.sql.{DataFrame, SparkSession}
import com.typesafe.scalalogging.Logger
import etl.config.ETLConfig
import scala.util.{Try, Success, Failure}
import sttp.client3._
import io.circe.parser._
import org.mongodb.scala._
import com.amazonaws.services.s3.AmazonS3ClientBuilder
import scala.concurrent.duration._
import scala.concurrent.{Future, Await}

/**
 * Extracteurs de données pour différentes sources
 */

// Trait de base pour tous les extracteurs
trait BaseExtractor {
  protected val logger: Logger = Logger(this.getClass.getName)
  def extract(source: String, options: Map[String, String] = Map.empty): Try[DataFrame]
}

// Extracteur pour les fichiers locaux
class FileExtractor(implicit spark: SparkSession) extends BaseExtractor {
  
  def extractCsv(filePath: String, options: Map[String, String] = Map.empty): Try[DataFrame] = {
    Try {
      logger.info(s"Extraction du fichier CSV: $filePath")
      
      val defaultOptions = Map(
        "header" -> "true",
        "inferSchema" -> "true",
        "encoding" -> "UTF-8",
        "delimiter" -> ","
      )
      
      val finalOptions = defaultOptions ++ options
      val df = spark.read.options(finalOptions).csv(filePath)
      
      logger.info(s"Extraction réussie: ${df.count()} lignes, ${df.columns.length} colonnes")
      df
    } match {
      case Success(df) => Success(df)
      case Failure(ex) =>
        logger.error(s"Erreur lors de l'extraction CSV: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def extractExcel(filePath: String, options: Map[String, String] = Map.empty): Try[DataFrame] = {
    Try {
      logger.info(s"Extraction du fichier Excel: $filePath")
      
      val sheetName = options.getOrElse("sheetName", "0")
      val header = options.getOrElse("header", "true")
      
      val df = spark.read
        .format("com.crealytics.spark.excel")
        .option("header", header)
        .option("inferSchema", "true")
        .option("dataAddress", s"'$sheetName'!")
        .load(filePath)
      
      logger.info(s"Extraction réussie: ${df.count()} lignes, ${df.columns.length} colonnes")
      df
    }
  }
  
  def extractJson(filePath: String, options: Map[String, String] = Map.empty): Try[DataFrame] = {
    Try {
      logger.info(s"Extraction du fichier JSON: $filePath")
      
      val df = spark.read.options(options).json(filePath)
      
      logger.info(s"Extraction réussie: ${df.count()} lignes, ${df.columns.length} colonnes")
      df
    }
  }
  
  def extractXml(filePath: String, options: Map[String, String] = Map.empty): Try[DataFrame] = {
    Try {
      logger.info(s"Extraction du fichier XML: $filePath")
      
      val rootTag = options.getOrElse("rootTag", "root")
      val rowTag = options.getOrElse("rowTag", "row")
      
      val df = spark.read
        .format("com.databricks.spark.xml")
        .option("rootTag", rootTag)
        .option("rowTag", rowTag)
        .load(filePath)
      
      logger.info(s"Extraction réussie: ${df.count()} lignes, ${df.columns.length} colonnes")
      df
    }
  }
  
  def extractParquet(filePath: String): Try[DataFrame] = {
    Try {
      logger.info(s"Extraction du fichier Parquet: $filePath")
      val df = spark.read.parquet(filePath)
      logger.info(s"Extraction réussie: ${df.count()} lignes")
      df
    }
  }
  
  override def extract(source: String, options: Map[String, String] = Map.empty): Try[DataFrame] = {
    val fileType = options.getOrElse("fileType", "csv")
    fileType.toLowerCase match {
      case "csv" => extractCsv(source, options)
      case "excel" | "xlsx" | "xls" => extractExcel(source, options)
      case "json" => extractJson(source, options)
      case "xml" => extractXml(source, options)
      case "parquet" => extractParquet(source)
      case _ => Failure(new IllegalArgumentException(s"Type de fichier non supporté: $fileType"))
    }
  }
}

// Extracteur pour les bases de données
class DatabaseExtractor(implicit spark: SparkSession) extends BaseExtractor {
  
  def extractSql(query: String, dbType: String = "postgresql", options: Map[String, String] = Map.empty): Try[DataFrame] = {
    Try {
      logger.info(s"Extraction depuis $dbType avec la requête: ${query.take(100)}...")
      
      val connectionString = ETLConfig.Database.getConnectionString(dbType)
      val dbConfig = if (dbType == "postgresql") ETLConfig.Database.postgresql else ETLConfig.Database.mysql
      
      val driver = dbType.toLowerCase match {
        case "postgresql" => "org.postgresql.Driver"
        case "mysql" => "com.mysql.cj.jdbc.Driver"
        case _ => throw new IllegalArgumentException(s"Type de base de données non supporté: $dbType")
      }
      
      val df = spark.read
        .format("jdbc")
        .option("url", connectionString)
        .option("dbtable", s"($query) as subquery")
        .option("user", dbConfig.username)
        .option("password", dbConfig.password)
        .option("driver", driver)
        .options(options)
        .load()
      
      logger.info(s"Extraction réussie: ${df.count()} lignes, ${df.columns.length} colonnes")
      df
    }
  }
  
  def extractTable(tableName: String, dbType: String = "postgresql", options: Map[String, String] = Map.empty): Try[DataFrame] = {
    val whereClause = options.get("where").map(w => s" WHERE $w").getOrElse("")
    val limitClause = options.get("limit").map(l => s" LIMIT $l").getOrElse("")
    val query = s"SELECT * FROM $tableName$whereClause$limitClause"
    extractSql(query, dbType, options)
  }
  
  override def extract(source: String, options: Map[String, String] = Map.empty): Try[DataFrame] = {
    val dbType = options.getOrElse("dbType", "postgresql")
    if (options.contains("query")) {
      extractSql(options("query"), dbType, options)
    } else {
      extractTable(source, dbType, options)
    }
  }
}

// Extracteur pour MongoDB
class MongoExtractor(implicit spark: SparkSession) extends BaseExtractor {
  
  def extractCollection(collectionName: String, query: String = "{}", options: Map[String, String] = Map.empty): Try[DataFrame] = {
    Try {
      logger.info(s"Extraction de la collection MongoDB: $collectionName")
      
      val mongoConfig = ETLConfig.MongoDB
      val uri = s"${mongoConfig.connectionString}${mongoConfig.database}.$collectionName"
      
      val df = spark.read
        .format("com.mongodb.spark.sql.DefaultSource")
        .option("uri", uri)
        .option("pipeline", s"[{\"$$match\": $query}]")
        .options(options)
        .load()
      
      logger.info(s"Extraction réussie: ${df.count()} lignes, ${df.columns.length} colonnes")
      df
    }
  }
  
  override def extract(source: String, options: Map[String, String] = Map.empty): Try[DataFrame] = {
    val query = options.getOrElse("query", "{}")
    extractCollection(source, query, options)
  }
}

// Extracteur pour les APIs REST
class ApiExtractor(implicit spark: SparkSession) extends BaseExtractor {
  
  private val backend = HttpURLConnectionBackend()
  
  def extractApi(url: String, method: String = "GET", options: Map[String, String] = Map.empty): Try[DataFrame] = {
    Try {
      logger.info(s"Extraction depuis l'API: $url")
      
      val headers = options.filter(_._1.startsWith("header.")).map {
        case (key, value) => key.substring(7) -> value
      }
      
      val request = basicRequest
        .method(Method.GET, uri"$url")
        .headers(headers)
      
      val response = request.send(backend)
      
      response.body match {
        case Right(jsonString) =>
          // Créer un DataFrame temporaire à partir du JSON
          import spark.implicits._
          val jsonRdd = spark.sparkContext.parallelize(Seq(jsonString))
          val df = spark.read.json(jsonRdd.toDS())
          
          logger.info(s"Extraction réussie: ${df.count()} lignes, ${df.columns.length} colonnes")
          df
          
        case Left(error) =>
          throw new RuntimeException(s"Erreur API: $error")
      }
    }
  }
  
  override def extract(source: String, options: Map[String, String] = Map.empty): Try[DataFrame] = {
    val method = options.getOrElse("method", "GET")
    extractApi(source, method, options)
  }
}

// Extracteur pour Amazon S3
class S3Extractor(implicit spark: SparkSession) extends BaseExtractor {
  
  def extractS3File(key: String, fileType: String = "csv", options: Map[String, String] = Map.empty): Try[DataFrame] = {
    Try {
      val bucket = ETLConfig.AWS.s3Bucket
      logger.info(s"Extraction du fichier S3: s3://$bucket/$key")
      
      // Configuration S3 pour Spark
      spark.sparkContext.hadoopConfiguration.set("fs.s3a.access.key", ETLConfig.AWS.accessKey)
      spark.sparkContext.hadoopConfiguration.set("fs.s3a.secret.key", ETLConfig.AWS.secretKey)
      spark.sparkContext.hadoopConfiguration.set("fs.s3a.endpoint", s"s3.${ETLConfig.AWS.region}.amazonaws.com")
      
      val s3Path = s"s3a://$bucket/$key"
      
      val df = fileType.toLowerCase match {
        case "csv" =>
          spark.read.options(options).csv(s3Path)
        case "json" =>
          spark.read.options(options).json(s3Path)
        case "parquet" =>
          spark.read.parquet(s3Path)
        case _ =>
          throw new IllegalArgumentException(s"Type de fichier S3 non supporté: $fileType")
      }
      
      logger.info(s"Extraction S3 réussie: ${df.count()} lignes")
      df
    }
  }
  
  override def extract(source: String, options: Map[String, String] = Map.empty): Try[DataFrame] = {
    val fileType = options.getOrElse("fileType", "csv")
    extractS3File(source, fileType, options)
  }
}

// Factory pour créer les extracteurs appropriés
object ExtractorFactory {
  
  def createExtractor(sourceType: String)(implicit spark: SparkSession): BaseExtractor = {
    sourceType.toLowerCase match {
      case "file" => new FileExtractor()
      case "database" => new DatabaseExtractor()
      case "mongodb" => new MongoExtractor()
      case "api" => new ApiExtractor()
      case "s3" => new S3Extractor()
      case _ => throw new IllegalArgumentException(s"Type d'extracteur non supporté: $sourceType")
    }
  }
}
