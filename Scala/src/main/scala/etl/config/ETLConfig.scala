package etl.config

import com.typesafe.config.{Config, ConfigFactory}
import java.nio.file.{Path, Paths, Files}

/**
 * Configuration centralisée pour les processus ETL
 */
object ETLConfig {
  
  private val config: Config = ConfigFactory.load()
  
  // Répertoires
  val baseDir: Path = Paths.get(".").toAbsolutePath
  val dataDir: Path = baseDir.resolve("data")
  val inputDir: Path = dataDir.resolve("input")
  val outputDir: Path = dataDir.resolve("output")
  val tempDir: Path = dataDir.resolve("temp")
  val logsDir: Path = baseDir.resolve("logs")
  
  // Configuration des bases de données
  object Database {
    case class DatabaseConfig(
      host: String,
      port: Int,
      database: String,
      username: String,
      password: String
    )
    
    lazy val postgresql: DatabaseConfig = DatabaseConfig(
      host = config.getString("database.postgresql.host"),
      port = config.getInt("database.postgresql.port"),
      database = config.getString("database.postgresql.database"),
      username = config.getString("database.postgresql.username"),
      password = config.getString("database.postgresql.password")
    )
    
    lazy val mysql: DatabaseConfig = DatabaseConfig(
      host = config.getString("database.mysql.host"),
      port = config.getInt("database.mysql.port"),
      database = config.getString("database.mysql.database"),
      username = config.getString("database.mysql.username"),
      password = config.getString("database.mysql.password")
    )
    
    def getConnectionString(dbType: String): String = dbType.toLowerCase match {
      case "postgresql" =>
        s"jdbc:postgresql://${postgresql.host}:${postgresql.port}/${postgresql.database}"
      case "mysql" =>
        s"jdbc:mysql://${mysql.host}:${mysql.port}/${mysql.database}"
      case _ =>
        throw new IllegalArgumentException(s"Type de base de données non supporté: $dbType")
    }
  }
  
  // Configuration MongoDB
  object MongoDB {
    lazy val connectionString: String = config.getString("mongodb.connectionString")
    lazy val database: String = config.getString("mongodb.database")
  }
  
  // Configuration API
  object Api {
    lazy val timeout: Int = config.getInt("api.timeout")
    lazy val retries: Int = config.getInt("api.retries")
    lazy val rateLimit: Int = config.getInt("api.rateLimit")
  }
  
  // Configuration AWS
  object AWS {
    lazy val region: String = config.getString("aws.region")
    lazy val accessKey: String = config.getString("aws.accessKey")
    lazy val secretKey: String = config.getString("aws.secretKey")
    lazy val s3Bucket: String = config.getString("aws.s3Bucket")
  }
  
  // Configuration Email
  object Email {
    lazy val smtpServer: String = config.getString("email.smtpServer")
    lazy val smtpPort: Int = config.getInt("email.smtpPort")
    lazy val username: String = config.getString("email.username")
    lazy val password: String = config.getString("email.password")
    lazy val useTls: Boolean = config.getBoolean("email.useTls")
  }
  
  // Configuration Logging
  object Logging {
    lazy val level: String = config.getString("logging.level")
    lazy val pattern: String = config.getString("logging.pattern")
  }
  
  /**
   * Créer les répertoires nécessaires
   */
  def createDirectories(): Unit = {
    val directories = List(dataDir, inputDir, outputDir, tempDir, logsDir)
    directories.foreach { dir =>
      if (!Files.exists(dir)) {
        Files.createDirectories(dir)
      }
    }
  }
}
