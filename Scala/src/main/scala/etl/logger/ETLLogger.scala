package etl.logger

import com.typesafe.scalalogging.Logger
import etl.config.ETLConfig

/**
 * Module de logging centralisé pour les processus ETL
 */
object ETLLogger {
  
  /**
   * Créer un logger avec un nom spécifique
   */
  def apply(name: String): Logger = {
    // Créer les répertoires de logs
    ETLConfig.createDirectories()
    Logger(name)
  }
  
  /**
   * Logger par défaut
   */
  val defaultLogger: Logger = Logger("ETL")
  
  /**
   * Logger pour les extracteurs
   */
  val extractorLogger: Logger = Logger("ETL.Extractor")
  
  /**
   * Logger pour les transformateurs
   */
  val transformerLogger: Logger = Logger("ETL.Transformer")
  
  /**
   * Logger pour les chargeurs
   */
  val loaderLogger: Logger = Logger("ETL.Loader")
  
  /**
   * Logger pour l'orchestrateur
   */
  val orchestratorLogger: Logger = Logger("ETL.Orchestrator")
}
