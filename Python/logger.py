"""
Module de logging centralisé pour les processus ETL
"""
import sys
from pathlib import Path
from loguru import logger
from config import ETLConfig

class ETLLogger:
    """Logger centralisé pour les processus ETL"""
    
    def __init__(self):
        self.setup_logger()
    
    def setup_logger(self):
        """Configuration du logger"""
        # Supprimer la configuration par défaut
        logger.remove()
        
        # Créer le répertoire des logs
        ETLConfig.create_directories()
        
        # Configuration pour la console
        logger.add(
            sys.stdout,
            format=ETLConfig.LOG_FORMAT,
            level=ETLConfig.LOG_LEVEL,
            colorize=True
        )
        
        # Configuration pour le fichier (logs généraux)
        logger.add(
            ETLConfig.LOGS_DIR / "etl.log",
            format=ETLConfig.LOG_FORMAT,
            level="DEBUG",
            rotation="1 day",
            retention="30 days",
            compression="zip"
        )
        
        # Configuration pour les erreurs
        logger.add(
            ETLConfig.LOGS_DIR / "errors.log",
            format=ETLConfig.LOG_FORMAT,
            level="ERROR",
            rotation="1 week",
            retention="12 weeks"
        )
    
    def get_logger(self, name: str = None):
        """Obtenir une instance du logger"""
        if name:
            return logger.bind(name=name)
        return logger

# Instance globale
etl_logger = ETLLogger()
