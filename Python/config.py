"""
Configuration centralisée pour les scripts ETL
"""
import os
from pathlib import Path
from typing import Dict, Any
from dotenv import load_dotenv

# Charger les variables d'environnement
load_dotenv()

class ETLConfig:
    """Configuration centralisée pour les processus ETL"""
    
    # Répertoires
    BASE_DIR = Path(__file__).parent
    DATA_DIR = BASE_DIR / "data"
    INPUT_DIR = DATA_DIR / "input"
    OUTPUT_DIR = DATA_DIR / "output"
    TEMP_DIR = DATA_DIR / "temp"
    LOGS_DIR = BASE_DIR / "logs"
    
    # Bases de données
    DATABASE_CONFIGS = {
        'postgresql': {
            'host': os.getenv('PG_HOST', 'localhost'),
            'port': os.getenv('PG_PORT', '5432'),
            'database': os.getenv('PG_DATABASE', 'etl_db'),
            'username': os.getenv('PG_USERNAME', 'postgres'),
            'password': os.getenv('PG_PASSWORD', ''),
        },
        'mysql': {
            'host': os.getenv('MYSQL_HOST', 'localhost'),
            'port': os.getenv('MYSQL_PORT', '3306'),
            'database': os.getenv('MYSQL_DATABASE', 'etl_db'),
            'username': os.getenv('MYSQL_USERNAME', 'root'),
            'password': os.getenv('MYSQL_PASSWORD', ''),
        }
    }
    
    # MongoDB
    MONGODB_CONFIG = {
        'connection_string': os.getenv('MONGO_URI', 'mongodb://localhost:27017/'),
        'database': os.getenv('MONGO_DATABASE', 'etl_db')
    }
    
    # APIs
    API_CONFIGS = {
        'timeout': int(os.getenv('API_TIMEOUT', '30')),
        'retries': int(os.getenv('API_RETRIES', '3')),
        'rate_limit': int(os.getenv('API_RATE_LIMIT', '100'))
    }
    
    # AWS
    AWS_CONFIG = {
        'region': os.getenv('AWS_REGION', 'eu-west-1'),
        'access_key': os.getenv('AWS_ACCESS_KEY_ID'),
        'secret_key': os.getenv('AWS_SECRET_ACCESS_KEY'),
        's3_bucket': os.getenv('AWS_S3_BUCKET')
    }
    
    # Logging
    LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
    LOG_FORMAT = "{time:YYYY-MM-DD HH:mm:ss} | {level} | {name} | {message}"
    
    @classmethod
    def create_directories(cls):
        """Créer les répertoires nécessaires"""
        for directory in [cls.DATA_DIR, cls.INPUT_DIR, cls.OUTPUT_DIR, 
                         cls.TEMP_DIR, cls.LOGS_DIR]:
            directory.mkdir(parents=True, exist_ok=True)
    
    @classmethod
    def get_db_connection_string(cls, db_type: str) -> str:
        """Générer une chaîne de connexion pour la base de données"""
        config = cls.DATABASE_CONFIGS.get(db_type)
        if not config:
            raise ValueError(f"Type de base de données non supporté: {db_type}")
        
        if db_type == 'postgresql':
            return f"postgresql://{config['username']}:{config['password']}@{config['host']}:{config['port']}/{config['database']}"
        elif db_type == 'mysql':
            return f"mysql+pymysql://{config['username']}:{config['password']}@{config['host']}:{config['port']}/{config['database']}"
        
        return ""
