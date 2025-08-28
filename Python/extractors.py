"""
Extracteurs de données pour différentes sources

Aperçu des classes d'extracteurs et exemple d'utilisation:

Ce module fournit plusieurs classes pour extraire des données à partir de différentes sources, telles que des fichiers locaux, des bases de données SQL, des APIs, des fichiers XML/JSON, ou encore des bases NoSQL comme MongoDB ou des objets stockés sur S3.

Principales classes :
- BaseExtractor : Classe de base abstraite pour tous les extracteurs.
- FileExtractor : Extraction depuis des fichiers locaux (CSV, Excel, JSON, XML, Parquet).
- DatabaseExtractor : Extraction depuis des bases de données relationnelles (PostgreSQL, MySQL, etc.).
- APIExtractor : Extraction depuis des APIs REST.
- MongoExtractor : Extraction depuis une base MongoDB.
- S3Extractor : Extraction depuis un bucket S3.

Exemple d'utilisation (extraction d'un fichier CSV) :

    from extractors import ExtractorFactory

    # Créer un extracteur pour les fichiers
    extracteur = ExtractorFactory.create_extractor('file')
    # Extraire les données d'un fichier CSV
    df = extracteur.extract_csv('chemin/vers/fichier.csv')
    print(df.head())

Pour extraire depuis une base de données :

    extracteur = ExtractorFactory.create_extractor('database')
    requete = "SELECT * FROM ma_table"
    df = extracteur.extract('postgresql', query=requete)
    print(df.head())

Pour extraire depuis une API :

    extracteur = ExtractorFactory.create_extractor('api')
    url = "https://api.exemple.com/data"
    df = extracteur.extract(url, params={'clé': 'valeur'})
    print(df.head())

Chaque extracteur gère la journalisation des opérations et les erreurs, et retourne un DataFrame pandas prêt à être utilisé dans le pipeline ETL.
"""
import pandas as pd
import requests
import json
import xml.etree.ElementTree as ET
from sqlalchemy import create_engine
from pymongo import MongoClient
from pathlib import Path
from typing import Dict, List, Any, Optional, Union
import boto3
from config import ETLConfig
from logger import etl_logger

logger = etl_logger.get_logger("extractors")

class BaseExtractor:
    """Classe de base pour tous les extracteurs"""
    
    def __init__(self):
        self.logger = logger
    
    def extract(self, source: str, **kwargs) -> pd.DataFrame:
        """Méthode abstraite pour l'extraction"""
        raise NotImplementedError("Cette méthode doit être implémentée par les sous-classes")

class FileExtractor(BaseExtractor):
    """Extracteur pour les fichiers locaux"""
    
    def extract_csv(self, file_path: str, **kwargs) -> pd.DataFrame:
        """Extraire des données depuis un fichier CSV"""
        try:
            self.logger.info(f"Extraction du fichier CSV: {file_path}")
            
            # Options par défaut
            options = {
                'encoding': kwargs.get('encoding', 'utf-8'),
                'delimiter': kwargs.get('delimiter', ','),
                'header': kwargs.get('header', 0),
                'dtype': kwargs.get('dtype', None)
            }
            
            df = pd.read_csv(file_path, **options)
            self.logger.info(f"Extraction réussie: {len(df)} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction CSV: {e}")
            raise
    
    def extract_excel(self, file_path: str, **kwargs) -> pd.DataFrame:
        """Extraire des données depuis un fichier Excel"""
        try:
            self.logger.info(f"Extraction du fichier Excel: {file_path}")
            
            options = {
                'sheet_name': kwargs.get('sheet_name', 0),
                'header': kwargs.get('header', 0),
                'dtype': kwargs.get('dtype', None)
            }
            
            df = pd.read_excel(file_path, **options)
            self.logger.info(f"Extraction réussie: {len(df)} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Excel: {e}")
            raise
    
    def extract_json(self, file_path: str, **kwargs) -> pd.DataFrame:
        """Extraire des données depuis un fichier JSON"""
        try:
            self.logger.info(f"Extraction du fichier JSON: {file_path}")
            
            with open(file_path, 'r', encoding=kwargs.get('encoding', 'utf-8')) as f:
                data = json.load(f)
            
            # Si c'est une liste de dictionnaires
            if isinstance(data, list):
                df = pd.DataFrame(data)
            # Si c'est un dictionnaire avec une clé contenant les données
            elif isinstance(data, dict):
                key = kwargs.get('data_key')
                if key and key in data:
                    df = pd.DataFrame(data[key])
                else:
                    df = pd.json_normalize(data)
            else:
                raise ValueError("Format JSON non supporté")
            
            self.logger.info(f"Extraction réussie: {len(df)} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction JSON: {e}")
            raise
    
    def extract_xml(self, file_path: str, **kwargs) -> pd.DataFrame:
        """Extraire des données depuis un fichier XML"""
        try:
            self.logger.info(f"Extraction du fichier XML: {file_path}")
            
            tree = ET.parse(file_path)
            root = tree.getroot()
            
            # Chemin vers les éléments à extraire
            xpath = kwargs.get('xpath', './/')
            
            data = []
            for element in root.findall(xpath):
                row = {}
                for child in element:
                    row[child.tag] = child.text
                data.append(row)
            
            df = pd.DataFrame(data)
            self.logger.info(f"Extraction réussie: {len(df)} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction XML: {e}")
            raise

class DatabaseExtractor(BaseExtractor):
    """Extracteur pour les bases de données"""
    
    def extract_sql(self, query: str, db_type: str = 'postgresql', **kwargs) -> pd.DataFrame:
        """Extraire des données depuis une base de données SQL"""
        try:
            self.logger.info(f"Extraction depuis {db_type} avec la requête: {query[:100]}...")
            
            connection_string = ETLConfig.get_db_connection_string(db_type)
            engine = create_engine(connection_string)
            
            df = pd.read_sql(query, engine, **kwargs)
            
            engine.dispose()
            self.logger.info(f"Extraction réussie: {len(df)} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction SQL: {e}")
            raise
    
    def extract_table(self, table_name: str, db_type: str = 'postgresql', **kwargs) -> pd.DataFrame:
        """Extraire toutes les données d'une table"""
        query = f"SELECT * FROM {table_name}"
        
        # Ajouter des conditions si spécifiées
        if 'where' in kwargs:
            query += f" WHERE {kwargs['where']}"
        if 'limit' in kwargs:
            query += f" LIMIT {kwargs['limit']}"
            
        return self.extract_sql(query, db_type, **kwargs)

class MongoExtractor(BaseExtractor):
    """Extracteur pour MongoDB"""
    
    def extract_collection(self, collection_name: str, query: Dict = None, **kwargs) -> pd.DataFrame:
        """Extraire des données depuis une collection MongoDB"""
        try:
            self.logger.info(f"Extraction de la collection MongoDB: {collection_name}")
            
            client = MongoClient(ETLConfig.MONGODB_CONFIG['connection_string'])
            db = client[ETLConfig.MONGODB_CONFIG['database']]
            collection = db[collection_name]
            
            # Requête par défaut
            if query is None:
                query = {}
            
            # Options
            limit = kwargs.get('limit', 0)
            projection = kwargs.get('projection', None)
            
            cursor = collection.find(query, projection)
            if limit > 0:
                cursor = cursor.limit(limit)
            
            data = list(cursor)
            df = pd.DataFrame(data)
            
            client.close()
            self.logger.info(f"Extraction réussie: {len(df)} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction MongoDB: {e}")
            raise

class APIExtractor(BaseExtractor):
    """Extracteur pour les APIs REST"""
    
    def __init__(self):
        super().__init__()
        self.session = requests.Session()
        self.session.timeout = ETLConfig.API_CONFIGS['timeout']
    
    def extract_api(self, url: str, method: str = 'GET', **kwargs) -> pd.DataFrame:
        """Extraire des données depuis une API REST"""
        try:
            self.logger.info(f"Extraction depuis l'API: {url}")
            
            # Paramètres de la requête
            headers = kwargs.get('headers', {})
            params = kwargs.get('params', {})
            data = kwargs.get('data', {})
            auth = kwargs.get('auth', None)
            
            # Effectuer la requête
            response = self.session.request(
                method=method,
                url=url,
                headers=headers,
                params=params,
                json=data if method in ['POST', 'PUT', 'PATCH'] else None,
                auth=auth
            )
            
            response.raise_for_status()
            
            # Parser la réponse JSON
            json_data = response.json()
            
            # Convertir en DataFrame
            if isinstance(json_data, list):
                df = pd.DataFrame(json_data)
            elif isinstance(json_data, dict):
                # Chercher la clé contenant les données
                data_key = kwargs.get('data_key')
                if data_key and data_key in json_data:
                    df = pd.DataFrame(json_data[data_key])
                else:
                    df = pd.json_normalize(json_data)
            else:
                raise ValueError("Format de réponse API non supporté")
            
            self.logger.info(f"Extraction réussie: {len(df)} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction API: {e}")
            raise

class S3Extractor(BaseExtractor):
    """Extracteur pour Amazon S3"""
    
    def __init__(self):
        super().__init__()
        self.s3_client = boto3.client(
            's3',
            region_name=ETLConfig.AWS_CONFIG['region'],
            aws_access_key_id=ETLConfig.AWS_CONFIG['access_key'],
            aws_secret_access_key=ETLConfig.AWS_CONFIG['secret_key']
        )
    
    def extract_s3_file(self, key: str, file_type: str = 'csv', **kwargs) -> pd.DataFrame:
        """Extraire un fichier depuis S3"""
        try:
            bucket = ETLConfig.AWS_CONFIG['s3_bucket']
            self.logger.info(f"Extraction du fichier S3: s3://{bucket}/{key}")
            
            # Télécharger le fichier temporairement
            temp_file = ETLConfig.TEMP_DIR / f"temp_{key.split('/')[-1]}"
            ETLConfig.create_directories()
            
            self.s3_client.download_file(bucket, key, str(temp_file))
            
            # Extraire selon le type de fichier
            file_extractor = FileExtractor()
            if file_type.lower() == 'csv':
                df = file_extractor.extract_csv(str(temp_file), **kwargs)
            elif file_type.lower() in ['xlsx', 'xls']:
                df = file_extractor.extract_excel(str(temp_file), **kwargs)
            elif file_type.lower() == 'json':
                df = file_extractor.extract_json(str(temp_file), **kwargs)
            else:
                raise ValueError(f"Type de fichier non supporté: {file_type}")
            
            # Nettoyer le fichier temporaire
            temp_file.unlink()
            
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction S3: {e}")
            raise

class ExtractorFactory:
    """Factory pour créer les extracteurs appropriés"""
    
    @staticmethod
    def create_extractor(source_type: str) -> BaseExtractor:
        """Créer un extracteur selon le type de source"""
        extractors = {
            'file': FileExtractor,
            'database': DatabaseExtractor,
            'mongodb': MongoExtractor,
            'api': APIExtractor,
            's3': S3Extractor
        }
        
        if source_type not in extractors:
            raise ValueError(f"Type d'extracteur non supporté: {source_type}")
        
        return extractors[source_type]()
