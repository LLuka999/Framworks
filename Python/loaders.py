"""
Chargeurs de données pour différentes destinations
"""
import pandas as pd
import json
import xml.etree.ElementTree as ET
from sqlalchemy import create_engine, text
from pymongo import MongoClient
from pathlib import Path
from typing import Dict, List, Any, Optional, Union
import boto3
import requests
from config import ETLConfig
from logger import etl_logger

logger = etl_logger.get_logger("loaders")

class BaseLoader:
    """Classe de base pour tous les chargeurs"""
    
    def __init__(self):
        self.logger = logger
    
    def load(self, df: pd.DataFrame, destination: str, **kwargs) -> bool:
        """Méthode abstraite pour le chargement"""
        raise NotImplementedError("Cette méthode doit être implémentée par les sous-classes")

class FileLoader(BaseLoader):
    """Chargeur pour les fichiers locaux"""
    
    def load_csv(self, df: pd.DataFrame, file_path: str, **kwargs) -> bool:
        """Charger des données vers un fichier CSV"""
        try:
            self.logger.info(f"Chargement vers CSV: {file_path}")
            
            # Créer le répertoire si nécessaire
            Path(file_path).parent.mkdir(parents=True, exist_ok=True)
            
            # Options par défaut
            options = {
                'index': kwargs.get('index', False),
                'encoding': kwargs.get('encoding', 'utf-8'),
                'sep': kwargs.get('separator', ','),
                'header': kwargs.get('header', True),
                'mode': kwargs.get('mode', 'w')  # 'w' pour écraser, 'a' pour ajouter
            }
            
            df.to_csv(file_path, **options)
            self.logger.info(f"Chargement CSV réussi: {len(df)} lignes vers {file_path}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement CSV: {e}")
            return False
    
    def load_excel(self, df: pd.DataFrame, file_path: str, **kwargs) -> bool:
        """Charger des données vers un fichier Excel"""
        try:
            self.logger.info(f"Chargement vers Excel: {file_path}")
            
            # Créer le répertoire si nécessaire
            Path(file_path).parent.mkdir(parents=True, exist_ok=True)
            
            # Options par défaut
            options = {
                'sheet_name': kwargs.get('sheet_name', 'Sheet1'),
                'index': kwargs.get('index', False),
                'header': kwargs.get('header', True)
            }
            
            # Mode d'écriture
            mode = kwargs.get('mode', 'w')  # 'w' pour nouveau fichier, 'a' pour ajouter
            
            if mode == 'a' and Path(file_path).exists():
                # Ajouter à un fichier existant
                with pd.ExcelWriter(file_path, mode='a', engine='openpyxl', if_sheet_exists='overlay') as writer:
                    df.to_excel(writer, **options)
            else:
                # Créer un nouveau fichier
                df.to_excel(file_path, **options)
            
            self.logger.info(f"Chargement Excel réussi: {len(df)} lignes vers {file_path}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Excel: {e}")
            return False
    
    def load_json(self, df: pd.DataFrame, file_path: str, **kwargs) -> bool:
        """Charger des données vers un fichier JSON"""
        try:
            self.logger.info(f"Chargement vers JSON: {file_path}")
            
            # Créer le répertoire si nécessaire
            Path(file_path).parent.mkdir(parents=True, exist_ok=True)
            
            # Options
            orient = kwargs.get('orient', 'records')  # 'records', 'index', 'values', etc.
            date_format = kwargs.get('date_format', 'iso')
            indent = kwargs.get('indent', 2)
            
            # Convertir en JSON
            json_data = df.to_json(orient=orient, date_format=date_format, indent=indent)
            
            # Écrire le fichier
            with open(file_path, 'w', encoding='utf-8') as f:
                if isinstance(json_data, str):
                    f.write(json_data)
                else:
                    json.dump(json_data, f, indent=indent, ensure_ascii=False)
            
            self.logger.info(f"Chargement JSON réussi: {len(df)} lignes vers {file_path}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement JSON: {e}")
            return False
    
    def load_parquet(self, df: pd.DataFrame, file_path: str, **kwargs) -> bool:
        """Charger des données vers un fichier Parquet"""
        try:
            self.logger.info(f"Chargement vers Parquet: {file_path}")
            
            # Créer le répertoire si nécessaire
            Path(file_path).parent.mkdir(parents=True, exist_ok=True)
            
            # Options
            options = {
                'index': kwargs.get('index', False),
                'compression': kwargs.get('compression', 'snappy'),
                'engine': kwargs.get('engine', 'pyarrow')
            }
            
            df.to_parquet(file_path, **options)
            self.logger.info(f"Chargement Parquet réussi: {len(df)} lignes vers {file_path}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Parquet: {e}")
            return False

class DatabaseLoader(BaseLoader):
    """Chargeur pour les bases de données"""
    
    def load_to_sql(self, df: pd.DataFrame, table_name: str, db_type: str = 'postgresql', **kwargs) -> bool:
        """Charger des données vers une table SQL"""
        try:
            self.logger.info(f"Chargement vers {db_type}, table: {table_name}")
            
            connection_string = ETLConfig.get_db_connection_string(db_type)
            engine = create_engine(connection_string)
            
            # Options de chargement
            if_exists = kwargs.get('if_exists', 'append')  # 'fail', 'replace', 'append'
            method = kwargs.get('method', None)  # 'multi' pour l'insertion par lots
            chunksize = kwargs.get('chunksize', None)
            dtype = kwargs.get('dtype', None)
            
            # Chargement des données
            df.to_sql(
                name=table_name,
                con=engine,
                if_exists=if_exists,
                index=kwargs.get('index', False),
                method=method,
                chunksize=chunksize,
                dtype=dtype
            )
            
            engine.dispose()
            self.logger.info(f"Chargement SQL réussi: {len(df)} lignes vers {table_name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement SQL: {e}")
            return False
    
    def execute_sql(self, sql_statements: Union[str, List[str]], db_type: str = 'postgresql', **kwargs) -> bool:
        """Exécuter des requêtes SQL personnalisées"""
        try:
            self.logger.info(f"Exécution de requêtes SQL sur {db_type}")
            
            connection_string = ETLConfig.get_db_connection_string(db_type)
            engine = create_engine(connection_string)
            
            if isinstance(sql_statements, str):
                sql_statements = [sql_statements]
            
            with engine.connect() as connection:
                for sql in sql_statements:
                    self.logger.info(f"Exécution: {sql[:100]}...")
                    connection.execute(text(sql))
                    if kwargs.get('commit', True):
                        connection.commit()
            
            engine.dispose()
            self.logger.info(f"Requêtes SQL exécutées avec succès")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'exécution SQL: {e}")
            return False
    
    def create_table_from_df(self, df: pd.DataFrame, table_name: str, db_type: str = 'postgresql', **kwargs) -> bool:
        """Créer une table à partir d'un DataFrame"""
        try:
            self.logger.info(f"Création de la table {table_name} sur {db_type}")
            
            # Générer le script CREATE TABLE
            dtypes_mapping = {
                'object': 'TEXT',
                'int64': 'BIGINT',
                'float64': 'DOUBLE PRECISION',
                'bool': 'BOOLEAN',
                'datetime64[ns]': 'TIMESTAMP'
            }
            
            columns_def = []
            for col, dtype in df.dtypes.items():
                sql_type = dtypes_mapping.get(str(dtype), 'TEXT')
                
                # Personnalisation par colonne
                if col in kwargs.get('column_types', {}):
                    sql_type = kwargs['column_types'][col]
                
                columns_def.append(f"{col} {sql_type}")
            
            create_sql = f"CREATE TABLE IF NOT EXISTS {table_name} ({', '.join(columns_def)})"
            
            # Exécuter la création
            success = self.execute_sql(create_sql, db_type, **kwargs)
            
            if success:
                self.logger.info(f"Table {table_name} créée avec succès")
            
            return success
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la création de table: {e}")
            return False

class MongoLoader(BaseLoader):
    """Chargeur pour MongoDB"""
    
    def load_to_collection(self, df: pd.DataFrame, collection_name: str, **kwargs) -> bool:
        """Charger des données vers une collection MongoDB"""
        try:
            self.logger.info(f"Chargement vers MongoDB, collection: {collection_name}")
            
            client = MongoClient(ETLConfig.MONGODB_CONFIG['connection_string'])
            db = client[ETLConfig.MONGODB_CONFIG['database']]
            collection = db[collection_name]
            
            # Convertir le DataFrame en liste de dictionnaires
            records = df.to_dict('records')
            
            # Options de chargement
            if kwargs.get('upsert', False):
                # Upsert (mise à jour ou insertion)
                upsert_key = kwargs.get('upsert_key', '_id')
                for record in records:
                    filter_dict = {upsert_key: record.get(upsert_key)}
                    collection.replace_one(filter_dict, record, upsert=True)
            else:
                # Insertion simple
                if kwargs.get('drop_collection', False):
                    collection.drop()
                
                batch_size = kwargs.get('batch_size', 1000)
                if len(records) > batch_size:
                    # Insertion par lots
                    for i in range(0, len(records), batch_size):
                        batch = records[i:i + batch_size]
                        collection.insert_many(batch)
                else:
                    collection.insert_many(records)
            
            client.close()
            self.logger.info(f"Chargement MongoDB réussi: {len(df)} documents vers {collection_name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement MongoDB: {e}")
            return False

class APILoader(BaseLoader):
    """Chargeur pour les APIs REST"""
    
    def __init__(self):
        super().__init__()
        self.session = requests.Session()
        self.session.timeout = ETLConfig.API_CONFIGS['timeout']
    
    def load_to_api(self, df: pd.DataFrame, endpoint: str, **kwargs) -> bool:
        """Charger des données vers une API REST"""
        try:
            self.logger.info(f"Chargement vers API: {endpoint}")
            
            # Configuration
            method = kwargs.get('method', 'POST')
            headers = kwargs.get('headers', {'Content-Type': 'application/json'})
            auth = kwargs.get('auth', None)
            batch_size = kwargs.get('batch_size', 100)
            
            # Convertir en liste de dictionnaires
            records = df.to_dict('records')
            
            success_count = 0
            error_count = 0
            
            # Envoyer par lots
            for i in range(0, len(records), batch_size):
                batch = records[i:i + batch_size]
                
                try:
                    # Préparer les données
                    if kwargs.get('wrap_data'):
                        payload = {kwargs['wrap_data']: batch}
                    else:
                        payload = batch
                    
                    # Effectuer la requête
                    response = self.session.request(
                        method=method,
                        url=endpoint,
                        json=payload,
                        headers=headers,
                        auth=auth
                    )
                    
                    response.raise_for_status()
                    success_count += len(batch)
                    
                    self.logger.info(f"Lot {i//batch_size + 1} envoyé avec succès ({len(batch)} enregistrements)")
                    
                except Exception as e:
                    error_count += len(batch)
                    self.logger.error(f"Erreur lors de l'envoi du lot {i//batch_size + 1}: {e}")
                    
                    if not kwargs.get('continue_on_error', True):
                        raise
            
            self.logger.info(f"Chargement API terminé: {success_count} réussis, {error_count} erreurs")
            return error_count == 0
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement API: {e}")
            return False

class S3Loader(BaseLoader):
    """Chargeur pour Amazon S3"""
    
    def __init__(self):
        super().__init__()
        self.s3_client = boto3.client(
            's3',
            region_name=ETLConfig.AWS_CONFIG['region'],
            aws_access_key_id=ETLConfig.AWS_CONFIG['access_key'],
            aws_secret_access_key=ETLConfig.AWS_CONFIG['secret_key']
        )
    
    def load_to_s3(self, df: pd.DataFrame, key: str, file_format: str = 'csv', **kwargs) -> bool:
        """Charger des données vers S3"""
        try:
            bucket = ETLConfig.AWS_CONFIG['s3_bucket']
            self.logger.info(f"Chargement vers S3: s3://{bucket}/{key}")
            
            # Créer un fichier temporaire
            ETLConfig.create_directories()
            temp_file = ETLConfig.TEMP_DIR / f"temp_{key.split('/')[-1]}"
            
            # Sauvegarder selon le format
            file_loader = FileLoader()
            if file_format.lower() == 'csv':
                success = file_loader.load_csv(df, str(temp_file), **kwargs)
            elif file_format.lower() == 'json':
                success = file_loader.load_json(df, str(temp_file), **kwargs)
            elif file_format.lower() == 'parquet':
                success = file_loader.load_parquet(df, str(temp_file), **kwargs)
            else:
                raise ValueError(f"Format non supporté: {file_format}")
            
            if not success:
                return False
            
            # Uploader vers S3
            extra_args = kwargs.get('s3_extra_args', {})
            self.s3_client.upload_file(
                str(temp_file),
                bucket,
                key,
                ExtraArgs=extra_args
            )
            
            # Nettoyer le fichier temporaire
            temp_file.unlink()
            
            self.logger.info(f"Chargement S3 réussi: {len(df)} lignes vers s3://{bucket}/{key}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement S3: {e}")
            return False

class MultiDestinationLoader(BaseLoader):
    """Chargeur pour plusieurs destinations simultanément"""
    
    def __init__(self):
        super().__init__()
        self.destinations = []
    
    def add_destination(self, loader: BaseLoader, method: str, **kwargs):
        """Ajouter une destination de chargement"""
        self.destinations.append({
            'loader': loader,
            'method': method,
            'kwargs': kwargs
        })
        self.logger.info(f"Destination ajoutée: {loader.__class__.__name__}.{method}")
    
    def load_all(self, df: pd.DataFrame, **kwargs) -> Dict[str, bool]:
        """Charger vers toutes les destinations"""
        results = {}
        
        try:
            self.logger.info(f"Chargement vers {len(self.destinations)} destinations")
            
            for i, dest in enumerate(self.destinations):
                dest_name = f"{dest['loader'].__class__.__name__}.{dest['method']}"
                
                try:
                    self.logger.info(f"Chargement destination {i+1}/{len(self.destinations)}: {dest_name}")
                    
                    loader = dest['loader']
                    method = dest['method']
                    dest_kwargs = {**dest['kwargs'], **kwargs}
                    
                    # Exécuter le chargement
                    load_func = getattr(loader, method)
                    success = load_func(df, **dest_kwargs)
                    
                    results[dest_name] = success
                    
                    if success:
                        self.logger.info(f"Destination {dest_name} chargée avec succès")
                    else:
                        self.logger.error(f"Échec du chargement pour {dest_name}")
                        
                except Exception as e:
                    self.logger.error(f"Erreur lors du chargement {dest_name}: {e}")
                    results[dest_name] = False
                    
                    if not kwargs.get('continue_on_error', True):
                        break
            
            success_count = sum(results.values())
            self.logger.info(f"Chargement terminé: {success_count}/{len(self.destinations)} destinations réussies")
            
            return results
            
        except Exception as e:
            self.logger.error(f"Erreur dans le chargement multi-destinations: {e}")
            return results

class LoaderFactory:
    """Factory pour créer les chargeurs appropriés"""
    
    @staticmethod
    def create_loader(destination_type: str) -> BaseLoader:
        """Créer un chargeur selon le type de destination"""
        loaders = {
            'file': FileLoader,
            'database': DatabaseLoader,
            'mongodb': MongoLoader,
            'api': APILoader,
            's3': S3Loader,
            'multi': MultiDestinationLoader
        }
        
        if destination_type not in loaders:
            raise ValueError(f"Type de chargeur non supporté: {destination_type}")
        
        return loaders[destination_type]()
