"""
Chargeurs de données PySpark pour différentes destinations incluant Azure et GCP
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import *
import requests
import json
from typing import Dict, List, Any, Optional, Union
import time
from pathlib import Path
from config import PySparkETLConfig
from logger import get_logger, log_dataframe_info, log_performance_stats

logger = get_logger("loaders")

class BaseLoader:
    """Classe de base pour tous les chargeurs PySpark"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.logger = logger
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode abstraite pour le chargement"""
        raise NotImplementedError("Cette méthode doit être implémentée par les sous-classes")

class FileLoader(BaseLoader):
    """Chargeur pour les fichiers locaux avec PySpark"""
    
    def load_csv(self, df: DataFrame, file_path: str, **kwargs) -> bool:
        """Charger des données vers un fichier CSV"""
        try:
            self.logger.info(f"Chargement vers CSV avec PySpark: {file_path}")
            
            # Créer le répertoire parent si nécessaire
            Path(file_path).parent.mkdir(parents=True, exist_ok=True)
            
            # Options par défaut
            options = {
                'header': kwargs.get('header', True),
                'encoding': kwargs.get('encoding', 'UTF-8'),
                'sep': kwargs.get('delimiter', ','),
                'quote': kwargs.get('quote', '"'),
                'escape': kwargs.get('escape', '"'),
                'timestampFormat': kwargs.get('timestampFormat', 'yyyy-MM-dd HH:mm:ss'),
                'dateFormat': kwargs.get('dateFormat', 'yyyy-MM-dd')
            }
            
            # Mode de sauvegarde
            mode = kwargs.get('mode', 'overwrite')  # overwrite, append, ignore, error
            
            # Optimisation du nombre de fichiers de sortie
            coalesce_partitions = kwargs.get('coalesce_partitions', 1)
            if coalesce_partitions > 0:
                df = df.coalesce(coalesce_partitions)
            
            # Écriture
            writer = df.write.mode(mode).options(**options)
            
            # Option pour conserver la structure des partitions
            if kwargs.get('partition_by'):
                writer = writer.partitionBy(*kwargs['partition_by'])
            
            writer.csv(file_path)
            
            self.logger.info(f"Chargement CSV réussi: {df.count()} lignes vers {file_path}")
            log_performance_stats(self.spark, df, "CSV_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement CSV: {e}")
            return False
    
    def load_json(self, df: DataFrame, file_path: str, **kwargs) -> bool:
        """Charger des données vers un fichier JSON"""
        try:
            self.logger.info(f"Chargement vers JSON avec PySpark: {file_path}")
            
            Path(file_path).parent.mkdir(parents=True, exist_ok=True)
            
            options = {
                'timestampFormat': kwargs.get('timestampFormat', 'yyyy-MM-dd HH:mm:ss'),
                'dateFormat': kwargs.get('dateFormat', 'yyyy-MM-dd')
            }
            
            mode = kwargs.get('mode', 'overwrite')
            coalesce_partitions = kwargs.get('coalesce_partitions', 1)
            
            if coalesce_partitions > 0:
                df = df.coalesce(coalesce_partitions)
            
            writer = df.write.mode(mode).options(**options)
            
            if kwargs.get('partition_by'):
                writer = writer.partitionBy(*kwargs['partition_by'])
            
            writer.json(file_path)
            
            self.logger.info(f"Chargement JSON réussi: {df.count()} lignes vers {file_path}")
            log_performance_stats(self.spark, df, "JSON_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement JSON: {e}")
            return False
    
    def load_parquet(self, df: DataFrame, file_path: str, **kwargs) -> bool:
        """Charger des données vers un fichier Parquet"""
        try:
            self.logger.info(f"Chargement vers Parquet avec PySpark: {file_path}")
            
            Path(file_path).parent.mkdir(parents=True, exist_ok=True)
            
            options = {
                'compression': kwargs.get('compression', 'snappy')  # snappy, gzip, lzo, brotli
            }
            
            mode = kwargs.get('mode', 'overwrite')
            
            writer = df.write.mode(mode).options(**options)
            
            # Partitioning par colonnes pour optimiser les requêtes
            if kwargs.get('partition_by'):
                writer = writer.partitionBy(*kwargs['partition_by'])
            
            writer.parquet(file_path)
            
            self.logger.info(f"Chargement Parquet réussi: {df.count()} lignes vers {file_path}")
            log_performance_stats(self.spark, df, "PARQUET_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Parquet: {e}")
            return False
    
    def load_delta(self, df: DataFrame, delta_path: str, **kwargs) -> bool:
        """Charger des données vers une table Delta Lake"""
        try:
            self.logger.info(f"Chargement vers Delta Lake: {delta_path}")
            
            if not PySparkETLConfig.DELTA_CONFIG['enabled']:
                raise ValueError("Delta Lake n'est pas activé dans la configuration")
            
            Path(delta_path).parent.mkdir(parents=True, exist_ok=True)
            
            mode = kwargs.get('mode', 'overwrite')  # overwrite, append
            
            writer = df.write.format("delta").mode(mode)
            
            # Options Delta spécifiques
            if kwargs.get('merge_schema', False):
                writer = writer.option("mergeSchema", "true")
            
            if kwargs.get('optimize_write', True):
                writer = writer.option("optimizeWrite", "true")
            
            if kwargs.get('auto_compact', True):
                writer = writer.option("autoCompact", "true")
            
            # Partitioning
            if kwargs.get('partition_by'):
                writer = writer.partitionBy(*kwargs['partition_by'])
            
            writer.save(delta_path)
            
            # Opérations Delta spécifiques
            if kwargs.get('optimize_table', False):
                self.spark.sql(f"OPTIMIZE delta.`{delta_path}`")
            
            if kwargs.get('vacuum_table', False):
                retention_hours = kwargs.get('vacuum_retention_hours', 168)  # 7 jours par défaut
                self.spark.sql(f"VACUUM delta.`{delta_path}` RETAIN {retention_hours} HOURS")
            
            self.logger.info(f"Chargement Delta réussi: {df.count()} lignes vers {delta_path}")
            log_performance_stats(self.spark, df, "DELTA_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Delta: {e}")
            return False
    
    def load_excel(self, df: DataFrame, file_path: str, **kwargs) -> bool:
        """Charger des données vers un fichier Excel (via pandas)"""
        try:
            self.logger.info(f"Chargement vers Excel (pandas): {file_path}")
            
            # Convertir en pandas pour Excel
            pandas_df = df.toPandas()
            
            Path(file_path).parent.mkdir(parents=True, exist_ok=True)
            
            excel_options = {
                'sheet_name': kwargs.get('sheet_name', 'Sheet1'),
                'index': kwargs.get('index', False),
                'header': kwargs.get('header', True),
                'engine': kwargs.get('engine', 'openpyxl')
            }
            
            pandas_df.to_excel(file_path, **excel_options)
            
            self.logger.info(f"Chargement Excel réussi: {df.count()} lignes vers {file_path}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Excel: {e}")
            return False
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode générique de chargement de fichier"""
        file_type = kwargs.get('file_type', 'csv').lower()
        
        if file_type == 'csv':
            return self.load_csv(df, destination, **kwargs)
        elif file_type == 'json':
            return self.load_json(df, destination, **kwargs)
        elif file_type == 'parquet':
            return self.load_parquet(df, destination, **kwargs)
        elif file_type == 'delta':
            return self.load_delta(df, destination, **kwargs)
        elif file_type in ['excel', 'xlsx', 'xls']:
            return self.load_excel(df, destination, **kwargs)
        else:
            raise ValueError(f"Type de fichier non supporté: {file_type}")

class DatabaseLoader(BaseLoader):
    """Chargeur pour les bases de données avec PySpark"""
    
    def load_to_sql(self, df: DataFrame, table_name: str, db_type: str = 'postgresql', **kwargs) -> bool:
        """Charger des données vers une base de données SQL"""
        try:
            self.logger.info(f"Chargement vers {db_type}, table: {table_name}")
            
            connection_url = PySparkETLConfig.get_db_connection_string(db_type)
            properties = PySparkETLConfig.get_db_properties(db_type)
            
            # Mode de sauvegarde
            mode = kwargs.get('mode', 'append')  # append, overwrite, ignore, error
            
            # Options d'optimisation pour de gros datasets
            batch_size = kwargs.get('batch_size', 10000)
            num_partitions = kwargs.get('num_partitions', self.spark.sparkContext.defaultParallelism)
            
            # Ajouter les options aux propriétés
            properties['batchsize'] = str(batch_size)
            properties['isolationLevel'] = kwargs.get('isolation_level', 'READ_COMMITTED')
            
            # Optimisation pour les gros datasets
            if num_partitions and df.rdd.getNumPartitions() != num_partitions:
                df = df.repartition(num_partitions)
            
            # Écriture avec optimisations
            writer = df.write.format("jdbc") \
                      .option("url", connection_url) \
                      .option("dbtable", table_name) \
                      .mode(mode)
            
            # Ajouter toutes les propriétés
            for key, value in properties.items():
                writer = writer.option(key, value)
            
            # Options supplémentaires
            if kwargs.get('create_table_options'):
                writer = writer.option("createTableOptions", kwargs['create_table_options'])
            
            if kwargs.get('create_table_column_types'):
                writer = writer.option("createTableColumnTypes", kwargs['create_table_column_types'])
            
            writer.save()
            
            self.logger.info(f"Chargement SQL réussi: {df.count()} lignes vers {table_name}")
            log_performance_stats(self.spark, df, f"SQL_LOAD_{db_type.upper()}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement SQL: {e}")
            return False
    
    def execute_sql(self, sql_statements: Union[str, List[str]], db_type: str = 'postgresql', **kwargs) -> bool:
        """Exécuter des requêtes SQL personnalisées"""
        try:
            self.logger.info(f"Exécution de requêtes SQL sur {db_type}")
            
            connection_url = PySparkETLConfig.get_db_connection_string(db_type)
            properties = PySparkETLConfig.get_db_properties(db_type)
            
            if isinstance(sql_statements, str):
                sql_statements = [sql_statements]
            
            # Utiliser JDBC pour exécuter les requêtes
            import jaydebeapi
            
            driver_class = properties.get('driver')
            conn = jaydebeapi.connect(
                driver_class,
                connection_url,
                [properties['user'], properties['password']]
            )
            
            cursor = conn.cursor()
            
            for sql in sql_statements:
                self.logger.info(f"Exécution: {sql[:100]}...")
                cursor.execute(sql)
            
            if kwargs.get('commit', True):
                conn.commit()
            
            cursor.close()
            conn.close()
            
            self.logger.info(f"Requêtes SQL exécutées avec succès")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'exécution SQL: {e}")
            return False
    
    def load_with_upsert(self, df: DataFrame, table_name: str, key_columns: List[str], 
                         db_type: str = 'postgresql', **kwargs) -> bool:
        """Charger avec upsert (insert or update)"""
        try:
            self.logger.info(f"Upsert vers {table_name} sur les clés: {key_columns}")
            
            if db_type == 'postgresql':
                return self._upsert_postgresql(df, table_name, key_columns, **kwargs)
            elif db_type == 'mysql':
                return self._upsert_mysql(df, table_name, key_columns, **kwargs)
            else:
                # Fallback: delete + insert
                return self._upsert_fallback(df, table_name, key_columns, db_type, **kwargs)
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'upsert: {e}")
            return False
    
    def _upsert_postgresql(self, df: DataFrame, table_name: str, key_columns: List[str], **kwargs) -> bool:
        """Upsert spécifique PostgreSQL avec ON CONFLICT"""
        # Implémentation simplifiée - dans un vrai projet, utiliser des techniques plus avancées
        temp_table = f"{table_name}_temp_{int(time.time())}"
        
        # Charger dans une table temporaire
        success = self.load_to_sql(df, temp_table, 'postgresql', mode='overwrite', **kwargs)
        if not success:
            return False
        
        # Construire la requête UPSERT
        key_condition = " AND ".join([f"target.{col} = source.{col}" for col in key_columns])
        update_columns = [col for col in df.columns if col not in key_columns]
        update_set = ", ".join([f"{col} = source.{col}" for col in update_columns])
        insert_columns = ", ".join(df.columns)
        insert_values = ", ".join([f"source.{col}" for col in df.columns])
        
        upsert_sql = f"""
        WITH source AS (SELECT * FROM {temp_table})
        INSERT INTO {table_name} ({insert_columns})
        SELECT {insert_values}
        FROM source
        WHERE NOT EXISTS (
            SELECT 1 FROM {table_name} target WHERE {key_condition}
        )
        UNION ALL
        UPDATE {table_name} 
        SET {update_set}
        FROM source
        WHERE {key_condition}
        """
        
        success = self.execute_sql([upsert_sql, f"DROP TABLE {temp_table}"], 'postgresql')
        return success
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode générique de chargement de base de données"""
        db_type = kwargs.get('db_type', 'postgresql')
        
        if kwargs.get('upsert', False):
            key_columns = kwargs.get('key_columns', ['id'])
            return self.load_with_upsert(df, destination, key_columns, db_type, **kwargs)
        else:
            return self.load_to_sql(df, destination, db_type, **kwargs)

class MongoLoader(BaseLoader):
    """Chargeur pour MongoDB avec PySpark"""
    
    def load_to_collection(self, df: DataFrame, collection_name: str, **kwargs) -> bool:
        """Charger des données vers une collection MongoDB"""
        try:
            self.logger.info(f"Chargement vers MongoDB, collection: {collection_name}")
            
            mongo_config = PySparkETLConfig.MONGODB_CONFIG
            uri = f"{mongo_config['connection_string']}{mongo_config['database']}.{collection_name}"
            
            mode = kwargs.get('mode', 'append')  # append, overwrite
            
            writer = df.write.format(mongo_config['spark_connector']) \
                      .option("uri", uri) \
                      .mode(mode)
            
            # Options spécifiques MongoDB
            if kwargs.get('batch_size'):
                writer = writer.option("maxBatchSize", kwargs['batch_size'])
            
            if kwargs.get('ordered_writes', False):
                writer = writer.option("ordered", "true")
            
            # Écriture avec optimisations
            writer.save()
            
            self.logger.info(f"Chargement MongoDB réussi: {df.count()} documents vers {collection_name}")
            log_performance_stats(self.spark, df, "MONGODB_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement MongoDB: {e}")
            return False
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode générique de chargement MongoDB"""
        return self.load_to_collection(df, destination, **kwargs)

class S3Loader(BaseLoader):
    """Chargeur pour Amazon S3 avec PySpark"""
    
    def load_to_s3(self, df: DataFrame, key: str, file_format: str = 'parquet', **kwargs) -> bool:
        """Charger des données vers S3"""
        try:
            bucket = PySparkETLConfig.AWS_CONFIG['s3_bucket']
            self.logger.info(f"Chargement vers S3: s3a://{bucket}/{key}")
            
            s3_path = f"s3a://{bucket}/{key}"
            
            mode = kwargs.get('mode', 'overwrite')
            
            # Utiliser le loader de fichier approprié selon le format
            if file_format.lower() == 'csv':
                return FileLoader(self.spark).load_csv(df, s3_path, mode=mode, **kwargs)
            elif file_format.lower() == 'json':
                return FileLoader(self.spark).load_json(df, s3_path, mode=mode, **kwargs)
            elif file_format.lower() == 'parquet':
                return FileLoader(self.spark).load_parquet(df, s3_path, mode=mode, **kwargs)
            elif file_format.lower() == 'delta':
                return FileLoader(self.spark).load_delta(df, s3_path, mode=mode, **kwargs)
            else:
                raise ValueError(f"Format S3 non supporté: {file_format}")
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement S3: {e}")
            return False
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode générique de chargement S3"""
        file_format = kwargs.get('file_format', 'parquet')
        return self.load_to_s3(df, destination, file_format, **kwargs)

class AzureLoader(BaseLoader):
    """Chargeur pour Microsoft Azure avec PySpark"""
    
    def load_to_adls(self, df: DataFrame, path: str, file_format: str = 'parquet', **kwargs) -> bool:
        """Charger vers Azure Data Lake Storage (ADLS)"""
        try:
            self.logger.info(f"Chargement vers Azure ADLS: {path}")
            
            # Configuration Azure ADLS Gen2
            storage_account = kwargs.get('storage_account') or PySparkETLConfig.AZURE_CONFIG.get('storage_account')
            container = kwargs.get('container', 'data')
            
            if not storage_account:
                raise ValueError("storage_account requis pour Azure ADLS")
            
            # Chemin ADLS complet
            adls_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/{path}"
            
            mode = kwargs.get('mode', 'overwrite')
            
            # Configuration de l'authentification Azure
            self._configure_azure_auth(storage_account, **kwargs)
            
            # Utiliser le loader de fichier approprié
            if file_format.lower() == 'csv':
                return FileLoader(self.spark).load_csv(df, adls_path, mode=mode, **kwargs)
            elif file_format.lower() == 'json':
                return FileLoader(self.spark).load_json(df, adls_path, mode=mode, **kwargs)
            elif file_format.lower() == 'parquet':
                return FileLoader(self.spark).load_parquet(df, adls_path, mode=mode, **kwargs)
            elif file_format.lower() == 'delta':
                return FileLoader(self.spark).load_delta(df, adls_path, mode=mode, **kwargs)
            else:
                raise ValueError(f"Format Azure non supporté: {file_format}")
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Azure ADLS: {e}")
            return False
    
    def load_to_blob(self, df: DataFrame, blob_path: str, file_format: str = 'parquet', **kwargs) -> bool:
        """Charger vers Azure Blob Storage"""
        try:
            self.logger.info(f"Chargement vers Azure Blob: {blob_path}")
            
            storage_account = kwargs.get('storage_account') or PySparkETLConfig.AZURE_CONFIG.get('storage_account')
            container = kwargs.get('container', 'data')
            
            if not storage_account:
                raise ValueError("storage_account requis pour Azure Blob")
            
            # Chemin Blob complet
            blob_full_path = f"wasbs://{container}@{storage_account}.blob.core.windows.net/{blob_path}"
            
            mode = kwargs.get('mode', 'overwrite')
            
            # Configuration de l'authentification Azure
            self._configure_azure_auth(storage_account, **kwargs)
            
            # Utiliser le loader de fichier approprié
            if file_format.lower() == 'csv':
                return FileLoader(self.spark).load_csv(df, blob_full_path, mode=mode, **kwargs)
            elif file_format.lower() == 'json':
                return FileLoader(self.spark).load_json(df, blob_full_path, mode=mode, **kwargs)
            elif file_format.lower() == 'parquet':
                return FileLoader(self.spark).load_parquet(df, blob_full_path, mode=mode, **kwargs)
            else:
                raise ValueError(f"Format Azure Blob non supporté: {file_format}")
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Azure Blob: {e}")
            return False
    
    def load_to_synapse(self, df: DataFrame, table_name: str, **kwargs) -> bool:
        """Charger vers Azure Synapse Analytics"""
        try:
            self.logger.info(f"Chargement vers Azure Synapse: {table_name}")
            
            # Configuration Synapse
            server = kwargs.get('synapse_server') or PySparkETLConfig.AZURE_CONFIG.get('synapse_server')
            database = kwargs.get('synapse_database') or PySparkETLConfig.AZURE_CONFIG.get('synapse_database')
            username = kwargs.get('synapse_username') or PySparkETLConfig.AZURE_CONFIG.get('synapse_username')
            password = kwargs.get('synapse_password') or PySparkETLConfig.AZURE_CONFIG.get('synapse_password')
            
            if not all([server, database, username, password]):
                raise ValueError("Configuration Synapse incomplète")
            
            # URL de connexion Synapse
            connection_url = f"jdbc:sqlserver://{server}.sql.azuresynapse.net:1433;database={database}"
            
            properties = {
                'user': username,
                'password': password,
                'driver': 'com.microsoft.sqlserver.jdbc.SQLServerDriver'
            }
            
            mode = kwargs.get('mode', 'append')
            
            # Options spécifiques Synapse
            batch_size = kwargs.get('batch_size', 100000)  # Plus gros pour Synapse
            properties['batchsize'] = str(batch_size)
            
            # Écriture vers Synapse
            df.write.format("jdbc") \
              .option("url", connection_url) \
              .option("dbtable", table_name) \
              .mode(mode) \
              .options(**properties) \
              .save()
            
            self.logger.info(f"Chargement Synapse réussi: {df.count()} lignes vers {table_name}")
            log_performance_stats(self.spark, df, "SYNAPSE_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Synapse: {e}")
            return False
    
    def _configure_azure_auth(self, storage_account: str, **kwargs):
        """Configurer l'authentification Azure"""
        auth_method = kwargs.get('auth_method', 'access_key')
        
        if auth_method == 'access_key':
            access_key = kwargs.get('access_key') or PySparkETLConfig.AZURE_CONFIG.get('access_key')
            if access_key:
                self.spark.conf.set(f"fs.azure.account.key.{storage_account}.dfs.core.windows.net", access_key)
                self.spark.conf.set(f"fs.azure.account.key.{storage_account}.blob.core.windows.net", access_key)
        
        elif auth_method == 'service_principal':
            client_id = kwargs.get('client_id') or PySparkETLConfig.AZURE_CONFIG.get('client_id')
            client_secret = kwargs.get('client_secret') or PySparkETLConfig.AZURE_CONFIG.get('client_secret')
            tenant_id = kwargs.get('tenant_id') or PySparkETLConfig.AZURE_CONFIG.get('tenant_id')
            
            if all([client_id, client_secret, tenant_id]):
                self.spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "OAuth")
                self.spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net", 
                                   "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
                self.spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net", client_id)
                self.spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net", client_secret)
                self.spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net", 
                                   f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode générique de chargement Azure"""
        azure_service = kwargs.get('azure_service', 'adls')
        file_format = kwargs.get('file_format', 'parquet')
        
        if azure_service == 'adls':
            return self.load_to_adls(df, destination, file_format, **kwargs)
        elif azure_service == 'blob':
            return self.load_to_blob(df, destination, file_format, **kwargs)
        elif azure_service == 'synapse':
            return self.load_to_synapse(df, destination, **kwargs)
        else:
            raise ValueError(f"Service Azure non supporté: {azure_service}")

class GCPLoader(BaseLoader):
    """Chargeur pour Google Cloud Platform avec PySpark"""
    
    def load_to_gcs(self, df: DataFrame, path: str, file_format: str = 'parquet', **kwargs) -> bool:
        """Charger vers Google Cloud Storage (GCS)"""
        try:
            self.logger.info(f"Chargement vers GCS: {path}")
            
            bucket = kwargs.get('bucket') or PySparkETLConfig.GCP_CONFIG.get('bucket')
            if not bucket:
                raise ValueError("bucket requis pour GCS")
            
            # Chemin GCS complet
            gcs_path = f"gs://{bucket}/{path}"
            
            mode = kwargs.get('mode', 'overwrite')
            
            # Configuration de l'authentification GCP
            self._configure_gcp_auth(**kwargs)
            
            # Utiliser le loader de fichier approprié
            if file_format.lower() == 'csv':
                return FileLoader(self.spark).load_csv(df, gcs_path, mode=mode, **kwargs)
            elif file_format.lower() == 'json':
                return FileLoader(self.spark).load_json(df, gcs_path, mode=mode, **kwargs)
            elif file_format.lower() == 'parquet':
                return FileLoader(self.spark).load_parquet(df, gcs_path, mode=mode, **kwargs)
            elif file_format.lower() == 'delta':
                return FileLoader(self.spark).load_delta(df, gcs_path, mode=mode, **kwargs)
            else:
                raise ValueError(f"Format GCS non supporté: {file_format}")
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement GCS: {e}")
            return False
    
    def load_to_bigquery(self, df: DataFrame, table_name: str, **kwargs) -> bool:
        """Charger vers Google BigQuery"""
        try:
            self.logger.info(f"Chargement vers BigQuery: {table_name}")
            
            project_id = kwargs.get('project_id') or PySparkETLConfig.GCP_CONFIG.get('project_id')
            dataset = kwargs.get('dataset') or PySparkETLConfig.GCP_CONFIG.get('dataset')
            
            if not all([project_id, dataset]):
                raise ValueError("project_id et dataset requis pour BigQuery")
            
            # Table complète BigQuery
            full_table_name = f"{project_id}.{dataset}.{table_name}"
            
            mode = kwargs.get('mode', 'append')
            
            # Configuration BigQuery
            self._configure_gcp_auth(**kwargs)
            
            # Options BigQuery
            options = {
                'table': full_table_name,
                'temporaryGcsBucket': kwargs.get('temp_bucket') or PySparkETLConfig.GCP_CONFIG.get('temp_bucket')
            }
            
            # Options de création de table
            if kwargs.get('create_disposition'):
                options['createDisposition'] = kwargs['create_disposition']
            
            if kwargs.get('write_disposition'):
                options['writeDisposition'] = kwargs['write_disposition']
            
            # Partitioning BigQuery
            if kwargs.get('partition_field'):
                options['partitionField'] = kwargs['partition_field']
                options['partitionType'] = kwargs.get('partition_type', 'DAY')
            
            # Clustering BigQuery
            if kwargs.get('clustering_fields'):
                options['clusteredFields'] = ','.join(kwargs['clustering_fields'])
            
            # Écriture vers BigQuery
            df.write.format("bigquery") \
              .mode(mode) \
              .options(**options) \
              .save()
            
            self.logger.info(f"Chargement BigQuery réussi: {df.count()} lignes vers {full_table_name}")
            log_performance_stats(self.spark, df, "BIGQUERY_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement BigQuery: {e}")
            return False
    
    def load_to_datastore(self, df: DataFrame, kind: str, **kwargs) -> bool:
        """Charger vers Google Cloud Datastore"""
        try:
            self.logger.info(f"Chargement vers Datastore kind: {kind}")
            
            project_id = kwargs.get('project_id') or PySparkETLConfig.GCP_CONFIG.get('project_id')
            if not project_id:
                raise ValueError("project_id requis pour Datastore")
            
            # Configuration Datastore
            self._configure_gcp_auth(**kwargs)
            
            # Convertir en format Datastore (via pandas puis API)
            pandas_df = df.toPandas()
            
            # Utiliser la bibliothèque Google Cloud Datastore
            from google.cloud import datastore
            
            client = datastore.Client(project=project_id)
            
            batch_size = kwargs.get('batch_size', 500)  # Limite Datastore
            total_rows = len(pandas_df)
            
            for i in range(0, total_rows, batch_size):
                batch_df = pandas_df.iloc[i:i+batch_size]
                
                with client.transaction():
                    for _, row in batch_df.iterrows():
                        key = client.key(kind)
                        entity = datastore.Entity(key=key)
                        
                        # Convertir la ligne en entité Datastore
                        for col_name, value in row.items():
                            if pd.notna(value):  # Ignorer les valeurs nulles
                                entity[col_name] = value
                        
                        client.put(entity)
                
                self.logger.info(f"Batch {i//batch_size + 1} chargé vers Datastore")
            
            self.logger.info(f"Chargement Datastore réussi: {total_rows} entités vers {kind}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Datastore: {e}")
            return False
    
    def _configure_gcp_auth(self, **kwargs):
        """Configurer l'authentification GCP"""
        auth_method = kwargs.get('auth_method', 'service_account')
        
        if auth_method == 'service_account':
            service_account_key = kwargs.get('service_account_key') or PySparkETLConfig.GCP_CONFIG.get('service_account_key')
            if service_account_key:
                self.spark.conf.set("google.cloud.auth.service.account.json.keyfile", service_account_key)
        
        elif auth_method == 'application_default':
            # Utilise les credentials par défaut de l'environnement
            pass
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode générique de chargement GCP"""
        gcp_service = kwargs.get('gcp_service', 'gcs')
        
        if gcp_service == 'gcs':
            file_format = kwargs.get('file_format', 'parquet')
            return self.load_to_gcs(df, destination, file_format, **kwargs)
        elif gcp_service == 'bigquery':
            return self.load_to_bigquery(df, destination, **kwargs)
        elif gcp_service == 'datastore':
            return self.load_to_datastore(df, destination, **kwargs)
        else:
            raise ValueError(f"Service GCP non supporté: {gcp_service}")

class ApiLoader(BaseLoader):
    """Chargeur pour les APIs REST avec PySpark"""
    
    def load_to_api(self, df: DataFrame, endpoint: str, **kwargs) -> bool:
        """Charger des données vers une API REST"""
        try:
            self.logger.info(f"Chargement vers API: {endpoint}")
            
            method = kwargs.get('method', 'POST')
            headers = kwargs.get('headers', {'Content-Type': 'application/json'})
            batch_size = kwargs.get('batch_size', 100)
            continue_on_error = kwargs.get('continue_on_error', True)
            
            # Convertir le DataFrame en liste de dictionnaires
            records = [row.asDict() for row in df.collect()]
            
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
                    response = requests.request(
                        method=method,
                        url=endpoint,
                        json=payload,
                        headers=headers,
                        timeout=PySparkETLConfig.API_CONFIGS['timeout']
                    )
                    
                    response.raise_for_status()
                    success_count += len(batch)
                    
                    self.logger.info(f"Lot {i//batch_size + 1} envoyé avec succès ({len(batch)} enregistrements)")
                    
                    # Respect du rate limiting
                    if PySparkETLConfig.API_CONFIGS['rate_limit'] > 0:
                        time.sleep(1 / PySparkETLConfig.API_CONFIGS['rate_limit'])
                    
                except Exception as e:
                    error_count += len(batch)
                    self.logger.error(f"Erreur lors de l'envoi du lot {i//batch_size + 1}: {e}")
                    
                    if not continue_on_error:
                        raise
            
            self.logger.info(f"Chargement API terminé: {success_count} réussis, {error_count} erreurs")
            return error_count == 0
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement API: {e}")
            return False
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode générique de chargement API"""
        return self.load_to_api(df, destination, **kwargs)

class StreamingLoader(BaseLoader):
    """Chargeur pour les données en streaming avec PySpark Structured Streaming"""
    
    def load_to_streaming_sink(self, streaming_df: DataFrame, sink_type: str, **kwargs):
        """Charger un stream vers différents sinks"""
        try:
            self.logger.info(f"Configuration du streaming sink: {sink_type}")
            
            output_mode = kwargs.get('output_mode', 'append')  # append, complete, update
            trigger = kwargs.get('trigger', {'processingTime': '10 seconds'})
            
            writer = streaming_df.writeStream \
                .outputMode(output_mode) \
                .trigger(**trigger)
            
            if sink_type == 'console':
                # Pour debug et développement
                writer = writer.format("console") \
                    .option("truncate", kwargs.get('truncate', False)) \
                    .option("numRows", kwargs.get('num_rows', 20))
            
            elif sink_type == 'file':
                # Sink vers fichiers (Parquet, JSON, etc.)
                file_format = kwargs.get('file_format', 'parquet')
                output_path = kwargs.get('output_path')
                
                writer = writer.format(file_format) \
                    .option("path", output_path) \
                    .option("checkpointLocation", kwargs.get('checkpoint_location'))
                
                if kwargs.get('partition_by'):
                    writer = writer.partitionBy(*kwargs['partition_by'])
            
            elif sink_type == 'kafka':
                # Sink vers Kafka
                bootstrap_servers = kwargs.get('bootstrap_servers', 'localhost:9092')
                topic = kwargs.get('topic')
                
                writer = writer.format("kafka") \
                    .option("kafka.bootstrap.servers", bootstrap_servers) \
                    .option("topic", topic) \
                    .option("checkpointLocation", kwargs.get('checkpoint_location'))
            
            elif sink_type == 'delta':
                # Sink vers Delta Lake
                output_path = kwargs.get('output_path')
                
                writer = writer.format("delta") \
                    .option("path", output_path) \
                    .option("checkpointLocation", kwargs.get('checkpoint_location'))
            
            elif sink_type == 'memory':
                # Sink en mémoire pour tests
                query_name = kwargs.get('query_name', 'memory_sink')
                writer = writer.format("memory").queryName(query_name)
            
            # Démarrer le streaming
            query = writer.start()
            
            if kwargs.get('await_termination', False):
                query.awaitTermination()
            
            self.logger.info(f"Streaming sink {sink_type} démarré avec succès")
            return query
            
        except Exception as e:
            self.logger.error(f"Erreur lors du streaming sink: {e}")
            raise
    
    def load(self, df: DataFrame, destination: str, **kwargs):
        """Méthode générique de chargement streaming"""
        sink_type = kwargs.get('sink_type', 'console')
        return self.load_to_streaming_sink(df, sink_type, **kwargs)

class SnowflakeLoader(BaseLoader):
    """Chargeur pour Snowflake avec PySpark"""
    
    def load_to_snowflake(self, df: DataFrame, table_name: str, **kwargs) -> bool:
        """Charger des données vers Snowflake"""
        try:
            self.logger.info(f"Chargement vers Snowflake, table: {table_name}")
            
            # Configuration Snowflake
            snowflake_config = PySparkETLConfig.SNOWFLAKE_CONFIG
            
            # Options de connexion
            sf_options = {
                "sfUrl": f"https://{snowflake_config['account']}.snowflakecomputing.com",
                "sfUser": snowflake_config['user'],
                "sfPassword": snowflake_config['password'],
                "sfDatabase": snowflake_config['database'],
                "sfSchema": snowflake_config['schema'],
                "sfWarehouse": snowflake_config['warehouse'],
                "dbtable": table_name
            }
            
            # Role optionnel
            if snowflake_config.get('role'):
                sf_options["sfRole"] = snowflake_config['role']
            
            # Authentification par clé privée si configurée
            if snowflake_config.get('private_key_path'):
                sf_options["pem_private_key"] = snowflake_config['private_key_path']
                if snowflake_config.get('private_key_passphrase'):
                    sf_options["private_key_passphrase"] = snowflake_config['private_key_passphrase']
            
            # Mode de sauvegarde
            mode = kwargs.get('mode', 'append')  # append, overwrite, ignore, error
            
            # Options de performance Snowflake
            sf_options.update({
                "sfCompress": "on",
                "autopushdown": "on",
                "purge": "on",
                "truncate_table": "off" if mode == 'append' else "on"
            })
            
            # Options spécifiques Snowflake
            if kwargs.get('pre_actions'):
                sf_options["preactions"] = kwargs['pre_actions']
            
            if kwargs.get('post_actions'):
                sf_options["postactions"] = kwargs['post_actions']
            
            # Streaming/Batch size pour de gros datasets
            if kwargs.get('streaming', True):
                sf_options["streaming_stage"] = "true"
                sf_options["streaming_file_prefix"] = kwargs.get('file_prefix', 'spark_')
            
            # Override avec paramètres personnalisés
            sf_options.update(kwargs.get('snowflake_options', {}))
            
            # Écriture vers Snowflake
            df.write \
              .format("net.snowflake.spark.snowflake") \
              .options(**sf_options) \
              .mode(mode) \
              .save()
            
            self.logger.info(f"Chargement Snowflake réussi: {df.count()} lignes vers {table_name}")
            log_performance_stats(self.spark, df, "SNOWFLAKE_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Snowflake: {e}")
            return False
    
    def load_snowflake_with_merge(self, df: DataFrame, table_name: str, 
                                 merge_keys: List[str], **kwargs) -> bool:
        """Charger avec MERGE (upsert) dans Snowflake"""
        try:
            self.logger.info(f"Chargement MERGE vers Snowflake: {table_name}")
            
            # Créer une table temporaire
            temp_table = f"{table_name}_temp_{int(time.time())}"
            
            # Charger d'abord dans la table temporaire
            success = self.load_to_snowflake(df, temp_table, mode='overwrite', **kwargs)
            if not success:
                return False
            
            # Construire la requête MERGE
            schema = kwargs.get('schema', PySparkETLConfig.SNOWFLAKE_CONFIG['schema'])
            database = kwargs.get('database', PySparkETLConfig.SNOWFLAKE_CONFIG['database'])
            
            target_table = f"{database}.{schema}.{table_name}"
            source_table = f"{database}.{schema}.{temp_table}"
            
            # Conditions de jointure
            join_conditions = " AND ".join([f"target.{key} = source.{key}" for key in merge_keys])
            
            # Colonnes à mettre à jour (toutes sauf les clés)
            update_columns = [col for col in df.columns if col not in merge_keys]
            update_set = ", ".join([f"{col} = source.{col}" for col in update_columns])
            
            # Colonnes pour l'insertion
            insert_columns = ", ".join(df.columns)
            insert_values = ", ".join([f"source.{col}" for col in df.columns])
            
            merge_sql = f"""
            MERGE INTO {target_table} AS target
            USING {source_table} AS source
            ON {join_conditions}
            WHEN MATCHED THEN
                UPDATE SET {update_set}
            WHEN NOT MATCHED THEN
                INSERT ({insert_columns})
                VALUES ({insert_values})
            """
            
            # Exécuter le MERGE via SQL
            self.spark.sql(merge_sql)
            
            # Nettoyer la table temporaire
            self.spark.sql(f"DROP TABLE {source_table}")
            
            self.logger.info(f"MERGE Snowflake réussi pour {table_name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du MERGE Snowflake: {e}")
            return False
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode générique de chargement Snowflake"""
        if kwargs.get('merge', False):
            merge_keys = kwargs.get('merge_keys', ['id'])
            return self.load_snowflake_with_merge(df, destination, merge_keys, **kwargs)
        else:
            return self.load_to_snowflake(df, destination, **kwargs)

class DatabricksLoader(BaseLoader):
    """Chargeur pour Databricks avec PySpark"""
    
    def load_to_unity_catalog(self, df: DataFrame, table_path: str, **kwargs) -> bool:
        """Charger vers Unity Catalog"""
        try:
            self.logger.info(f"Chargement vers Unity Catalog: {table_path}")
            
            # Vérifier le format du chemin (catalog.schema.table)
            if table_path.count('.') != 2:
                raise ValueError("Le chemin de table doit être au format: catalog.schema.table")
            
            mode = kwargs.get('mode', 'append')
            
            # Options Unity Catalog
            writer = df.write.mode(mode)
            
            # Options de partitioning
            if kwargs.get('partition_by'):
                writer = writer.partitionBy(*kwargs['partition_by'])
            
            # Options Delta spécifiques
            if kwargs.get('optimize_write', True):
                writer = writer.option("optimizeWrite", "true")
            
            if kwargs.get('auto_compact', True):
                writer = writer.option("autoCompact", "true")
            
            # Écriture vers Unity Catalog
            writer.saveAsTable(table_path)
            
            self.logger.info(f"Chargement Unity Catalog réussi: {df.count()} lignes vers {table_path}")
            log_performance_stats(self.spark, df, "UNITY_CATALOG_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Unity Catalog: {e}")
            return False
    
    def load_to_delta_table(self, df: DataFrame, delta_path: str, **kwargs) -> bool:
        """Charger vers une table Delta sur Databricks"""
        try:
            self.logger.info(f"Chargement vers Delta Table: {delta_path}")
            
            mode = kwargs.get('mode', 'append')
            
            # Writer Delta avec optimisations Databricks
            writer = df.write.format("delta").mode(mode)
            
            # Options Delta spécifiques
            if kwargs.get('merge_schema', False):
                writer = writer.option("mergeSchema", "true")
            
            if kwargs.get('optimize_write', True):
                writer = writer.option("optimizeWrite", "true")
            
            if kwargs.get('auto_compact', True):
                writer = writer.option("autoCompact", "true")
            
            # Partitioning
            if kwargs.get('partition_by'):
                writer = writer.partitionBy(*kwargs['partition_by'])
            
            # Z-Ordering pour optimiser les requêtes
            if kwargs.get('z_order_by'):
                writer = writer.option("dataSkippingNumIndexedCols", len(kwargs['z_order_by']))
            
            writer.save(delta_path)
            
            # Post-traitement Delta
            if kwargs.get('optimize_table', False):
                if kwargs.get('z_order_by'):
                    z_order_cols = ", ".join(kwargs['z_order_by'])
                    self.spark.sql(f"OPTIMIZE delta.`{delta_path}` ZORDER BY ({z_order_cols})")
                else:
                    self.spark.sql(f"OPTIMIZE delta.`{delta_path}`")
            
            if kwargs.get('vacuum_table', False):
                retention_hours = kwargs.get('vacuum_retention_hours', 168)
                self.spark.sql(f"VACUUM delta.`{delta_path}` RETAIN {retention_hours} HOURS")
            
            self.logger.info(f"Chargement Delta Databricks réussi: {df.count()} lignes vers {delta_path}")
            log_performance_stats(self.spark, df, "DATABRICKS_DELTA_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Delta Databricks: {e}")
            return False
    
    def load_with_delta_merge(self, df: DataFrame, target_table: str, 
                             merge_condition: str, **kwargs) -> bool:
        """Chargement avec MERGE Delta Lake"""
        try:
            self.logger.info(f"MERGE Delta vers: {target_table}")
            
            from delta.tables import DeltaTable
            
            # Créer une vue temporaire pour les nouvelles données
            temp_view = f"temp_merge_view_{int(time.time())}"
            df.createOrReplaceTempView(temp_view)
            
            # Récupérer la Delta Table
            if '.' in target_table and target_table.count('.') == 2:
                # Unity Catalog table
                delta_table = DeltaTable.forName(self.spark, target_table)
            else:
                # Path-based table
                delta_table = DeltaTable.forPath(self.spark, target_table)
            
            # Construire l'opération MERGE
            merge_builder = delta_table.alias("target") \
                .merge(df.alias("source"), merge_condition)
            
            # Actions lors de la correspondance
            if kwargs.get('when_matched_update', True):
                update_set = kwargs.get('update_set', {col: f"source.{col}" for col in df.columns})
                merge_builder = merge_builder.whenMatchedUpdate(set=update_set)
            
            if kwargs.get('when_matched_delete'):
                delete_condition = kwargs['when_matched_delete']
                merge_builder = merge_builder.whenMatchedDelete(condition=delete_condition)
            
            # Actions lors de non-correspondance
            if kwargs.get('when_not_matched_insert', True):
                insert_values = kwargs.get('insert_values', {col: f"source.{col}" for col in df.columns})
                merge_builder = merge_builder.whenNotMatched().insertAll()
            
            # Exécuter le MERGE
            merge_builder.execute()
            
            # Nettoyer la vue temporaire
            self.spark.catalog.dropTempView(temp_view)
            
            self.logger.info(f"MERGE Delta réussi pour {target_table}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du MERGE Delta: {e}")
            return False
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode générique de chargement Databricks"""
        load_type = kwargs.get('load_type', 'delta_table')
        
        if load_type == 'unity_catalog':
            return self.load_to_unity_catalog(df, destination, **kwargs)
        elif load_type == 'delta_merge':
            merge_condition = kwargs.get('merge_condition')
            if not merge_condition:
                raise ValueError("merge_condition requis pour delta_merge")
            return self.load_with_delta_merge(df, destination, merge_condition, **kwargs)
        else:  # delta_table par défaut
            return self.load_to_delta_table(df, destination, **kwargs)

class IcebergLoader(BaseLoader):
    """Chargeur pour Apache Iceberg avec PySpark"""
    
    def load_to_iceberg_table(self, df: DataFrame, table_name: str, **kwargs) -> bool:
        """Charger vers une table Iceberg"""
        try:
            self.logger.info(f"Chargement vers table Iceberg: {table_name}")
            
            # Préfixer avec le catalog si nécessaire
            if not table_name.startswith('iceberg.'):
                table_name = f"iceberg.{table_name}"
            
            mode = kwargs.get('mode', 'append')
            
            # Writer Iceberg
            writer = df.write.format("iceberg").mode(mode)
            
            # Options Iceberg spécifiques
            if kwargs.get('partition_spec'):
                # Partitioning Iceberg avancé
                partition_spec = kwargs['partition_spec']
                for partition in partition_spec:
                    writer = writer.option(f"partition-spec.{partition['name']}", partition['expr'])
            
            # Table properties
            if kwargs.get('table_properties'):
                for key, value in kwargs['table_properties'].items():
                    writer = writer.option(f"table-property.{key}", value)
            
            # Écriture vers Iceberg
            writer.saveAsTable(table_name)
            
            self.logger.info(f"Chargement Iceberg réussi: {df.count()} lignes vers {table_name}")
            log_performance_stats(self.spark, df, "ICEBERG_LOAD")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors du chargement Iceberg: {e}")
            return False
    
    def create_iceberg_table(self, df: DataFrame, table_name: str, **kwargs) -> bool:
        """Créer une nouvelle table Iceberg avec schéma"""
        try:
            self.logger.info(f"Création table Iceberg: {table_name}")
            
            if not table_name.startswith('iceberg.'):
                table_name = f"iceberg.{table_name}"
            
            # Construire le DDL CREATE TABLE
            columns_ddl = []
            for field in df.schema.fields:
                col_type = self._spark_to_iceberg_type(field.dataType)
                nullable = "" if field.nullable else "NOT NULL"
                columns_ddl.append(f"{field.name} {col_type} {nullable}".strip())
            
            columns_str = ",\n  ".join(columns_ddl)
            
            # Partitioning
            partition_clause = ""
            if kwargs.get('partition_by'):
                partition_cols = ", ".join(kwargs['partition_by'])
                partition_clause = f"PARTITIONED BY ({partition_cols})"
            
            # Table properties
            properties_clause = ""
            if kwargs.get('table_properties'):
                props = [f"'{k}' = '{v}'" for k, v in kwargs['table_properties'].items()]
                properties_clause = f"TBLPROPERTIES ({', '.join(props)})"
            
            create_sql = f"""
            CREATE TABLE {table_name} (
              {columns_str}
            ) USING iceberg
            {partition_clause}
            {properties_clause}
            """
            
            # Exécuter la création
            self.spark.sql(create_sql)
            
            # Charger les données si mode n'est pas 'create_only'
            if kwargs.get('mode', 'create_and_load') != 'create_only':
                success = self.load_to_iceberg_table(df, table_name, mode='append', **kwargs)
                return success
            
            self.logger.info(f"Table Iceberg créée: {table_name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la création table Iceberg: {e}")
            return False
    
    def _spark_to_iceberg_type(self, spark_type) -> str:
        """Convertir les types Spark vers Iceberg"""
        from pyspark.sql.types import *
        
        type_mapping = {
            StringType(): "string",
            IntegerType(): "int",
            LongType(): "long",
            FloatType(): "float",
            DoubleType(): "double",
            BooleanType(): "boolean",
            DateType(): "date",
            TimestampType(): "timestamp",
            BinaryType(): "binary"
        }
        
        for spark_t, iceberg_t in type_mapping.items():
            if isinstance(spark_type, type(spark_t)):
                return iceberg_t
        
        # Types complexes
        if isinstance(spark_type, DecimalType):
            return f"decimal({spark_type.precision},{spark_type.scale})"
        elif isinstance(spark_type, ArrayType):
            element_type = self._spark_to_iceberg_type(spark_type.elementType)
            return f"array<{element_type}>"
        elif isinstance(spark_type, MapType):
            key_type = self._spark_to_iceberg_type(spark_type.keyType)
            value_type = self._spark_to_iceberg_type(spark_type.valueType)
            return f"map<{key_type},{value_type}>"
        elif isinstance(spark_type, StructType):
            fields = []
            for field in spark_type.fields:
                field_type = self._spark_to_iceberg_type(field.dataType)
                fields.append(f"{field.name}: {field_type}")
            return f"struct<{', '.join(fields)}>"
        
        return "string"  # Fallback
    
    def perform_iceberg_maintenance(self, table_name: str, **kwargs) -> bool:
        """Effectuer la maintenance Iceberg (expire snapshots, etc.)"""
        try:
            self.logger.info(f"Maintenance Iceberg pour: {table_name}")
            
            if not table_name.startswith('iceberg.'):
                table_name = f"iceberg.{table_name}"
            
            maintenance_ops = []
            
            # Expire old snapshots
            if kwargs.get('expire_snapshots', True):
                retention_days = kwargs.get('snapshot_retention_days', 7)
                expire_sql = f"""
                CALL iceberg.system.expire_snapshots(
                    table => '{table_name}',
                    older_than => TIMESTAMP '{datetime.now() - timedelta(days=retention_days)}'
                )
                """
                self.spark.sql(expire_sql)
                maintenance_ops.append("expire_snapshots")
            
            # Remove orphan files
            if kwargs.get('remove_orphan_files', True):
                orphan_sql = f"""
                CALL iceberg.system.remove_orphan_files(
                    table => '{table_name}'
                )
                """
                self.spark.sql(orphan_sql)
                maintenance_ops.append("remove_orphan_files")
            
            # Rewrite data files (compaction)
            if kwargs.get('rewrite_data_files', False):
                rewrite_sql = f"""
                CALL iceberg.system.rewrite_data_files(
                    table => '{table_name}'
                )
                """
                self.spark.sql(rewrite_sql)
                maintenance_ops.append("rewrite_data_files")
            
            self.logger.info(f"Maintenance Iceberg terminée: {', '.join(maintenance_ops)}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la maintenance Iceberg: {e}")
            return False
    
    def load(self, df: DataFrame, destination: str, **kwargs) -> bool:
        """Méthode générique de chargement Iceberg"""
        load_type = kwargs.get('load_type', 'table')
        
        if load_type == 'create_table':
            return self.create_iceberg_table(df, destination, **kwargs)
        elif load_type == 'maintenance':
            return self.perform_iceberg_maintenance(destination, **kwargs)
        else:  # table par défaut
            return self.load_to_iceberg_table(df, destination, **kwargs)

class LoaderFactory:
    """Factory pour créer les chargeurs appropriés"""
    
    @staticmethod
    def create_loader(destination_type: str, spark: SparkSession) -> BaseLoader:
        """Créer un chargeur selon le type de destination"""
        loaders = {
            'file': FileLoader,
            'database': DatabaseLoader,
            'mongodb': MongoLoader,
            's3': S3Loader,
            'azure': AzureLoader,
            'gcp': GCPLoader,
            'api': ApiLoader,
            'streaming': StreamingLoader,
            'snowflake': SnowflakeLoader,
            'databricks': DatabricksLoader,
            'iceberg': IcebergLoader
        }
        
        if destination_type not in loaders:
            raise ValueError(f"Type de chargeur non supporté: {destination_type}")
        
        return loaders[destination_type](spark)
