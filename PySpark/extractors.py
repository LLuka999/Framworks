"""
Extracteurs de données PySpark pour différentes sources
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import *
from pyspark.sql.functions import *
import requests
import json
from typing import Dict, List, Any, Optional, Union
import boto3
from pathlib import Path
import time
from config import PySparkETLConfig
from logger import get_logger, log_dataframe_info, log_performance_stats

logger = get_logger("extractors")

class BaseExtractor:
    """Classe de base pour tous les extracteurs PySpark"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.logger = logger
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode abstraite pour l'extraction"""
        raise NotImplementedError("Cette méthode doit être implémentée par les sous-classes")

class FileExtractor(BaseExtractor):
    """Extracteur pour les fichiers locaux avec PySpark"""
    
    def extract_csv(self, file_path: str, **kwargs) -> DataFrame:
        """Extraire des données depuis un fichier CSV"""
        try:
            self.logger.info(f"Extraction du fichier CSV avec PySpark: {file_path}")
            
            # Options par défaut optimisées pour PySpark
            options = {
                'header': kwargs.get('header', True),
                'inferSchema': kwargs.get('inferSchema', True),
                'encoding': kwargs.get('encoding', 'UTF-8'),
                'sep': kwargs.get('delimiter', ','),
                'quote': kwargs.get('quote', '"'),
                'escape': kwargs.get('escape', '"'),
                'multiLine': kwargs.get('multiLine', True),
                'timestampFormat': kwargs.get('timestampFormat', 'yyyy-MM-dd HH:mm:ss'),
                'dateFormat': kwargs.get('dateFormat', 'yyyy-MM-dd')
            }
            
            df = self.spark.read.options(**options).csv(file_path)
            
            # Optimisation automatique des partitions
            if kwargs.get('auto_repartition', True):
                optimal_partitions = max(1, min(df.rdd.getNumPartitions(), self.spark.sparkContext.defaultParallelism * 2))
                if df.rdd.getNumPartitions() != optimal_partitions:
                    df = df.repartition(optimal_partitions)
            
            log_dataframe_info(df, f"CSV Extract: {Path(file_path).name}")
            log_performance_stats(self.spark, df, "CSV_EXTRACT")
            
            self.logger.info(f"Extraction CSV réussie: {df.count()} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction CSV: {e}")
            raise
    
    def extract_json(self, file_path: str, **kwargs) -> DataFrame:
        """Extraire des données depuis un fichier JSON"""
        try:
            self.logger.info(f"Extraction du fichier JSON avec PySpark: {file_path}")
            
            options = {
                'multiLine': kwargs.get('multiLine', True),
                'allowComments': kwargs.get('allowComments', True),
                'allowUnquotedFieldNames': kwargs.get('allowUnquotedFieldNames', True),
                'timestampFormat': kwargs.get('timestampFormat', 'yyyy-MM-dd HH:mm:ss'),
                'dateFormat': kwargs.get('dateFormat', 'yyyy-MM-dd')
            }
            
            df = self.spark.read.options(**options).json(file_path)
            
            # Gestion des données JSON imbriquées
            if kwargs.get('flatten', False):
                df = self._flatten_json_df(df)
            
            log_dataframe_info(df, f"JSON Extract: {Path(file_path).name}")
            self.logger.info(f"Extraction JSON réussie: {df.count()} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction JSON: {e}")
            raise
    
    def extract_parquet(self, file_path: str, **kwargs) -> DataFrame:
        """Extraire des données depuis un fichier Parquet"""
        try:
            self.logger.info(f"Extraction du fichier Parquet avec PySpark: {file_path}")
            
            df = self.spark.read.parquet(file_path)
            
            # Les fichiers Parquet sont déjà optimisés
            log_dataframe_info(df, f"Parquet Extract: {Path(file_path).name}")
            self.logger.info(f"Extraction Parquet réussie: {df.count()} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Parquet: {e}")
            raise
    
    def extract_delta(self, delta_path: str, **kwargs) -> DataFrame:
        """Extraire des données depuis une table Delta Lake"""
        try:
            self.logger.info(f"Extraction de la table Delta: {delta_path}")
            
            if not PySparkETLConfig.DELTA_CONFIG['enabled']:
                raise ValueError("Delta Lake n'est pas activé dans la configuration")
            
            # Options Delta
            version = kwargs.get('version')
            timestamp = kwargs.get('timestamp')
            
            if version is not None:
                df = self.spark.read.option("versionAsOf", version).format("delta").load(delta_path)
                self.logger.info(f"Lecture Delta version {version}")
            elif timestamp is not None:
                df = self.spark.read.option("timestampAsOf", timestamp).format("delta").load(delta_path)
                self.logger.info(f"Lecture Delta timestamp {timestamp}")
            else:
                df = self.spark.read.format("delta").load(delta_path)
            
            log_dataframe_info(df, f"Delta Extract: {Path(delta_path).name}")
            self.logger.info(f"Extraction Delta réussie: {df.count()} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Delta: {e}")
            raise
    
    def extract_excel(self, file_path: str, **kwargs) -> DataFrame:
        """Extraire des données depuis un fichier Excel (via pandas et conversion)"""
        try:
            self.logger.info(f"Extraction du fichier Excel avec pandas->PySpark: {file_path}")
            
            import pandas as pd
            
            # Options pandas
            pandas_options = {
                'sheet_name': kwargs.get('sheet_name', 0),
                'header': kwargs.get('header', 0),
                'dtype': kwargs.get('dtype', None),
                'engine': kwargs.get('engine', 'openpyxl')
            }
            
            # Lire avec pandas
            pdf = pd.read_excel(file_path, **pandas_options)
            
            # Convertir en DataFrame PySpark
            df = self.spark.createDataFrame(pdf)
            
            log_dataframe_info(df, f"Excel Extract: {Path(file_path).name}")
            self.logger.info(f"Extraction Excel réussie: {df.count()} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Excel: {e}")
            raise
    
    def _flatten_json_df(self, df: DataFrame) -> DataFrame:
        """Aplatir un DataFrame JSON imbriqué"""
        try:
            from pyspark.sql.functions import col
            
            # Identifier les colonnes de type struct
            struct_cols = [field.name for field in df.schema.fields if isinstance(field.dataType, StructType)]
            
            if not struct_cols:
                return df
            
            # Aplatir les colonnes struct
            flattened_cols = []
            for col_name in df.columns:
                if col_name in struct_cols:
                    # Extraire les champs du struct
                    struct_fields = df.schema[col_name].dataType.fields
                    for field in struct_fields:
                        flattened_cols.append(col(f"{col_name}.{field.name}").alias(f"{col_name}_{field.name}"))
                else:
                    flattened_cols.append(col(col_name))
            
            return df.select(*flattened_cols)
            
        except Exception as e:
            self.logger.warning(f"Erreur lors de l'aplatissement JSON: {e}")
            return df
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction de fichier"""
        file_type = kwargs.get('file_type', 'csv').lower()
        
        if file_type == 'csv':
            return self.extract_csv(source, **kwargs)
        elif file_type == 'json':
            return self.extract_json(source, **kwargs)
        elif file_type == 'parquet':
            return self.extract_parquet(source, **kwargs)
        elif file_type == 'delta':
            return self.extract_delta(source, **kwargs)
        elif file_type in ['excel', 'xlsx', 'xls']:
            return self.extract_excel(source, **kwargs)
        else:
            raise ValueError(f"Type de fichier non supporté: {file_type}")

class DatabaseExtractor(BaseExtractor):
    """Extracteur pour les bases de données avec PySpark"""
    
    def extract_sql(self, query: str, db_type: str = 'postgresql', **kwargs) -> DataFrame:
        """Extraire des données depuis une base de données SQL"""
        try:
            self.logger.info(f"Extraction depuis {db_type} avec PySpark: {query[:100]}...")
            
            connection_url = PySparkETLConfig.get_db_connection_string(db_type)
            properties = PySparkETLConfig.get_db_properties(db_type)
            
            # Options spécifiques PySpark pour l'optimisation
            if 'numPartitions' not in kwargs:
                kwargs['numPartitions'] = self.spark.sparkContext.defaultParallelism
            
            if 'fetchsize' not in kwargs:
                kwargs['fetchsize'] = 10000  # Optimisation pour de gros datasets
            
            # Ajouter les options aux propriétés
            for key, value in kwargs.items():
                if key in ['numPartitions', 'lowerBound', 'upperBound', 'partitionColumn', 'fetchsize']:
                    properties[key] = str(value)
            
            # Extraction avec partitioning automatique si possible
            if 'partitionColumn' in kwargs and 'lowerBound' in kwargs and 'upperBound' in kwargs:
                df = self.spark.read.jdbc(
                    url=connection_url,
                    table=f"({query}) as subquery",
                    column=kwargs['partitionColumn'],
                    lowerBound=kwargs['lowerBound'],
                    upperBound=kwargs['upperBound'],
                    numPartitions=kwargs['numPartitions'],
                    properties=properties
                )
                self.logger.info(f"Extraction avec partitioning sur {kwargs['partitionColumn']}")
            else:
                df = self.spark.read.jdbc(
                    url=connection_url,
                    table=f"({query}) as subquery",
                    properties=properties
                )
            
            log_dataframe_info(df, f"SQL Extract: {db_type}")
            log_performance_stats(self.spark, df, f"SQL_EXTRACT_{db_type.upper()}")
            
            self.logger.info(f"Extraction SQL réussie: {df.count()} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction SQL: {e}")
            raise
    
    def extract_table(self, table_name: str, db_type: str = 'postgresql', **kwargs) -> DataFrame:
        """Extraire toutes les données d'une table"""
        where_clause = kwargs.get('where', '')
        limit_clause = kwargs.get('limit', '')
        
        query = f"SELECT * FROM {table_name}"
        if where_clause:
            query += f" WHERE {where_clause}"
        if limit_clause:
            query += f" LIMIT {limit_clause}"
        
        return self.extract_sql(query, db_type, **kwargs)
    
    def extract_with_incremental(self, table_name: str, timestamp_column: str, 
                                last_timestamp: str, db_type: str = 'postgresql', **kwargs) -> DataFrame:
        """Extraction incrémentale basée sur un timestamp"""
        try:
            self.logger.info(f"Extraction incrémentale de {table_name} depuis {last_timestamp}")
            
            query = f"""
                SELECT * FROM {table_name} 
                WHERE {timestamp_column} > '{last_timestamp}'
                ORDER BY {timestamp_column}
            """
            
            df = self.extract_sql(query, db_type, **kwargs)
            
            if not df.isEmpty():
                # Enregistrer le nouveau timestamp max pour la prochaine extraction
                max_timestamp = df.agg(max(timestamp_column)).collect()[0][0]
                self.logger.info(f"Nouveau timestamp max: {max_timestamp}")
                
                # Optionnel: sauvegarder le timestamp pour la prochaine fois
                if kwargs.get('save_checkpoint', True):
                    checkpoint_path = PySparkETLConfig.CHECKPOINT_DIR / f"{table_name}_last_timestamp.txt"
                    with open(checkpoint_path, 'w') as f:
                        f.write(str(max_timestamp))
            
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction incrémentale: {e}")
            raise
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction de base de données"""
        db_type = kwargs.get('db_type', 'postgresql')
        
        if 'query' in kwargs:
            return self.extract_sql(kwargs['query'], db_type, **kwargs)
        else:
            return self.extract_table(source, db_type, **kwargs)

class MongoExtractor(BaseExtractor):
    """Extracteur pour MongoDB avec PySpark"""
    
    def extract_collection(self, collection_name: str, query: str = "{}", **kwargs) -> DataFrame:
        """Extraire des données depuis une collection MongoDB"""
        try:
            self.logger.info(f"Extraction de la collection MongoDB avec PySpark: {collection_name}")
            
            mongo_config = PySparkETLConfig.MONGODB_CONFIG
            
            # URI de connexion complète
            uri = f"{mongo_config['connection_string']}{mongo_config['database']}.{collection_name}"
            
            # Options de lecture
            read_options = {
                'uri': uri,
                'readPreference.name': mongo_config.get('read_preference', 'primary')
            }
            
            # Ajouter le pipeline d'agrégation si spécifié
            if query and query != "{}":
                pipeline = f'[{{"$match": {query}}}]'
                read_options['aggregation.pipeline'] = pipeline
            
            # Options de partitioning pour de gros datasets
            if kwargs.get('partitioner'):
                read_options['partitioner'] = kwargs['partitioner']
                read_options['partitionerOptions.partitionSizeMB'] = kwargs.get('partitionSizeMB', '64')
                read_options['partitionerOptions.partitionKey'] = kwargs.get('partitionKey', '_id')
            
            df = self.spark.read.format(mongo_config['spark_connector']).options(**read_options).load()
            
            log_dataframe_info(df, f"MongoDB Extract: {collection_name}")
            log_performance_stats(self.spark, df, "MONGODB_EXTRACT")
            
            self.logger.info(f"Extraction MongoDB réussie: {df.count()} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction MongoDB: {e}")
            raise
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction MongoDB"""
        query = kwargs.get('query', '{}')
        return self.extract_collection(source, query, **kwargs)

class ApiExtractor(BaseExtractor):
    """Extracteur pour les APIs REST avec PySpark"""
    
    def extract_api(self, url: str, method: str = 'GET', **kwargs) -> DataFrame:
        """Extraire des données depuis une API REST"""
        try:
            self.logger.info(f"Extraction depuis l'API avec PySpark: {url}")
            
            # Configuration de la requête
            headers = kwargs.get('headers', {})
            params = kwargs.get('params', {})
            data = kwargs.get('data', {})
            auth = kwargs.get('auth', None)
            timeout = kwargs.get('timeout', PySparkETLConfig.API_CONFIGS['timeout'])
            
            # Effectuer la requête
            session = requests.Session()
            session.timeout = timeout
            
            response = session.request(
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
            
            # Traitement des données selon le format
            if isinstance(json_data, list):
                # Liste d'objets JSON
                rdd = self.spark.sparkContext.parallelize(json_data)
                df = self.spark.read.json(rdd)
            elif isinstance(json_data, dict):
                # Objet JSON - chercher la clé contenant les données
                data_key = kwargs.get('data_key')
                if data_key and data_key in json_data:
                    data_list = json_data[data_key]
                    if isinstance(data_list, list):
                        rdd = self.spark.sparkContext.parallelize(data_list)
                        df = self.spark.read.json(rdd)
                    else:
                        # Convertir l'objet en liste avec un élément
                        rdd = self.spark.sparkContext.parallelize([json_data[data_key]])
                        df = self.spark.read.json(rdd)
                else:
                    # Convertir l'objet entier
                    rdd = self.spark.sparkContext.parallelize([json_data])
                    df = self.spark.read.json(rdd)
            else:
                raise ValueError("Format de réponse API non supporté")
            
            log_dataframe_info(df, f"API Extract: {url}")
            self.logger.info(f"Extraction API réussie: {df.count()} lignes, {len(df.columns)} colonnes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction API: {e}")
            raise
    
    def extract_paginated_api(self, base_url: str, **kwargs) -> DataFrame:
        """Extraire des données depuis une API paginée"""
        try:
            self.logger.info(f"Extraction d'API paginée: {base_url}")
            
            all_data = []
            page = kwargs.get('start_page', 1)
            page_size = kwargs.get('page_size', 100)
            max_pages = kwargs.get('max_pages', 1000)
            page_param = kwargs.get('page_param', 'page')
            size_param = kwargs.get('size_param', 'size')
            
            for page_num in range(page, page + max_pages):
                # Construire les paramètres de pagination
                params = kwargs.get('params', {}).copy()
                params[page_param] = page_num
                params[size_param] = page_size
                
                try:
                    response_data = self.extract_api(base_url, params=params, **kwargs).collect()
                    
                    if not response_data:
                        self.logger.info(f"Aucune donnée à la page {page_num}, arrêt de la pagination")
                        break
                    
                    all_data.extend([row.asDict() for row in response_data])
                    self.logger.info(f"Page {page_num} extraite: {len(response_data)} éléments")
                    
                    # Respect du rate limiting
                    if PySparkETLConfig.API_CONFIGS['rate_limit'] > 0:
                        time.sleep(1 / PySparkETLConfig.API_CONFIGS['rate_limit'])
                    
                except Exception as e:
                    self.logger.warning(f"Erreur à la page {page_num}: {e}")
                    if kwargs.get('continue_on_error', True):
                        continue
                    else:
                        raise
            
            if not all_data:
                # Retourner un DataFrame vide avec un schéma minimal
                return self.spark.createDataFrame([], StructType([]))
            
            # Créer le DataFrame final
            df = self.spark.createDataFrame(all_data)
            
            log_dataframe_info(df, f"Paginated API Extract: {base_url}")
            self.logger.info(f"Extraction API paginée terminée: {df.count()} lignes totales")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction API paginée: {e}")
            raise
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction API"""
        if kwargs.get('paginated', False):
            return self.extract_paginated_api(source, **kwargs)
        else:
            method = kwargs.get('method', 'GET')
            return self.extract_api(source, method, **kwargs)

class S3Extractor(BaseExtractor):
    """Extracteur pour Amazon S3 avec PySpark"""
    
    def extract_s3_file(self, key: str, file_type: str = 'csv', **kwargs) -> DataFrame:
        """Extraire un fichier depuis S3"""
        try:
            bucket = PySparkETLConfig.AWS_CONFIG['s3_bucket']
            self.logger.info(f"Extraction du fichier S3 avec PySpark: s3a://{bucket}/{key}")
            
            # Le chemin S3 pour PySpark
            s3_path = f"s3a://{bucket}/{key}"
            
            # Utiliser l'extracteur de fichier approprié
            file_extractor = FileExtractor(self.spark)
            
            if file_type.lower() == 'csv':
                df = file_extractor.extract_csv(s3_path, **kwargs)
            elif file_type.lower() == 'json':
                df = file_extractor.extract_json(s3_path, **kwargs)
            elif file_type.lower() == 'parquet':
                df = file_extractor.extract_parquet(s3_path, **kwargs)
            elif file_type.lower() == 'delta':
                df = file_extractor.extract_delta(s3_path, **kwargs)
            else:
                raise ValueError(f"Type de fichier S3 non supporté: {file_type}")
            
            log_performance_stats(self.spark, df, f"S3_EXTRACT_{file_type.upper()}")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction S3: {e}")
            raise
    
    def extract_s3_directory(self, prefix: str, file_type: str = 'csv', **kwargs) -> DataFrame:
        """Extraire tous les fichiers d'un répertoire S3"""
        try:
            bucket = PySparkETLConfig.AWS_CONFIG['s3_bucket']
            self.logger.info(f"Extraction du répertoire S3: s3a://{bucket}/{prefix}")
            
            s3_path = f"s3a://{bucket}/{prefix}"
            
            # PySpark peut lire automatiquement tous les fichiers d'un répertoire
            file_extractor = FileExtractor(self.spark)
            
            if file_type.lower() == 'csv':
                df = file_extractor.extract_csv(s3_path, **kwargs)
            elif file_type.lower() == 'json':
                df = file_extractor.extract_json(s3_path, **kwargs)
            elif file_type.lower() == 'parquet':
                df = file_extractor.extract_parquet(s3_path, **kwargs)
            else:
                raise ValueError(f"Type de fichier S3 non supporté: {file_type}")
            
            self.logger.info(f"Extraction répertoire S3 réussie: {df.count()} lignes")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction répertoire S3: {e}")
            raise
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction S3"""
        file_type = kwargs.get('file_type', 'csv')
        
        if kwargs.get('directory', False):
            return self.extract_s3_directory(source, file_type, **kwargs)
        else:
            return self.extract_s3_file(source, file_type, **kwargs)

class StreamingExtractor(BaseExtractor):
    """Extracteur pour les données en streaming avec PySpark Structured Streaming"""
    
    def extract_kafka_stream(self, topic: str, **kwargs) -> DataFrame:
        """Extraire des données depuis Kafka en streaming"""
        try:
            self.logger.info(f"Démarrage du streaming Kafka pour le topic: {topic}")
            
            bootstrap_servers = kwargs.get('bootstrap_servers', 'localhost:9092')
            
            stream_df = self.spark \
                .readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", bootstrap_servers) \
                .option("subscribe", topic) \
                .option("startingOffsets", kwargs.get('starting_offsets', 'latest')) \
                .load()
            
            # Décoder les messages Kafka (par défaut en bytes)
            if kwargs.get('value_format', 'json') == 'json':
                from pyspark.sql.functions import from_json, col
                from pyspark.sql.types import StringType
                
                # Convertir value en string puis parser JSON
                stream_df = stream_df.select(
                    col("key").cast(StringType()).alias("key"),
                    col("value").cast(StringType()).alias("value"),
                    col("timestamp").alias("kafka_timestamp"),
                    col("partition").alias("kafka_partition"),
                    col("offset").alias("kafka_offset")
                )
                
                # Si un schéma JSON est fourni, l'utiliser
                if 'json_schema' in kwargs:
                    json_df = stream_df.select(
                        from_json(col("value"), kwargs['json_schema']).alias("data"),
                        "*"
                    ).select("data.*", "key", "kafka_timestamp", "kafka_partition", "kafka_offset")
                    stream_df = json_df
            
            self.logger.info(f"Streaming Kafka configuré pour {topic}")
            return stream_df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la configuration du streaming Kafka: {e}")
            raise
    
    def extract_file_stream(self, directory_path: str, file_format: str = 'json', **kwargs) -> DataFrame:
        """Extraire des fichiers en streaming (nouveaux fichiers dans un répertoire)"""
        try:
            self.logger.info(f"Démarrage du streaming de fichiers: {directory_path}")
            
            stream_options = {
                'path': directory_path,
                'maxFilesPerTrigger': kwargs.get('max_files_per_trigger', 1),
                'latestFirst': kwargs.get('latest_first', True)
            }
            
            if file_format.lower() == 'json':
                stream_df = self.spark \
                    .readStream \
                    .format("json") \
                    .options(**stream_options) \
                    .load()
            elif file_format.lower() == 'csv':
                stream_df = self.spark \
                    .readStream \
                    .format("csv") \
                    .option("header", kwargs.get('header', True)) \
                    .options(**stream_options) \
                    .load()
            else:
                raise ValueError(f"Format de streaming non supporté: {file_format}")
            
            self.logger.info(f"Streaming de fichiers configuré pour {directory_path}")
            return stream_df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la configuration du streaming de fichiers: {e}")
            raise
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction streaming"""
        stream_type = kwargs.get('stream_type', 'kafka')
        
        if stream_type == 'kafka':
            return self.extract_kafka_stream(source, **kwargs)
        elif stream_type == 'file':
            file_format = kwargs.get('file_format', 'json')
            return self.extract_file_stream(source, file_format, **kwargs)
        else:
            raise ValueError(f"Type de streaming non supporté: {stream_type}")

class AzureExtractor(BaseExtractor):
    """Extracteur pour Microsoft Azure avec PySpark"""
    
    def extract_from_adls(self, path: str, file_type: str = 'parquet', **kwargs) -> DataFrame:
        """Extraire depuis Azure Data Lake Storage"""
        try:
            storage_account = kwargs.get('storage_account') or PySparkETLConfig.AZURE_CONFIG.get('storage_account')
            container = kwargs.get('container', 'data')
            
            # Chemin ADLS complet
            adls_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/{path}"
            
            # Configuration de l'authentification
            self._configure_azure_auth(storage_account, **kwargs)
            
            # Utiliser l'extracteur de fichier approprié
            file_extractor = FileExtractor(self.spark)
            return file_extractor.extract(adls_path, file_type=file_type, **kwargs)
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Azure ADLS: {e}")
            raise
    
    def extract_from_synapse(self, query: str, **kwargs) -> DataFrame:
        """Extraire depuis Azure Synapse Analytics"""
        try:
            server = kwargs.get('synapse_server') or PySparkETLConfig.AZURE_CONFIG.get('synapse_server')
            database = kwargs.get('synapse_database') or PySparkETLConfig.AZURE_CONFIG.get('synapse_database')
            username = kwargs.get('synapse_username') or PySparkETLConfig.AZURE_CONFIG.get('synapse_username')
            password = kwargs.get('synapse_password') or PySparkETLConfig.AZURE_CONFIG.get('synapse_password')
            
            connection_url = f"jdbc:sqlserver://{server}.sql.azuresynapse.net:1433;database={database}"
            
            properties = {
                'user': username,
                'password': password,
                'driver': 'com.microsoft.sqlserver.jdbc.SQLServerDriver'
            }
            
            df = self.spark.read.jdbc(connection_url, f"({query}) as subquery", properties=properties)
            
            log_dataframe_info(df, "Synapse Extract")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Synapse: {e}")
            raise
    
    def _configure_azure_auth(self, storage_account: str, **kwargs):
        """Configurer l'authentification Azure"""
        auth_method = kwargs.get('auth_method', 'access_key')
        
        if auth_method == 'access_key':
            access_key = kwargs.get('access_key') or PySparkETLConfig.AZURE_CONFIG.get('access_key')
            if access_key:
                self.spark.conf.set(f"fs.azure.account.key.{storage_account}.dfs.core.windows.net", access_key)
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction Azure"""
        azure_service = kwargs.get('azure_service', 'adls')
        
        if azure_service == 'adls':
            file_type = kwargs.get('file_type', 'parquet')
            return self.extract_from_adls(source, file_type, **kwargs)
        elif azure_service == 'synapse':
            return self.extract_from_synapse(source, **kwargs)
        else:
            raise ValueError(f"Service Azure non supporté: {azure_service}")

class GCPExtractor(BaseExtractor):
    """Extracteur pour Google Cloud Platform avec PySpark"""
    
    def extract_from_gcs(self, path: str, file_type: str = 'parquet', **kwargs) -> DataFrame:
        """Extraire depuis Google Cloud Storage"""
        try:
            bucket = kwargs.get('bucket') or PySparkETLConfig.GCP_CONFIG.get('bucket')
            gcs_path = f"gs://{bucket}/{path}"
            
            # Configuration de l'authentification
            self._configure_gcp_auth(**kwargs)
            
            # Utiliser l'extracteur de fichier approprié
            file_extractor = FileExtractor(self.spark)
            return file_extractor.extract(gcs_path, file_type=file_type, **kwargs)
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction GCS: {e}")
            raise
    
    def extract_from_bigquery(self, query: str, **kwargs) -> DataFrame:
        """Extraire depuis Google BigQuery"""
        try:
            project_id = kwargs.get('project_id') or PySparkETLConfig.GCP_CONFIG.get('project_id')
            
            # Configuration de l'authentification
            self._configure_gcp_auth(**kwargs)
            
            options = {
                'query': query,
                'project': project_id
            }
            
            # Bucket temporaire pour BigQuery
            temp_bucket = kwargs.get('temp_bucket') or PySparkETLConfig.GCP_CONFIG.get('temp_bucket')
            if temp_bucket:
                options['temporaryGcsBucket'] = temp_bucket
            
            df = self.spark.read.format("bigquery").options(**options).load()
            
            log_dataframe_info(df, "BigQuery Extract")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction BigQuery: {e}")
            raise
    
    def _configure_gcp_auth(self, **kwargs):
        """Configurer l'authentification GCP"""
        service_account_key = kwargs.get('service_account_key') or PySparkETLConfig.GCP_CONFIG.get('service_account_key')
        if service_account_key:
            self.spark.conf.set("google.cloud.auth.service.account.json.keyfile", service_account_key)
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction GCP"""
        gcp_service = kwargs.get('gcp_service', 'gcs')
        
        if gcp_service == 'gcs':
            file_type = kwargs.get('file_type', 'parquet')
            return self.extract_from_gcs(source, file_type, **kwargs)
        elif gcp_service == 'bigquery':
            return self.extract_from_bigquery(source, **kwargs)
        else:
            raise ValueError(f"Service GCP non supporté: {gcp_service}")

class SnowflakeExtractor(BaseExtractor):
    """Extracteur pour Snowflake avec PySpark"""
    
    def extract_from_snowflake(self, query: str, **kwargs) -> DataFrame:
        """Extraire depuis Snowflake"""
        try:
            self.logger.info(f"Extraction depuis Snowflake: {query[:100]}...")
            
            # Configuration Snowflake
            snowflake_config = PySparkETLConfig.SNOWFLAKE_CONFIG
            
            # Options de connexion
            sf_options = {
                "sfUrl": f"https://{snowflake_config['account']}.snowflakecomputing.com",
                "sfUser": snowflake_config['user'],
                "sfPassword": snowflake_config['password'],
                "sfDatabase": snowflake_config['database'],
                "sfSchema": snowflake_config['schema'],
                "sfWarehouse": snowflake_config['warehouse']
            }
            
            # Role optionnel
            if snowflake_config.get('role'):
                sf_options["sfRole"] = snowflake_config['role']
            
            # Authentification par clé privée si configurée
            if snowflake_config.get('private_key_path'):
                sf_options["pem_private_key"] = snowflake_config['private_key_path']
                if snowflake_config.get('private_key_passphrase'):
                    sf_options["private_key_passphrase"] = snowflake_config['private_key_passphrase']
            
            # Options de performance
            sf_options.update({
                "sfCompress": "on",
                "sfRole": snowflake_config.get('role', 'PUBLIC'),
                "autopushdown": "on",
                "purge": "on"
            })
            
            # Override avec paramètres personnalisés
            sf_options.update(kwargs.get('snowflake_options', {}))
            
            # Lecture avec le connecteur Snowflake
            df = self.spark.read \
                .format("net.snowflake.spark.snowflake") \
                .options(**sf_options) \
                .option("query", query) \
                .load()
            
            log_dataframe_info(df, "Snowflake Extract")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Snowflake: {e}")
            raise
    
    def extract_table(self, table_name: str, **kwargs) -> DataFrame:
        """Extraire une table complète depuis Snowflake"""
        try:
            schema = kwargs.get('schema', PySparkETLConfig.SNOWFLAKE_CONFIG['schema'])
            database = kwargs.get('database', PySparkETLConfig.SNOWFLAKE_CONFIG['database'])
            
            full_table_name = f"{database}.{schema}.{table_name}"
            
            # Optimiser pour les grosses tables
            where_clause = kwargs.get('where', '')
            limit_clause = kwargs.get('limit', '')
            
            query = f"SELECT * FROM {full_table_name}"
            if where_clause:
                query += f" WHERE {where_clause}"
            if limit_clause:
                query += f" LIMIT {limit_clause}"
            
            return self.extract_from_snowflake(query, **kwargs)
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction de table Snowflake: {e}")
            raise
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction Snowflake"""
        extract_type = kwargs.get('extract_type', 'query')
        
        if extract_type == 'table':
            return self.extract_table(source, **kwargs)
        else:  # query par défaut
            return self.extract_from_snowflake(source, **kwargs)

class DatabricksExtractor(BaseExtractor):
    """Extracteur pour Databricks avec PySpark"""
    
    def extract_from_databricks_sql(self, query: str, **kwargs) -> DataFrame:
        """Extraire depuis Databricks SQL"""
        try:
            self.logger.info(f"Extraction depuis Databricks SQL: {query[:100]}...")
            
            # Configuration Databricks
            databricks_config = PySparkETLConfig.DATABRICKS_CONFIG
            
            # Options de connexion JDBC pour Databricks
            jdbc_url = f"jdbc:databricks://{databricks_config['server_hostname']}:443/default"
            
            connection_properties = {
                "driver": "com.databricks.client.jdbc.Driver",
                "ConnCatalog": databricks_config.get('catalog', 'main'),
                "ConnSchema": databricks_config.get('schema', 'default'),
                "AuthMech": "3",
                "UID": "token",
                "PWD": databricks_config['access_token'],
                "httpPath": databricks_config['http_path'],
                "ssl": "1"
            }
            
            # Options de performance
            connection_properties.update({
                "UseNativeQuery": "1",
                "spark.sql.execution.arrow.pyspark.enabled": "true"
            })
            
            # Override avec paramètres personnalisés
            connection_properties.update(kwargs.get('connection_properties', {}))
            
            # Lecture via JDBC
            df = self.spark.read \
                .format("jdbc") \
                .option("url", jdbc_url) \
                .option("query", query) \
                .options(**connection_properties) \
                .load()
            
            log_dataframe_info(df, "Databricks SQL Extract")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Databricks SQL: {e}")
            raise
    
    def extract_from_unity_catalog(self, table_path: str, **kwargs) -> DataFrame:
        """Extraire depuis Unity Catalog"""
        try:
            self.logger.info(f"Extraction depuis Unity Catalog: {table_path}")
            
            # Format: catalog.schema.table
            if table_path.count('.') != 2:
                raise ValueError("Le chemin de table doit être au format: catalog.schema.table")
            
            # Lecture directe depuis Unity Catalog
            df = self.spark.read.table(table_path)
            
            # Appliquer des filtres si fournis
            if kwargs.get('filter'):
                df = df.filter(kwargs['filter'])
            
            if kwargs.get('columns'):
                df = df.select(*kwargs['columns'])
            
            log_dataframe_info(df, f"Unity Catalog Extract: {table_path}")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Unity Catalog: {e}")
            raise
    
    def extract_from_delta_table(self, delta_path: str, **kwargs) -> DataFrame:
        """Extraire depuis une table Delta sur Databricks"""
        try:
            self.logger.info(f"Extraction depuis Delta Table: {delta_path}")
            
            # Lecture Delta avec options
            reader = self.spark.read.format("delta")
            
            # Time travel si spécifié
            if kwargs.get('version'):
                reader = reader.option("versionAsOf", kwargs['version'])
            elif kwargs.get('timestamp'):
                reader = reader.option("timestampAsOf", kwargs['timestamp'])
            
            df = reader.load(delta_path)
            
            # Filtres additionnels
            if kwargs.get('filter'):
                df = df.filter(kwargs['filter'])
            
            log_dataframe_info(df, f"Delta Table Extract: {delta_path}")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Delta Table: {e}")
            raise
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction Databricks"""
        extract_type = kwargs.get('extract_type', 'sql')
        
        if extract_type == 'unity_catalog':
            return self.extract_from_unity_catalog(source, **kwargs)
        elif extract_type == 'delta_table':
            return self.extract_from_delta_table(source, **kwargs)
        else:  # sql par défaut
            return self.extract_from_databricks_sql(source, **kwargs)

class IcebergExtractor(BaseExtractor):
    """Extracteur pour Apache Iceberg avec PySpark"""
    
    def extract_from_iceberg_table(self, table_name: str, **kwargs) -> DataFrame:
        """Extraire depuis une table Iceberg"""
        try:
            self.logger.info(f"Extraction depuis table Iceberg: {table_name}")
            
            # Préfixer avec le catalog si nécessaire
            if not table_name.startswith('iceberg.'):
                table_name = f"iceberg.{table_name}"
            
            # Lecture de base
            df = self.spark.read.table(table_name)
            
            # Time travel Iceberg
            if kwargs.get('snapshot_id'):
                df = self.spark.read \
                    .option("snapshot-id", kwargs['snapshot_id']) \
                    .table(table_name)
            elif kwargs.get('as_of_timestamp'):
                df = self.spark.read \
                    .option("as-of-timestamp", kwargs['as_of_timestamp']) \
                    .table(table_name)
            
            # Filtres de prédicat pushdown
            if kwargs.get('filter'):
                df = df.filter(kwargs['filter'])
            
            # Projection de colonnes
            if kwargs.get('columns'):
                df = df.select(*kwargs['columns'])
            
            log_dataframe_info(df, f"Iceberg Table Extract: {table_name}")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction Iceberg: {e}")
            raise
    
    def extract_iceberg_metadata(self, table_name: str, metadata_type: str = 'snapshots') -> DataFrame:
        """Extraire les métadonnées Iceberg"""
        try:
            self.logger.info(f"Extraction métadonnées Iceberg: {table_name}.{metadata_type}")
            
            if not table_name.startswith('iceberg.'):
                table_name = f"iceberg.{table_name}"
            
            # Tables système Iceberg
            metadata_tables = {
                'snapshots': f"{table_name}.snapshots",
                'history': f"{table_name}.history", 
                'files': f"{table_name}.files",
                'manifests': f"{table_name}.manifests",
                'partitions': f"{table_name}.partitions"
            }
            
            if metadata_type not in metadata_tables:
                raise ValueError(f"Type de métadonnées non supporté: {metadata_type}")
            
            metadata_table = metadata_tables[metadata_type]
            df = self.spark.read.table(metadata_table)
            
            log_dataframe_info(df, f"Iceberg Metadata: {metadata_table}")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction métadonnées Iceberg: {e}")
            raise
    
    def extract_iceberg_incremental(self, table_name: str, start_snapshot_id: str, 
                                   end_snapshot_id: str = None) -> DataFrame:
        """Extraction incrémentale depuis Iceberg"""
        try:
            self.logger.info(f"Extraction incrémentale Iceberg: {table_name}")
            
            if not table_name.startswith('iceberg.'):
                table_name = f"iceberg.{table_name}"
            
            # Lecture incrémentale
            reader = self.spark.read \
                .format("iceberg") \
                .option("start-snapshot-id", start_snapshot_id)
            
            if end_snapshot_id:
                reader = reader.option("end-snapshot-id", end_snapshot_id)
            
            df = reader.load(table_name)
            
            log_dataframe_info(df, f"Iceberg Incremental: {table_name}")
            return df
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'extraction incrémentale Iceberg: {e}")
            raise
    
    def extract(self, source: str, **kwargs) -> DataFrame:
        """Méthode générique d'extraction Iceberg"""
        extract_type = kwargs.get('extract_type', 'table')
        
        if extract_type == 'metadata':
            metadata_type = kwargs.get('metadata_type', 'snapshots')
            return self.extract_iceberg_metadata(source, metadata_type)
        elif extract_type == 'incremental':
            start_snapshot = kwargs.get('start_snapshot_id')
            end_snapshot = kwargs.get('end_snapshot_id')
            if not start_snapshot:
                raise ValueError("start_snapshot_id requis pour l'extraction incrémentale")
            return self.extract_iceberg_incremental(source, start_snapshot, end_snapshot)
        else:  # table par défaut
            return self.extract_from_iceberg_table(source, **kwargs)

class ExtractorFactory:
    """Factory pour créer les extracteurs appropriés"""
    
    @staticmethod
    def create_extractor(source_type: str, spark: SparkSession) -> BaseExtractor:
        """Créer un extracteur selon le type de source"""
        extractors = {
            'file': FileExtractor,
            'database': DatabaseExtractor,
            'mongodb': MongoExtractor,
            'api': ApiExtractor,
            's3': S3Extractor,
            'azure': AzureExtractor,
            'gcp': GCPExtractor,
            'streaming': StreamingExtractor,
            'snowflake': SnowflakeExtractor,
            'databricks': DatabricksExtractor,
            'iceberg': IcebergExtractor
        }
        
        if source_type not in extractors:
            raise ValueError(f"Type d'extracteur non supporté: {source_type}")
        
        return extractors[source_type](spark)
