"""
Exemples avancés d'utilisation de la suite ETL PySpark avec Snowflake, Databricks et Iceberg
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
import time

# Imports des modules ETL
from config import PySparkETLConfig
from logger import get_logger, log_dataframe_info
from extractors import ExtractorFactory
from transformers import TransformerPipeline, DataCleaner, DataValidator, DataTransformer
from loaders import LoaderFactory
from orchestrator import ETLOrchestrator, ETLJob, JobPriority, JobRepository
from utilities import (DataQualityChecker, DataQualityRule, PerformanceMonitor, 
                      DataProfiler, Notifier, AuditTrail)

logger = get_logger("examples_advanced")

def example_advanced_1_snowflake_etl():
    """
    Exemple Avancé 1: ETL complet avec Snowflake
    """
    print("🚀 === EXEMPLE AVANCÉ 1: ETL Snowflake ===")
    
    # Initialiser Spark avec support Snowflake
    spark = PySparkETLConfig.get_spark_session("Advanced-Snowflake-ETL")
    
    try:
        # 1. CRÉATION DE DONNÉES D'EXEMPLE
        print("\n📊 Création de données d'exemple pour Snowflake...")
        
        # Données de ventes pour demo
        sales_data = [
            ("SF001", "2024-01-15", "PROD_A", "Alice Johnson", "North", 1500.50, 10, "Premium"),
            ("SF002", "2024-01-16", "PROD_B", "Bob Smith", "South", 2200.75, 15, "Standard"),
            ("SF003", "2024-01-17", "PROD_A", "Charlie Brown", "East", 1800.25, 12, "Premium"),
            ("SF004", "2024-01-18", "PROD_C", "Diana Prince", "West", 3000.00, 20, "Enterprise"),
            ("SF005", "2024-01-19", "PROD_B", "Eve Wilson", "North", 1900.30, 13, "Standard"),
            ("SF006", "2024-01-20", "PROD_D", "Frank Miller", "South", 2500.80, 18, "Premium"),
            ("SF007", "2024-01-21", "PROD_A", "Grace Lee", "East", 1700.45, 11, "Standard"),
        ]
        
        schema = StructType([
            StructField("sale_id", StringType(), True),
            StructField("sale_date", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("customer_name", StringType(), True),
            StructField("region", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("tier", StringType(), True)
        ])
        
        df = spark.createDataFrame(sales_data, schema)
        df = df.withColumn("sale_date", to_date(col("sale_date"), "yyyy-MM-dd"))
        
        print("📄 Données d'exemple créées:")
        df.show(truncate=False)
        
        # 2. TRANSFORMATION AVANCÉE
        print("\n🔄 Transformations avancées...")
        
        # Pipeline de transformation
        pipeline = TransformerPipeline(spark, enable_cache=True)
        
        # Nettoyage et validation
        pipeline.add_data_cleaner(
            remove_duplicates=True,
            standardize_text=['customer_name', 'region', 'tier']
        )
        
        # Enrichissement
        df_enriched = df.withColumn("total_revenue", col("amount") * col("quantity")) \
                        .withColumn("month", date_format(col("sale_date"), "yyyy-MM")) \
                        .withColumn("quarter", quarter(col("sale_date"))) \
                        .withColumn("revenue_category",
                                   when(col("total_revenue") < 10000, "Low")
                                   .when(col("total_revenue") < 30000, "Medium")
                                   .otherwise("High")) \
                        .withColumn("created_at", current_timestamp())
        
        # Agrégation pour dashboard
        df_summary = df_enriched.groupBy("region", "tier", "month") \
                               .agg(sum("total_revenue").alias("total_revenue"),
                                    avg("amount").alias("avg_amount"),
                                    count("sale_id").alias("total_sales"),
                                    countDistinct("customer_name").alias("unique_customers"))
        
        print(f"📊 Données enrichies: {df_enriched.count()} lignes")
        print(f"📈 Résumé par région/tier: {df_summary.count()} groupes")
        
        # 3. CHARGEMENT VERS SNOWFLAKE
        print("\n❄️ Chargement vers Snowflake...")
        
        try:
            snowflake_loader = LoaderFactory.create_loader('snowflake', spark)
            
            # Configuration Snowflake (simulation)
            print("⚠️ Configuration Snowflake requise:")
            print("   - SNOWFLAKE_ACCOUNT=your-account")
            print("   - SNOWFLAKE_USER=your-user")
            print("   - SNOWFLAKE_PASSWORD=your-password")
            print("   - SNOWFLAKE_WAREHOUSE=your-warehouse")
            print("   - SNOWFLAKE_DATABASE=your-database")
            
            # Simulation du chargement (décommenté si Snowflake configuré)
            print("\n📤 Simulation chargement Snowflake:")
            print("   Table: SALES_DETAILS")
            print("   Mode: overwrite")
            print("   Optimisations: compression ON, autopushdown ON")
            
            """
            # Chargement réel (décommenté si Snowflake configuré):
            success = snowflake_loader.load_to_snowflake(
                df_enriched,
                "SALES_DETAILS",
                mode='overwrite',
                streaming=True,
                pre_actions="CREATE SCHEMA IF NOT EXISTS ANALYTICS",
                post_actions="GRANT SELECT ON SALES_DETAILS TO ROLE ANALYST"
            )
            
            # Chargement du résumé avec MERGE
            success_merge = snowflake_loader.load_snowflake_with_merge(
                df_summary,
                "SALES_SUMMARY",
                merge_keys=['region', 'tier', 'month'],
                mode='merge'
            )
            """
            
            print("✅ Simulation Snowflake terminée")
            
        except Exception as e:
            print(f"⚠️ Snowflake non configuré: {e}")
        
        # 4. REQUÊTES ANALYTICS SNOWFLAKE
        print("\n📊 Requêtes analytics pour Snowflake:")
        
        analytics_queries = [
            """
            -- Top 5 des régions par revenus
            SELECT region, SUM(total_revenue) as revenue
            FROM SALES_DETAILS
            WHERE sale_date >= CURRENT_DATE - 30
            GROUP BY region
            ORDER BY revenue DESC
            LIMIT 5;
            """,
            
            """
            -- Évolution mensuelle des ventes
            SELECT month, tier, 
                   SUM(total_revenue) as monthly_revenue,
                   COUNT(DISTINCT customer_name) as customers
            FROM SALES_DETAILS
            GROUP BY month, tier
            ORDER BY month, tier;
            """,
            
            """
            -- Analyse de la performance par tier
            WITH tier_stats AS (
                SELECT tier,
                       AVG(amount) as avg_order_value,
                       COUNT(*) as total_orders,
                       SUM(total_revenue) as total_revenue
                FROM SALES_DETAILS
                GROUP BY tier
            )
            SELECT tier, 
                   avg_order_value,
                   total_orders,
                   total_revenue,
                   total_revenue / total_orders as revenue_per_order
            FROM tier_stats
            ORDER BY total_revenue DESC;
            """
        ]
        
        for i, query in enumerate(analytics_queries, 1):
            print(f"\n📋 Requête Analytics {i}:")
            print(query.strip())
        
        # 5. MONITORING SNOWFLAKE
        print("\n📈 Monitoring recommandé pour Snowflake:")
        monitoring_metrics = [
            "Query performance (durée d'exécution)",
            "Warehouse utilization (crédits consommés)",
            "Data loading performance (throughput)",
            "Storage growth (data + metadata)",
            "Concurrent user activity",
            "Failed queries and errors"
        ]
        
        for metric in monitoring_metrics:
            print(f"   - {metric}")
        
        print("\n✅ Exemple Snowflake terminé!")
        
    except Exception as e:
        logger.error(f"Erreur dans l'exemple Snowflake: {e}")
        print(f"❌ Erreur: {e}")
    
    finally:
        spark.stop()

def example_advanced_2_databricks_unity_catalog():
    """
    Exemple Avancé 2: ETL avec Databricks Unity Catalog et Delta Lake
    """
    print("\n🚀 === EXEMPLE AVANCÉ 2: Databricks Unity Catalog ===")
    
    spark = PySparkETLConfig.get_spark_session("Advanced-Databricks-ETL")
    
    try:
        # 1. DONNÉES CUSTOMER 360
        print("\n👥 Création de données Customer 360...")
        
        # Données clients multi-sources
        customer_data = [
            ("CUST001", "Alice", "Johnson", "alice.johnson@email.com", "Premium", "2023-01-15", "North"),
            ("CUST002", "Bob", "Smith", "bob.smith@email.com", "Standard", "2023-02-20", "South"),
            ("CUST003", "Charlie", "Brown", "charlie.brown@email.com", "Enterprise", "2023-01-10", "East"),
            ("CUST004", "Diana", "Prince", "diana.prince@email.com", "Premium", "2023-03-01", "West"),
            ("CUST005", "Eve", "Wilson", "eve.wilson@email.com", "Standard", "2023-01-25", "North"),
        ]
        
        customer_schema = StructType([
            StructField("customer_id", StringType(), False),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("tier", StringType(), True),
            StructField("registration_date", StringType(), True),
            StructField("region", StringType(), True)
        ])
        
        customers_df = spark.createDataFrame(customer_data, customer_schema)
        customers_df = customers_df.withColumn("registration_date", 
                                              to_date(col("registration_date"), "yyyy-MM-dd"))
        
        # Données d'interactions
        interactions_data = [
            ("INT001", "CUST001", "2024-01-15", "purchase", "mobile", 1500.0),
            ("INT002", "CUST001", "2024-01-16", "view", "web", 0.0),
            ("INT003", "CUST002", "2024-01-17", "purchase", "store", 800.0),
            ("INT004", "CUST003", "2024-01-18", "support", "phone", 0.0),
            ("INT005", "CUST001", "2024-01-19", "purchase", "web", 2200.0),
            ("INT006", "CUST004", "2024-01-20", "view", "mobile", 0.0),
            ("INT007", "CUST002", "2024-01-21", "purchase", "mobile", 1200.0),
        ]
        
        interactions_schema = StructType([
            StructField("interaction_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("interaction_date", StringType(), True),
            StructField("interaction_type", StringType(), True),
            StructField("channel", StringType(), True),
            StructField("value", DoubleType(), True)
        ])
        
        interactions_df = spark.createDataFrame(interactions_data, interactions_schema)
        interactions_df = interactions_df.withColumn("interaction_date", 
                                                    to_date(col("interaction_date"), "yyyy-MM-dd"))
        
        print(f"👥 {customers_df.count()} clients")
        print(f"📱 {interactions_df.count()} interactions")
        
        # 2. UNITY CATALOG SETUP
        print("\n🏛️ Configuration Unity Catalog...")
        
        try:
            databricks_loader = LoaderFactory.create_loader('databricks', spark)
            
            print("⚠️ Configuration Databricks requise:")
            print("   - DATABRICKS_SERVER_HOSTNAME=your-workspace.cloud.databricks.com")
            print("   - DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/your-warehouse-id")
            print("   - DATABRICKS_ACCESS_TOKEN=your-personal-access-token")
            
            # Simulation Unity Catalog
            catalog_setup = [
                "CREATE CATALOG IF NOT EXISTS customer_analytics",
                "USE CATALOG customer_analytics",
                "CREATE SCHEMA IF NOT EXISTS bronze",
                "CREATE SCHEMA IF NOT EXISTS silver", 
                "CREATE SCHEMA IF NOT EXISTS gold"
            ]
            
            print("\n📋 Commandes Unity Catalog (simulation):")
            for cmd in catalog_setup:
                print(f"   {cmd}")
            
            # 3. MEDALLION ARCHITECTURE
            print("\n🥉🥈🥇 Architecture Medallion (Bronze → Silver → Gold)...")
            
            # BRONZE LAYER (Raw data)
            print("\n🥉 BRONZE: Données brutes...")
            bronze_customers = customers_df.withColumn("ingestion_time", current_timestamp()) \
                                          .withColumn("source_system", lit("CRM"))
            
            bronze_interactions = interactions_df.withColumn("ingestion_time", current_timestamp()) \
                                                .withColumn("source_system", lit("Web Analytics"))
            
            # Simulation chargement Bronze
            print("   📤 Chargement vers customer_analytics.bronze.raw_customers")
            print("   📤 Chargement vers customer_analytics.bronze.raw_interactions")
            
            """
            # Chargement réel (décommenté si Databricks configuré):
            databricks_loader.load_to_unity_catalog(
                bronze_customers,
                "customer_analytics.bronze.raw_customers",
                load_type='unity_catalog',
                mode='overwrite',
                partition_by=['region']
            )
            
            databricks_loader.load_to_unity_catalog(
                bronze_interactions,
                "customer_analytics.bronze.raw_interactions", 
                load_type='unity_catalog',
                mode='overwrite',
                partition_by=['interaction_date']
            )
            """
            
            # SILVER LAYER (Cleaned & validated)
            print("\n🥈 SILVER: Données nettoyées et validées...")
            
            # Nettoyage et validation
            pipeline = TransformerPipeline(spark)
            pipeline.add_data_cleaner(
                remove_duplicates=True,
                handle_missing={'strategy': 'drop', 'columns': ['email']},
                standardize_text=['first_name', 'last_name', 'email']
            )
            
            # Enrichissement
            silver_customers = bronze_customers \
                .withColumn("full_name", concat(col("first_name"), lit(" "), col("last_name"))) \
                .withColumn("customer_age_days", datediff(current_date(), col("registration_date"))) \
                .withColumn("customer_segment", 
                           when(col("tier") == "Enterprise", "High Value")
                           .when(col("tier") == "Premium", "Medium Value")
                           .otherwise("Standard Value"))
            
            # Agrégation des interactions par client
            silver_interactions_agg = interactions_df \
                .groupBy("customer_id") \
                .agg(
                    count("interaction_id").alias("total_interactions"),
                    sum("value").alias("total_spend"),
                    max("interaction_date").alias("last_interaction_date"),
                    collect_set("channel").alias("channels_used"),
                    collect_set("interaction_type").alias("interaction_types")
                )
            
            print("   📊 Enrichissement clients avec métriques d'engagement")
            print("   🔗 Agrégation des interactions par client")
            
            # GOLD LAYER (Business-ready analytics)
            print("\n🥇 GOLD: Données prêtes pour l'analytics...")
            
            # Customer 360 view
            customer_360 = silver_customers.alias("c") \
                .join(silver_interactions_agg.alias("i"), 
                      col("c.customer_id") == col("i.customer_id"), "left") \
                .select(
                    col("c.customer_id"),
                    col("c.full_name"),
                    col("c.email"),
                    col("c.tier"),
                    col("c.region"),
                    col("c.customer_segment"),
                    col("c.customer_age_days"),
                    coalesce(col("i.total_interactions"), lit(0)).alias("total_interactions"),
                    coalesce(col("i.total_spend"), lit(0.0)).alias("lifetime_value"),
                    col("i.last_interaction_date"),
                    col("i.channels_used"),
                    col("i.interaction_types")
                ) \
                .withColumn("clv_segment",
                           when(col("lifetime_value") > 5000, "High CLV")
                           .when(col("lifetime_value") > 1000, "Medium CLV")
                           .otherwise("Low CLV"))
            
            print(f"   🎯 Customer 360: {customer_360.count()} profils complets")
            customer_360.show(5, truncate=False)
            
            # 4. DELTA LAKE OPTIMIZATIONS
            print("\n⚡ Optimisations Delta Lake...")
            
            optimization_features = [
                "Auto Optimize: Compaction automatique des petits fichiers",
                "Z-Ordering: Optimisation des requêtes par colonnes fréquentes",
                "Liquid Clustering: Partitioning adaptatif automatique",
                "Deletion Vectors: Suppression efficace sans réécriture",
                "Column Mapping: Évolution de schéma sans impact",
                "Time Travel: Accès aux versions historiques"
            ]
            
            for feature in optimization_features:
                print(f"   ✨ {feature}")
            
            # Simulation des optimisations
            """
            # Optimisations réelles (décommenté si Databricks configuré):
            
            # Optimize avec Z-Ordering
            spark.sql('''
                OPTIMIZE customer_analytics.gold.customer_360 
                ZORDER BY (customer_segment, region, tier)
            ''')
            
            # Vacuum pour nettoyer les anciens fichiers
            spark.sql('''
                VACUUM customer_analytics.gold.customer_360 
                RETAIN 168 HOURS
            ''')
            
            # Analyse des statistiques de table
            spark.sql('''
                ANALYZE TABLE customer_analytics.gold.customer_360 
                COMPUTE STATISTICS FOR ALL COLUMNS
            ''')
            """
            
            print("   📊 OPTIMIZE + ZORDER BY + VACUUM simulés")
            
        except Exception as e:
            print(f"⚠️ Databricks non configuré: {e}")
        
        # 5. ANALYTICS QUERIES UNITY CATALOG
        print("\n📊 Requêtes Analytics Unity Catalog:")
        
        unity_queries = [
            """
            -- Customer Segmentation Analysis
            SELECT customer_segment, clv_segment, region,
                   COUNT(*) as customer_count,
                   AVG(lifetime_value) as avg_lifetime_value,
                   AVG(total_interactions) as avg_interactions
            FROM customer_analytics.gold.customer_360
            GROUP BY customer_segment, clv_segment, region
            ORDER BY avg_lifetime_value DESC;
            """,
            
            """
            -- Channel Effectiveness
            SELECT explode(channels_used) as channel,
                   COUNT(DISTINCT customer_id) as unique_customers,
                   AVG(lifetime_value) as avg_clv_by_channel
            FROM customer_analytics.gold.customer_360
            WHERE channels_used IS NOT NULL
            GROUP BY channel
            ORDER BY avg_clv_by_channel DESC;
            """,
            
            """
            -- Time Travel Analysis (Delta Lake)
            SELECT COUNT(*) as current_customers
            FROM customer_analytics.gold.customer_360 
            VERSION AS OF 0;  -- Version actuelle
            
            SELECT COUNT(*) as customers_yesterday  
            FROM customer_analytics.gold.customer_360
            TIMESTAMP AS OF current_timestamp() - INTERVAL 1 DAY;
            """
        ]
        
        for i, query in enumerate(unity_queries, 1):
            print(f"\n📋 Requête Unity Catalog {i}:")
            print(query.strip())
        
        print("\n✅ Exemple Databricks Unity Catalog terminé!")
        
    except Exception as e:
        logger.error(f"Erreur dans l'exemple Databricks: {e}")
        print(f"❌ Erreur: {e}")
    
    finally:
        spark.stop()

def example_advanced_3_iceberg_lakehouse():
    """
    Exemple Avancé 3: Apache Iceberg Lakehouse avec Time Travel
    """
    print("\n🚀 === EXEMPLE AVANCÉ 3: Apache Iceberg Lakehouse ===")
    
    spark = PySparkETLConfig.get_spark_session("Advanced-Iceberg-ETL")
    
    try:
        # 1. DONNÉES IoT POUR ICEBERG
        print("\n🌐 Données IoT pour démonstration Iceberg...")
        
        # Simuler des données IoT de capteurs
        from datetime import datetime, timedelta
        import random
        
        # Générateur de données IoT
        def generate_iot_data(num_records=1000):
            base_time = datetime(2024, 1, 1)
            devices = [f"DEVICE_{i:03d}" for i in range(1, 21)]  # 20 devices
            sensors = ["temperature", "humidity", "pressure", "vibration"]
            locations = ["warehouse_a", "warehouse_b", "factory_1", "factory_2"]
            
            data = []
            for i in range(num_records):
                timestamp = base_time + timedelta(minutes=i)
                device_id = random.choice(devices)
                sensor_type = random.choice(sensors)
                location = random.choice(locations)
                
                # Valeurs réalistes selon le type de capteur
                if sensor_type == "temperature":
                    value = random.uniform(18.0, 25.0)
                elif sensor_type == "humidity":
                    value = random.uniform(30.0, 70.0)
                elif sensor_type == "pressure":
                    value = random.uniform(990.0, 1010.0)
                else:  # vibration
                    value = random.uniform(0.1, 2.0)
                
                data.append((
                    f"READING_{i:06d}",
                    timestamp.strftime("%Y-%m-%d %H:%M:%S"),
                    device_id,
                    sensor_type,
                    location,
                    value,
                    random.choice(["normal", "warning", "critical"]),
                    random.uniform(95.0, 100.0)  # quality score
                ))
            
            return data
        
        # Générer les données
        iot_data = generate_iot_data(500)
        
        iot_schema = StructType([
            StructField("reading_id", StringType(), False),
            StructField("timestamp", StringType(), True),
            StructField("device_id", StringType(), True),
            StructField("sensor_type", StringType(), True),
            StructField("location", StringType(), True),
            StructField("value", DoubleType(), True),
            StructField("status", StringType(), True),
            StructField("quality_score", DoubleType(), True)
        ])
        
        df_iot = spark.createDataFrame(iot_data, iot_schema)
        df_iot = df_iot.withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss")) \
                       .withColumn("date", to_date(col("timestamp"))) \
                       .withColumn("hour", hour(col("timestamp")))
        
        print(f"🌐 {df_iot.count()} lectures IoT générées")
        print("📊 Aperçu des données IoT:")
        df_iot.show(5, truncate=False)
        
        # 2. ICEBERG TABLE CREATION
        print("\n❄️ Création de table Iceberg...")
        
        try:
            iceberg_loader = LoaderFactory.create_loader('iceberg', spark)
            
            print("⚠️ Configuration Iceberg requise:")
            print("   - ICEBERG_CATALOG_TYPE=hadoop|hive|rest")
            print("   - ICEBERG_WAREHOUSE_PATH=/path/to/warehouse")
            print("   - Spark avec extensions Iceberg")
            
            # Configuration de partitioning Iceberg avancé
            partition_spec = [
                {"name": "date_partition", "expr": "days(date)"},
                {"name": "location_partition", "expr": "location"},
                {"name": "hour_partition", "expr": "hours(timestamp)"}
            ]
            
            table_properties = {
                "write.format.default": "parquet",
                "write.parquet.compression-codec": "snappy",
                "write.metadata.compression-codec": "gzip",
                "write.target-file-size-bytes": "134217728",  # 128MB
                "history.expire.min-snapshots-to-keep": "5",
                "history.expire.max-snapshot-age-ms": "604800000"  # 7 jours
            }
            
            # Simulation création table Iceberg
            print("\n📋 Création table Iceberg (simulation):")
            print("   Table: iceberg.iot_readings")
            print("   Partitions: date (daily), location, hour")
            print("   Format: Parquet avec compression Snappy")
            print("   Retention: 7 jours d'historique")
            
            """
            # Création réelle (décommenté si Iceberg configuré):
            success = iceberg_loader.create_iceberg_table(
                df_iot,
                "iot_readings",
                load_type='create_table',
                partition_by=['date', 'location'],
                table_properties=table_properties,
                mode='create_and_load'
            )
            """
            
            print("✅ Simulation création Iceberg terminée")
            
        except Exception as e:
            print(f"⚠️ Iceberg non configuré: {e}")
        
        # 3. TIME TRAVEL ET VERSIONING
        print("\n⏰ Capacités Time Travel Iceberg...")
        
        # Simuler plusieurs versions de données
        time_travel_demos = [
            {
                "description": "Version initiale (snapshot 1)",
                "data": "Données IoT du 1er janvier",
                "command": "SELECT * FROM iceberg.iot_readings VERSION AS OF 1"
            },
            {
                "description": "Après ajout données (snapshot 2)", 
                "data": "Ajout données du 2 janvier",
                "command": "SELECT * FROM iceberg.iot_readings VERSION AS OF 2"
            },
            {
                "description": "Après correction erreurs (snapshot 3)",
                "data": "Correction des lectures défectueuses",
                "command": "SELECT * FROM iceberg.iot_readings VERSION AS OF 3"
            },
            {
                "description": "État à un timestamp spécifique",
                "data": "Données telles qu'elles étaient hier",
                "command": "SELECT * FROM iceberg.iot_readings TIMESTAMP AS OF '2024-01-15 10:00:00'"
            }
        ]
        
        for i, demo in enumerate(time_travel_demos, 1):
            print(f"\n📸 Snapshot {i}: {demo['description']}")
            print(f"   📊 {demo['data']}")
            print(f"   🔍 {demo['command']}")
        
        # 4. INCREMENTAL PROCESSING
        print("\n📈 Traitement incrémental avec Iceberg...")
        
        # Simuler un traitement incrémental
        incremental_features = [
            "Lecture des changements entre snapshots",
            "Identification des nouvelles données seulement", 
            "Optimisation des requêtes avec predicate pushdown",
            "Compaction automatique des fichiers",
            "Évolution de schéma sans interruption"
        ]
        
        for feature in incremental_features:
            print(f"   ⚡ {feature}")
        
        # Exemple de requête incrémentale
        incremental_queries = [
            """
            -- Lecture incrémentale entre snapshots
            SELECT * FROM iceberg.iot_readings
            WHERE _iceberg_snapshot_id BETWEEN 1 AND 3;
            """,
            
            """
            -- Nouveaux enregistrements depuis hier
            SELECT * FROM iceberg.iot_readings
            WHERE timestamp >= current_timestamp() - INTERVAL 1 DAY
            AND _iceberg_file_path NOT IN (
                SELECT DISTINCT _iceberg_file_path 
                FROM iceberg.iot_readings 
                TIMESTAMP AS OF current_timestamp() - INTERVAL 1 DAY
            );
            """,
            
            """
            -- Analyse des métadonnées Iceberg
            SELECT snapshot_id, summary, timestamp_ms
            FROM iceberg.iot_readings.snapshots
            ORDER BY timestamp_ms DESC;
            """
        ]
        
        for i, query in enumerate(incremental_queries, 1):
            print(f"\n📋 Requête Incrémentale {i}:")
            print(query.strip())
        
        # 5. MAINTENANCE ICEBERG
        print("\n🔧 Maintenance et optimisations Iceberg...")
        
        maintenance_operations = [
            "Expire snapshots anciens (> 7 jours)",
            "Remove orphan files (fichiers non référencés)",
            "Rewrite data files (compaction)",
            "Update statistics (optimisation des requêtes)",
            "Rewrite manifests (métadonnées)",
            "Migrate legacy tables vers Iceberg"
        ]
        
        for operation in maintenance_operations:
            print(f"   🛠️ {operation}")
        
        # Simulation maintenance
        """
        # Maintenance réelle (décommenté si Iceberg configuré):
        iceberg_loader.perform_iceberg_maintenance(
            "iot_readings",
            load_type='maintenance',
            expire_snapshots=True,
            snapshot_retention_days=7,
            remove_orphan_files=True,
            rewrite_data_files=True
        )
        """
        print("   📊 Simulation maintenance Iceberg effectuée")
        
        # 6. ANALYTICS ICEBERG
        print("\n📊 Analytics avancées avec Iceberg...")
        
        # Agrégation des données IoT
        analytics_df = df_iot.groupBy("location", "sensor_type", "date") \
                             .agg(
                                 avg("value").alias("avg_value"),
                                 min("value").alias("min_value"),
                                 max("value").alias("max_value"),
                                 count("reading_id").alias("reading_count"),
                                 avg("quality_score").alias("avg_quality"),
                                 sum(when(col("status") == "critical", 1).otherwise(0)).alias("critical_alerts")
                             )
        
        print("📈 Analytics IoT par location/sensor/date:")
        analytics_df.show(10, truncate=False)
        
        # Requêtes analytics Iceberg
        iceberg_analytics = [
            """
            -- Tendances par capteur avec time travel
            WITH current_data AS (
                SELECT sensor_type, location, AVG(value) as current_avg
                FROM iceberg.iot_readings 
                GROUP BY sensor_type, location
            ),
            historical_data AS (
                SELECT sensor_type, location, AVG(value) as historical_avg
                FROM iceberg.iot_readings 
                TIMESTAMP AS OF current_timestamp() - INTERVAL 7 DAYS
                GROUP BY sensor_type, location
            )
            SELECT c.sensor_type, c.location,
                   c.current_avg,
                   h.historical_avg,
                   ((c.current_avg - h.historical_avg) / h.historical_avg * 100) as pct_change
            FROM current_data c
            JOIN historical_data h ON c.sensor_type = h.sensor_type 
                                  AND c.location = h.location;
            """,
            
            """
            -- Alertes critiques avec historique
            SELECT date, location, sensor_type,
                   COUNT(*) as critical_count,
                   MAX(value) as max_critical_value
            FROM iceberg.iot_readings
            WHERE status = 'critical'
            GROUP BY date, location, sensor_type
            HAVING COUNT(*) > 5
            ORDER BY date DESC, critical_count DESC;
            """,
            
            """
            -- Évolution de la qualité par device
            SELECT device_id,
                   AVG(quality_score) as avg_quality,
                   MIN(quality_score) as min_quality,
                   COUNT(CASE WHEN quality_score < 97 THEN 1 END) as low_quality_count
            FROM iceberg.iot_readings
            WHERE date >= current_date() - 30
            GROUP BY device_id
            ORDER BY avg_quality ASC;
            """
        ]
        
        for i, query in enumerate(iceberg_analytics, 1):
            print(f"\n📋 Analytics Iceberg {i}:")
            print(query.strip())
        
        print("\n✅ Exemple Iceberg Lakehouse terminé!")
        
    except Exception as e:
        logger.error(f"Erreur dans l'exemple Iceberg: {e}")
        print(f"❌ Erreur: {e}")
    
    finally:
        spark.stop()

def example_advanced_4_multi_platform_pipeline():
    """
    Exemple Avancé 4: Pipeline multi-plateforme (Snowflake + Databricks + Iceberg)
    """
    print("\n🚀 === EXEMPLE AVANCÉ 4: Pipeline Multi-Plateforme ===")
    
    spark = PySparkETLConfig.get_spark_session("Multi-Platform-Pipeline")
    
    try:
        print("\n🌐 Architecture Multi-Plateforme:")
        print("   📊 Snowflake: Data Warehouse (OLAP)")
        print("   🔥 Databricks: ML/Analytics Platform")
        print("   ❄️ Iceberg: Data Lake (Storage + Metadata)")
        print("   ⚡ Spark: Moteur de traitement unifié")
        
        # 1. DONNÉES MULTI-SOURCES
        print("\n📋 Simulation de sources diverses...")
        
        # Source 1: Données transactionnelles (pour Snowflake)
        transactions = [
            ("TXN001", "2024-01-15", "CUST001", "PROD_A", 1500.0, "completed"),
            ("TXN002", "2024-01-16", "CUST002", "PROD_B", 800.0, "completed"),
            ("TXN003", "2024-01-17", "CUST001", "PROD_C", 2200.0, "pending"),
            ("TXN004", "2024-01-18", "CUST003", "PROD_A", 1200.0, "completed"),
            ("TXN005", "2024-01-19", "CUST002", "PROD_D", 950.0, "completed"),
        ]
        
        # Source 2: Données comportementales (pour Databricks ML)
        behaviors = [
            ("CUST001", "2024-01-15", "login", "mobile", 5.2),
            ("CUST001", "2024-01-15", "search", "mobile", 2.1),
            ("CUST001", "2024-01-15", "purchase", "mobile", 12.5),
            ("CUST002", "2024-01-16", "login", "web", 3.8),
            ("CUST002", "2024-01-16", "browse", "web", 8.7),
            ("CUST003", "2024-01-17", "login", "mobile", 2.9),
        ]
        
        # Source 3: Données temporelles (pour Iceberg)
        timeseries = [
            ("2024-01-15 10:00:00", "metric_A", 45.2, "system_1"),
            ("2024-01-15 11:00:00", "metric_A", 48.7, "system_1"),
            ("2024-01-15 12:00:00", "metric_B", 152.3, "system_2"),
            ("2024-01-15 13:00:00", "metric_C", 89.1, "system_3"),
            ("2024-01-15 14:00:00", "metric_A", 52.8, "system_1"),
        ]
        
        print("   💳 Transactions → Snowflake (OLAP)")
        print("   🎯 Comportements → Databricks (ML)")
        print("   📈 Séries temporelles → Iceberg (Historique)")
        
        # 2. STRATÉGIE DE ROUTING
        print("\n🗺️ Stratégie de routage des données:")
        
        routing_strategy = {
            "Snowflake": {
                "use_cases": ["OLAP", "BI Reports", "Executive Dashboards"],
                "data_types": ["Transactions", "Aggregated metrics", "Financial data"],
                "optimizations": ["Columnar storage", "Compression", "Result caching"]
            },
            "Databricks": {
                "use_cases": ["ML Training", "Advanced Analytics", "Data Science"],
                "data_types": ["User behavior", "Feature engineering", "Model scoring"],
                "optimizations": ["Delta Lake", "Auto scaling", "MLflow integration"]
            },
            "Iceberg": {
                "use_cases": ["Long-term storage", "Time travel", "Audit trails"],
                "data_types": ["Historical data", "Time series", "Compliance data"],
                "optimizations": ["Schema evolution", "Partition pruning", "Incremental reads"]
            }
        }
        
        for platform, details in routing_strategy.items():
            print(f"\n📊 {platform}:")
            print(f"   🎯 Use cases: {', '.join(details['use_cases'])}")
            print(f"   📊 Data types: {', '.join(details['data_types'])}")
            print(f"   ⚡ Optimizations: {', '.join(details['optimizations'])}")
        
        # 3. ORCHESTRATION INTER-PLATEFORMES
        print("\n🎼 Orchestration inter-plateformes:")
        
        orchestration_pattern = [
            "1. Ingestion → Iceberg (Raw layer)",
            "2. Validation & Cleaning → Iceberg (Bronze)",
            "3. Feature Engineering → Databricks (Silver)",
            "4. ML Model Training → Databricks (MLflow)",
            "5. Aggregations → Snowflake (Gold/Marts)",
            "6. BI & Reporting → Snowflake (Consumption)"
        ]
        
        for step in orchestration_pattern:
            print(f"   {step}")
        
        # 4. DATA SHARING STRATEGIES
        print("\n🔄 Stratégies de partage de données:")
        
        sharing_strategies = [
            "Delta Sharing: Databricks → Snowflake (tables partagées)",
            "Iceberg REST Catalog: Métadonnées centralisées",
            "S3/ADLS: Stockage commun avec formats ouverts",
            "Snowflake External Tables: Lecture Iceberg depuis Snowflake",
            "Databricks Partner Connect: Intégration native Snowflake"
        ]
        
        for strategy in sharing_strategies:
            print(f"   🔗 {strategy}")
        
        # 5. EXEMPLE CONCRET DE PIPELINE
        print("\n🔧 Exemple concret de pipeline multi-plateforme:")
        
        pipeline_steps = [
            {
                "step": "Ingestion Raw",
                "platform": "Iceberg",
                "description": "Stockage brut avec versioning",
                "code": """
                iceberg_loader.load_to_iceberg_table(
                    raw_df, "raw_transactions",
                    partition_by=['date'],
                    table_properties={'retention.days': '2555'}  # 7 ans
                )
                """
            },
            {
                "step": "Feature Engineering", 
                "platform": "Databricks",
                "description": "Préparation features ML",
                "code": """
                # Feature engineering pour ML
                features_df = spark.sql('''
                    SELECT customer_id,
                           COUNT(*) as transaction_count,
                           AVG(amount) as avg_amount,
                           MAX(amount) as max_amount,
                           DATEDIFF(CURRENT_DATE, MAX(date)) as days_since_last
                    FROM iceberg.raw_transactions 
                    GROUP BY customer_id
                ''')
                
                databricks_loader.load_to_unity_catalog(
                    features_df, "ml.features.customer_features"
                )
                """
            },
            {
                "step": "Business Intelligence",
                "platform": "Snowflake", 
                "description": "Agrégations pour BI",
                "code": """
                # Agrégations pour BI/reporting
                bi_df = spark.sql('''
                    SELECT DATE_TRUNC('month', date) as month,
                           product_id,
                           SUM(amount) as monthly_revenue,
                           COUNT(*) as transaction_count
                    FROM iceberg.raw_transactions
                    WHERE status = 'completed'
                    GROUP BY month, product_id
                ''')
                
                snowflake_loader.load_to_snowflake(
                    bi_df, "MONTHLY_PRODUCT_REVENUE",
                    mode='merge', merge_keys=['month', 'product_id']
                )
                """
            }
        ]
        
        for step in pipeline_steps:
            print(f"\n📋 {step['step']} ({step['platform']}):")
            print(f"   📝 {step['description']}")
            print(f"   💻 Code exemple:")
            for line in step['code'].strip().split('\n'):
                print(f"      {line}")
        
        # 6. MONITORING ET GOVERNANCE
        print("\n📊 Monitoring et Governance multi-plateforme:")
        
        governance_aspects = [
            "Data Lineage: Traçabilité inter-plateformes",
            "Schema Registry: Évolution cohérente des schémas", 
            "Data Quality: Règles appliquées uniformément",
            "Access Control: Permissions centralisées",
            "Cost Monitoring: Suivi par plateforme et use case",
            "Performance: SLA par type de workload"
        ]
        
        for aspect in governance_aspects:
            print(f"   🛡️ {aspect}")
        
        # 7. CHOIX TECHNOLOGIQUE
        print("\n🎯 Guide de choix technologique:")
        
        decision_matrix = """
        +------------------+------------+-------------+----------+
        | Use Case         | Snowflake  | Databricks  | Iceberg  |
        +------------------+------------+-------------+----------+
        | BI/Reporting     |    ⭐⭐⭐    |     ⭐⭐     |    ⭐     |
        | ML/Data Science  |     ⭐      |    ⭐⭐⭐     |    ⭐⭐    |
        | Real-time        |     ⭐      |    ⭐⭐⭐     |    ⭐⭐    |
        | Cost (Storage)   |     ⭐⭐     |     ⭐⭐     |   ⭐⭐⭐   |
        | Schema Evolution |     ⭐⭐     |    ⭐⭐⭐     |   ⭐⭐⭐   |
        | Time Travel      |     ⭐⭐     |    ⭐⭐⭐     |   ⭐⭐⭐   |
        | Compliance       |    ⭐⭐⭐    |    ⭐⭐⭐     |   ⭐⭐⭐   |
        +------------------+------------+-------------+----------+
        """
        
        print(decision_matrix)
        
        # 8. RECOMMANDATIONS
        print("\n💡 Recommandations d'architecture:")
        
        recommendations = [
            "🎯 Commencer par un use case spécifique",
            "📊 Utiliser Iceberg comme stockage unifié",
            "🔄 Implémenter Delta Sharing pour l'interopérabilité",
            "⚡ Optimiser les coûts avec tiering intelligent",
            "🛡️ Centraliser la governance via Unity Catalog",
            "📈 Monitorer les performances cross-platform",
            "🔄 Automatiser les workflows avec Airflow/Prefect"
        ]
        
        for rec in recommendations:
            print(f"   {rec}")
        
        print("\n✅ Exemple Pipeline Multi-Plateforme terminé!")
        
    except Exception as e:
        logger.error(f"Erreur dans l'exemple multi-plateforme: {e}")
        print(f"❌ Erreur: {e}")
    
    finally:
        spark.stop()

def run_all_advanced_examples():
    """Exécuter tous les exemples avancés"""
    print("🌟 === SUITE D'EXEMPLES AVANCÉS PYSPARK ETL ===")
    print("Démonstration des connecteurs enterprise : Snowflake, Databricks, Iceberg")
    
    examples = [
        ("Snowflake ETL", example_advanced_1_snowflake_etl),
        ("Databricks Unity Catalog", example_advanced_2_databricks_unity_catalog),
        ("Iceberg Lakehouse", example_advanced_3_iceberg_lakehouse),
        ("Pipeline Multi-Plateforme", example_advanced_4_multi_platform_pipeline)
    ]
    
    print(f"\n📋 {len(examples)} exemples avancés disponibles:")
    for i, (name, _) in enumerate(examples, 1):
        print(f"   {i}. {name}")
    
    print("\n" + "="*60)
    
    for i, (name, example_func) in enumerate(examples, 1):
        print(f"\n🎯 Exemple Avancé {i}: {name}")
        print("-" * 50)
        
        try:
            example_func()
            print(f"✅ Exemple avancé {i} terminé avec succès!")
        except Exception as e:
            print(f"❌ Erreur dans l'exemple avancé {i}: {e}")
        
        print("-" * 50)
        
        # Pause entre les exemples
        if i < len(examples):
            time.sleep(3)
    
    print("\n🎉 Tous les exemples avancés terminés!")
    print("📚 Ces exemples nécessitent la configuration des plateformes respectives")

if __name__ == "__main__":
    print("🚀 Démarrage des exemples avancés PySpark ETL...")
    
    # Créer les répertoires nécessaires
    PySparkETLConfig.setup_directories()
    
    # Choix d'exemple
    import sys
    
    if len(sys.argv) > 1:
        example_num = int(sys.argv[1])
        examples = [
            example_advanced_1_snowflake_etl,
            example_advanced_2_databricks_unity_catalog,
            example_advanced_3_iceberg_lakehouse,
            example_advanced_4_multi_platform_pipeline
        ]
        
        if 1 <= example_num <= len(examples):
            examples[example_num - 1]()
        else:
            print(f"❌ Exemple {example_num} n'existe pas")
    else:
        # Exécuter tous les exemples avancés
        run_all_advanced_examples()
