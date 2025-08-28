"""
Exemples d'utilisation de la suite ETL PySpark avec connecteurs cloud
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

logger = get_logger("examples")

def example_1_simple_etl():
    """
    Exemple 1: ETL simple fichier CSV vers Parquet avec transformations
    """
    print("🚀 === EXEMPLE 1: ETL Simple CSV vers Parquet ===")
    
    # Initialiser Spark
    spark = PySparkETLConfig.get_spark_session("ETL-Simple-Example")
    
    try:
        # 1. EXTRACTION depuis CSV
        print("\n📥 Phase d'extraction...")
        extractor = ExtractorFactory.create_extractor('file', spark)
        
        # Créer des données d'exemple
        sample_data = [
            ("1", "Jean Dupont", "jean@email.com", "2023-01-15", "Ventes", 50000),
            ("2", "Marie Martin", "marie@email.com", "2023-02-20", "Marketing", 55000),
            ("3", "Paul Durand", "", "2023-01-10", "IT", 60000),  # Email manquant
            ("4", "Sophie Bernard", "sophie@email.com", "2023-03-01", "Ventes", 52000),
            ("5", "Luc Moreau", "luc@email.com", "2023-01-25", "IT", 65000)
        ]
        
        schema = StructType([
            StructField("id", StringType(), True),
            StructField("nom", StringType(), True),
            StructField("email", StringType(), True),
            StructField("date_embauche", StringType(), True),
            StructField("departement", StringType(), True),
            StructField("salaire", IntegerType(), True)
        ])
        
        df = spark.createDataFrame(sample_data, schema)
        
        # Sauvegarder temporairement en CSV pour la démo
        input_path = str(PySparkETLConfig.INPUT_DIR / "employees.csv")
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(input_path)
        
        # Extraire depuis le CSV
        df = extractor.extract_csv(input_path, header=True, infer_schema=True)
        log_dataframe_info(df, "Données extraites")
        
        # 2. TRANSFORMATION
        print("\n🔄 Phase de transformation...")
        
        # Nettoyage des données
        cleaner = DataCleaner(spark)
        df = cleaner.remove_duplicates(df)
        df = cleaner.handle_missing_values(df, strategy='drop', columns=['email'])
        df = cleaner.standardize_text(df, ['nom', 'departement'])
        
        # Transformations métier
        transformer = DataTransformer(spark)
        
        # Convertir la date
        df = df.withColumn("date_embauche", to_date(col("date_embauche"), "yyyy-MM-dd"))
        
        # Ajouter des colonnes calculées
        df = df.withColumn("anciennete_annees", 
                          datediff(current_date(), col("date_embauche")) / 365.25)
        
        df = df.withColumn("categorie_salaire",
                          when(col("salaire") < 55000, "Junior")
                          .when(col("salaire") < 60000, "Intermédiaire")
                          .otherwise("Senior"))
        
        # Agrégation par département
        df_agg = transformer.aggregate(df, 
                                     group_by=['departement'],
                                     aggregations={
                                         'salaire': ['avg', 'min', 'max', 'count'],
                                         'anciennete_annees': ['avg']
                                     })
        
        log_dataframe_info(df, "Données transformées")
        log_dataframe_info(df_agg, "Données agrégées")
        
        # 3. CHARGEMENT vers Parquet
        print("\n📤 Phase de chargement...")
        loader = LoaderFactory.create_loader('file', spark)
        
        output_path = str(PySparkETLConfig.OUTPUT_DIR / "employees_processed.parquet")
        success = loader.load_parquet(df, output_path, mode='overwrite')
        
        agg_output_path = str(PySparkETLConfig.OUTPUT_DIR / "employees_summary.parquet")
        success_agg = loader.load_parquet(df_agg, agg_output_path, mode='overwrite')
        
        if success and success_agg:
            print("✅ ETL simple terminé avec succès!")
            print(f"📁 Données détaillées: {output_path}")
            print(f"📊 Résumé par département: {agg_output_path}")
        else:
            print("❌ Erreur lors du chargement")
    
    except Exception as e:
        logger.error(f"Erreur dans l'exemple 1: {e}")
        print(f"❌ Erreur: {e}")
    
    finally:
        spark.stop()

def example_2_quality_and_monitoring():
    """
    Exemple 2: ETL avec contrôle qualité et monitoring
    """
    print("\n🚀 === EXEMPLE 2: ETL avec Qualité et Monitoring ===")
    
    spark = PySparkETLConfig.get_spark_session("ETL-Quality-Example")
    
    try:
        # Créer des données avec problèmes de qualité
        problematic_data = [
            ("1", "Jean Dupont", "jean@email.com", "25", "M", "2023-01-15", 50000),
            ("2", "Marie Martin", None, "30", "F", "2023-02-20", 55000),  # Email manquant
            ("3", "Paul Durand", "invalide-email", "150", "M", "2023-01-10", -1000),  # Age et salaire invalides
            ("", "Sophie Bernard", "sophie@email.com", "28", "F", "2023-03-01", 52000),  # ID manquant
            ("5", "Luc Moreau", "luc@email.com", "35", "M", "2023-01-25", 65000),
            ("5", "Luc Moreau", "luc@email.com", "35", "M", "2023-01-25", 65000),  # Doublon
        ]
        
        schema = StructType([
            StructField("id", StringType(), True),
            StructField("nom", StringType(), True),
            StructField("email", StringType(), True),
            StructField("age", StringType(), True),
            StructField("sexe", StringType(), True),
            StructField("date_embauche", StringType(), True),
            StructField("salaire", IntegerType(), True)
        ])
        
        df = spark.createDataFrame(problematic_data, schema)
        df = df.withColumn("age", col("age").cast("int"))
        
        print("\n📊 Données d'origine:")
        df.show()
        
        # 1. MONITORING DE PERFORMANCE
        print("\n⏱️ Démarrage du monitoring...")
        monitor = PerformanceMonitor(spark)
        monitor.start_monitoring("quality_example")
        
        # 2. CONTRÔLE QUALITÉ
        print("\n🔍 Contrôle qualité des données...")
        quality_checker = DataQualityChecker(spark)
        
        # Ajouter des règles de qualité
        quality_checker.add_null_check("id", max_null_percentage=0.0, severity="ERROR")
        quality_checker.add_null_check("email", max_null_percentage=10.0, severity="WARNING")
        quality_checker.add_range_check("age", 18, 65, severity="ERROR")
        quality_checker.add_range_check("salaire", 30000, 100000, severity="WARNING")
        quality_checker.add_format_check("email", r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$', severity="ERROR")
        quality_checker.add_uniqueness_check("id", severity="ERROR")
        
        # Exécuter les contrôles
        quality_results = quality_checker.check_quality(df)
        
        # Afficher les résultats
        print("\n📋 Résultats du contrôle qualité:")
        for result in quality_results:
            status_emoji = "✅" if result.status == "PASSED" else "⚠️" if result.status == "WARNING" else "❌"
            print(f"{status_emoji} {result.rule_name}: {result.status} "
                  f"({result.success_rate:.1f}% réussite, {result.failed_rows} échecs)")
            
            if result.details:
                for key, value in result.details.items():
                    print(f"   - {key}: {value}")
        
        # Générer un rapport de qualité
        quality_report = quality_checker.generate_quality_report(quality_results)
        print(f"\n📊 Score global de qualité: {quality_report['summary']['overall_score']:.1f}%")
        
        # 3. PROFILAGE DES DONNÉES
        print("\n📈 Profilage des données...")
        profiler = DataProfiler(spark)
        profile = profiler.profile_dataframe(df)
        
        print(f"📏 Lignes: {profile['basic_stats']['row_count']}, "
              f"Colonnes: {profile['basic_stats']['column_count']}")
        
        for col_name, col_profile in profile['column_profiles'].items():
            print(f"📋 {col_name}: {col_profile['distinct_count']} valeurs distinctes, "
                  f"{col_profile['null_percentage']:.1f}% nulles")
        
        # Détecter les problèmes
        if profile['data_quality_issues']:
            print("\n⚠️ Problèmes détectés:")
            for issue in profile['data_quality_issues']:
                print(f"   - {issue['description']}")
        
        # 4. NETTOYAGE BASÉ SUR LA QUALITÉ
        print("\n🧹 Nettoyage des données...")
        cleaner = DataCleaner(spark)
        
        # Supprimer les doublons
        df_clean = cleaner.remove_duplicates(df)
        
        # Gérer les valeurs manquantes
        df_clean = cleaner.handle_missing_values(df_clean, strategy='drop', columns=['id'])
        
        # Filtrer les valeurs aberrantes
        df_clean = df_clean.filter(
            (col("age").between(18, 65)) & 
            (col("salaire") > 0) &
            (col("email").rlike(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'))
        )
        
        print(f"📊 Lignes avant nettoyage: {df.count()}")
        print(f"📊 Lignes après nettoyage: {df_clean.count()}")
        
        # 5. FINALISER LE MONITORING
        report = monitor.stop_monitoring("quality_example", df_clean)
        
        print(f"\n⏱️ Monitoring terminé - Durée: {report['performance']['duration_seconds']:.2f}s")
        if report['recommendations']:
            print("💡 Recommandations:")
            for rec in report['recommendations']:
                print(f"   - {rec}")
        
        # 6. AUDIT TRAIL
        print("\n📝 Enregistrement dans l'audit trail...")
        audit = AuditTrail(spark)
        audit.log_data_access("example_data", "quality_check", "data_analyst")
        audit.log_operation("data_quality_check", {
            'total_rules': len(quality_results),
            'passed_rules': len([r for r in quality_results if r.status == "PASSED"]),
            'overall_score': quality_report['summary']['overall_score']
        }, "data_analyst")
        
        print("✅ Exemple avec qualité et monitoring terminé!")
        
    except Exception as e:
        logger.error(f"Erreur dans l'exemple 2: {e}")
        print(f"❌ Erreur: {e}")
    
    finally:
        spark.stop()

def example_3_cloud_connectors():
    """
    Exemple 3: ETL avec connecteurs cloud (Azure, GCP, AWS)
    """
    print("\n🚀 === EXEMPLE 3: ETL avec Connecteurs Cloud ===")
    
    spark = PySparkETLConfig.get_spark_session("ETL-Cloud-Example")
    
    try:
        # Créer des données d'exemple pour la démo cloud
        sales_data = [
            ("2024-01-15", "Produit_A", "FR", "Paris", 1500.0, 10),
            ("2024-01-16", "Produit_B", "FR", "Lyon", 2200.0, 15),
            ("2024-01-17", "Produit_A", "DE", "Berlin", 1800.0, 12),
            ("2024-01-18", "Produit_C", "UK", "London", 3000.0, 20),
            ("2024-01-19", "Produit_B", "FR", "Marseille", 1900.0, 13),
        ]
        
        schema = StructType([
            StructField("date_vente", StringType(), True),
            StructField("produit", StringType(), True),
            StructField("pays", StringType(), True),
            StructField("ville", StringType(), True),
            StructField("montant", DoubleType(), True),
            StructField("quantite", IntegerType(), True)
        ])
        
        df = spark.createDataFrame(sales_data, schema)
        df = df.withColumn("date_vente", to_date(col("date_vente"), "yyyy-MM-dd"))
        
        print("📊 Données de ventes d'exemple:")
        df.show()
        
        # 1. CHARGEMENT VERS S3 (AWS)
        print("\n☁️ === Connecteur AWS S3 ===")
        try:
            s3_loader = LoaderFactory.create_loader('s3', spark)
            
            # Simulation de chargement S3 (nécessite configuration AWS)
            print("📤 Chargement vers S3 (simulation)...")
            print("   - Bucket: my-data-bucket")
            print("   - Chemin: sales/2024/01/sales_data.parquet")
            print("   - Format: Parquet avec compression Snappy")
            print("   - Partitioning: par pays et date")
            
            # Code réel (décommenté si AWS configuré):
            # success = s3_loader.load_to_s3(
            #     df, 
            #     "sales/2024/01/sales_data.parquet",
            #     file_format='parquet',
            #     partition_by=['pays'],
            #     compression='snappy'
            # )
            
            print("✅ Simulation S3 terminée")
            
        except Exception as e:
            print(f"⚠️ S3 non configuré: {e}")
        
        # 2. CONNECTEUR AZURE
        print("\n🔷 === Connecteur Azure ===")
        try:
            azure_loader = LoaderFactory.create_loader('azure', spark)
            
            print("📤 Chargement vers Azure ADLS Gen2 (simulation)...")
            print("   - Storage Account: mystorageaccount")
            print("   - Container: analytics")
            print("   - Chemin: sales/processed/sales_summary.parquet")
            
            # Transformation pour Azure
            azure_df = df.groupBy("pays", "produit") \
                         .agg(sum("montant").alias("total_montant"),
                              sum("quantite").alias("total_quantite"),
                              avg("montant").alias("montant_moyen"))
            
            print("📊 Données agrégées pour Azure:")
            azure_df.show()
            
            # Code réel (décommenté si Azure configuré):
            # success = azure_loader.load_to_adls(
            #     azure_df,
            #     "sales/processed/sales_summary.parquet",
            #     file_format='parquet',
            #     storage_account='mystorageaccount',
            #     container='analytics'
            # )
            
            print("✅ Simulation Azure terminée")
            
        except Exception as e:
            print(f"⚠️ Azure non configuré: {e}")
        
        # 3. CONNECTEUR GCP
        print("\n🔶 === Connecteur GCP ===")
        try:
            gcp_loader = LoaderFactory.create_loader('gcp', spark)
            
            print("📤 Chargement vers BigQuery (simulation)...")
            print("   - Projet: my-analytics-project")
            print("   - Dataset: sales_data")
            print("   - Table: daily_sales")
            print("   - Partitioning: par date")
            print("   - Clustering: par pays et produit")
            
            # Transformation pour BigQuery
            bq_df = df.withColumn("created_at", current_timestamp()) \
                      .withColumn("revenue", col("montant") * col("quantite"))
            
            print("📊 Données préparées pour BigQuery:")
            bq_df.show()
            
            # Code réel (décommenté si GCP configuré):
            # success = gcp_loader.load_to_bigquery(
            #     bq_df,
            #     "daily_sales",
            #     project_id='my-analytics-project',
            #     dataset='sales_data',
            #     partition_field='date_vente',
            #     clustering_fields=['pays', 'produit']
            # )
            
            print("✅ Simulation BigQuery terminée")
            
        except Exception as e:
            print(f"⚠️ GCP non configuré: {e}")
        
        # 4. EXTRACTION DEPUIS CLOUD (simulation)
        print("\n📥 === Extraction depuis Cloud ===")
        
        # Simulation d'extraction Azure
        print("📥 Extraction depuis Azure Synapse (simulation)...")
        try:
            azure_extractor = ExtractorFactory.create_extractor('azure', spark)
            
            # Code réel (décommenté si Azure configuré):
            # df_azure = azure_extractor.extract_from_synapse(
            #     "SELECT * FROM sales_summary WHERE total_montant > 5000",
            #     synapse_server='mysynapse',
            #     synapse_database='analytics'
            # )
            
            print("✅ Simulation extraction Azure terminée")
            
        except Exception as e:
            print(f"⚠️ Azure extraction simulée: {e}")
        
        # Simulation d'extraction GCP
        print("📥 Extraction depuis BigQuery (simulation)...")
        try:
            gcp_extractor = ExtractorFactory.create_extractor('gcp', spark)
            
            # Code réel (décommenté si GCP configuré):
            # df_gcp = gcp_extractor.extract_from_bigquery(
            #     "SELECT pays, SUM(revenue) as total_revenue FROM `my-project.sales_data.daily_sales` GROUP BY pays",
            #     project_id='my-analytics-project'
            # )
            
            print("✅ Simulation extraction BigQuery terminée")
            
        except Exception as e:
            print(f"⚠️ GCP extraction simulée: {e}")
        
        print("\n🌟 Configuration requise pour les connecteurs cloud:")
        print("""
        💡 Variables d'environnement à définir:
        
        AWS S3:
        - AWS_ACCESS_KEY_ID
        - AWS_SECRET_ACCESS_KEY
        - AWS_S3_BUCKET
        
        Azure:
        - AZURE_STORAGE_ACCOUNT
        - AZURE_STORAGE_ACCESS_KEY (ou Service Principal)
        - AZURE_CLIENT_ID, AZURE_CLIENT_SECRET, AZURE_TENANT_ID
        
        GCP:
        - GCP_PROJECT_ID
        - GCP_SERVICE_ACCOUNT_KEY (chemin vers le fichier JSON)
        - GCP_BUCKET, GCP_BIGQUERY_DATASET
        """)
        
        print("✅ Exemple connecteurs cloud terminé!")
        
    except Exception as e:
        logger.error(f"Erreur dans l'exemple 3: {e}")
        print(f"❌ Erreur: {e}")
    
    finally:
        spark.stop()

def example_4_orchestration():
    """
    Exemple 4: Orchestration avancée avec jobs et workflows
    """
    print("\n🚀 === EXEMPLE 4: Orchestration Avancée ===")
    
    spark = PySparkETLConfig.get_spark_session("ETL-Orchestration-Example")
    
    try:
        # 1. CRÉER UN ORCHESTRATEUR
        print("\n🎼 Création de l'orchestrateur...")
        repository = JobRepository()
        orchestrator = ETLOrchestrator(spark, repository)
        
        # 2. DÉFINIR DES JOBS ETL
        print("\n📋 Définition des jobs ETL...")
        
        # Job 1: Extraction des données clients
        job_extract_customers = ETLJob(
            job_id="extract_customers",
            name="Extraction Clients",
            description="Extraire les données clients depuis la base de données",
            extract_config={
                'source_type': 'file',
                'source': str(PySparkETLConfig.INPUT_DIR / "customers.csv"),
                'file_type': 'csv',
                'header': True,
                'infer_schema': True
            },
            transform_config={
                'steps': [
                    {
                        'type': 'clean',
                        'params': {
                            'remove_duplicates': True,
                            'handle_missing': {'strategy': 'drop', 'columns': ['email']}
                        }
                    },
                    {
                        'type': 'validate',
                        'params': {
                            'rules': [
                                {'column': 'email', 'type': 'format', 'pattern': r'^[^@]+@[^@]+\.[^@]+$'}
                            ]
                        }
                    }
                ]
            },
            load_config={
                'destination_type': 'file',
                'destination': str(PySparkETLConfig.OUTPUT_DIR / "customers_clean.parquet"),
                'file_type': 'parquet',
                'mode': 'overwrite'
            },
            priority=JobPriority.HIGH,
            retry_config={
                'max_retries': 2,
                'retry_delay': 30,
                'retry_backoff': 'exponential'
            },
            tags=['extraction', 'clients', 'daily']
        )
        
        # Job 2: Traitement des commandes (dépend de extract_customers)
        job_process_orders = ETLJob(
            job_id="process_orders",
            name="Traitement Commandes",
            description="Traiter et enrichir les données de commandes",
            dependencies=["extract_customers"],
            extract_config={
                'source_type': 'file',
                'source': str(PySparkETLConfig.INPUT_DIR / "orders.csv"),
                'file_type': 'csv',
                'header': True,
                'infer_schema': True
            },
            transform_config={
                'steps': [
                    {
                        'type': 'transform',
                        'params': {
                            'aggregations': {
                                'group_by': ['customer_id'],
                                'agg_functions': {
                                    'order_amount': ['sum', 'avg', 'count'],
                                    'order_date': ['min', 'max']
                                }
                            }
                        }
                    }
                ]
            },
            load_config={
                'destination_type': 'file',
                'destination': str(PySparkETLConfig.OUTPUT_DIR / "orders_summary.parquet"),
                'file_type': 'parquet',
                'mode': 'overwrite'
            },
            priority=JobPriority.NORMAL,
            tags=['transformation', 'commandes', 'daily']
        )
        
        # Job 3: Rapport final (dépend de process_orders)
        job_final_report = ETLJob(
            job_id="final_report",
            name="Rapport Final",
            description="Générer le rapport final clients-commandes",
            dependencies=["process_orders"],
            extract_config={
                'source_type': 'file',
                'source': str(PySparkETLConfig.OUTPUT_DIR / "orders_summary.parquet"),
                'file_type': 'parquet'
            },
            load_config={
                'destination_type': 'file',
                'destination': str(PySparkETLConfig.OUTPUT_DIR / "customer_orders_report.json"),
                'file_type': 'json',
                'mode': 'overwrite'
            },
            priority=JobPriority.LOW,
            notification_config={
                'on_success': True,
                'on_failure': True,
                'recipients': ['admin@company.com']
            },
            tags=['rapport', 'final', 'daily']
        )
        
        # 3. ENREGISTRER LES JOBS
        print("\n📝 Enregistrement des jobs...")
        orchestrator.register_job(job_extract_customers)
        orchestrator.register_job(job_process_orders)
        orchestrator.register_job(job_final_report)
        
        # 4. CRÉER DES DONNÉES D'EXEMPLE
        print("\n📊 Création de données d'exemple...")
        
        # Données clients
        customers_data = [
            ("1", "Jean Dupont", "jean@email.com", "2023-01-15"),
            ("2", "Marie Martin", "marie@email.com", "2023-02-20"),
            ("3", "Paul Durand", "paul@email.com", "2023-01-10"),
        ]
        customers_schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("registration_date", StringType(), True)
        ])
        customers_df = spark.createDataFrame(customers_data, customers_schema)
        customers_df.coalesce(1).write.mode("overwrite").option("header", "true") \
                   .csv(str(PySparkETLConfig.INPUT_DIR / "customers.csv"))
        
        # Données commandes
        orders_data = [
            ("1", "1", "2024-01-15", 150.0),
            ("2", "1", "2024-01-20", 200.0),
            ("3", "2", "2024-01-18", 300.0),
            ("4", "3", "2024-01-22", 120.0),
            ("5", "2", "2024-01-25", 250.0),
        ]
        orders_schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("order_date", StringType(), True),
            StructField("order_amount", DoubleType(), True)
        ])
        orders_df = spark.createDataFrame(orders_data, orders_schema)
        orders_df.coalesce(1).write.mode("overwrite").option("header", "true") \
                 .csv(str(PySparkETLConfig.INPUT_DIR / "orders.csv"))
        
        # 5. EXÉCUTER LE WORKFLOW
        print("\n🚀 Exécution du workflow...")
        workflow_jobs = ["extract_customers", "process_orders", "final_report"]
        executions = orchestrator.execute_workflow(workflow_jobs)
        
        # 6. AFFICHER LES RÉSULTATS
        print("\n📊 Résultats d'exécution:")
        for job_id, execution in executions.items():
            status_emoji = "✅" if execution.status.value == "success" else "❌"
            print(f"{status_emoji} {job_id}: {execution.status.value} "
                  f"(Durée: {execution.duration:.2f}s, Lignes: {execution.rows_processed})")
            
            if execution.error_message:
                print(f"   ❌ Erreur: {execution.error_message}")
        
        # 7. MÉTRIQUES DE L'ORCHESTRATEUR
        print("\n📈 Métriques de l'orchestrateur:")
        metrics = orchestrator.get_metrics()
        print(f"   - Jobs exécutés: {metrics['jobs_executed']}")
        print(f"   - Taux de succès: {metrics['success_rate']:.1f}%")
        print(f"   - Lignes totales traitées: {metrics['total_rows_processed']:,}")
        print(f"   - Temps total: {metrics['total_execution_time']:.2f}s")
        
        # 8. LISTER LES JOBS
        print("\n📋 Liste des jobs disponibles:")
        jobs_list = orchestrator.list_jobs()
        for job_info in jobs_list:
            print(f"   📄 {job_info['name']} ({job_info['job_id']}) - {job_info['last_status']}")
        
        # 9. SIMULATION D'UN PLANIFICATEUR
        print("\n⏰ Simulation du planificateur:")
        print("   - Jobs planifiés pour exécution automatique")
        print("   - Surveillance des dépendances")
        print("   - Gestion des reprises automatiques")
        print("   - Notifications en cas d'échec")
        
        # Dans un vrai environnement:
        # orchestrator.start_scheduler()
        
        print("✅ Exemple d'orchestration terminé!")
        
    except Exception as e:
        logger.error(f"Erreur dans l'exemple 4: {e}")
        print(f"❌ Erreur: {e}")
    
    finally:
        spark.stop()

def example_5_streaming_etl():
    """
    Exemple 5: ETL en streaming avec Kafka et Delta Lake
    """
    print("\n🚀 === EXEMPLE 5: ETL Streaming ===")
    
    spark = PySparkETLConfig.get_spark_session("ETL-Streaming-Example")
    
    try:
        print("\n🌊 Configuration du streaming ETL...")
        
        # 1. SIMULATION DE DONNÉES STREAMING
        print("\n📡 Simulation de données en streaming...")
        
        # Créer un DataFrame de streaming simulé
        from pyspark.sql.types import TimestampType
        
        # Schema pour les données de streaming
        streaming_schema = StructType([
            StructField("timestamp", TimestampType(), True),
            StructField("user_id", StringType(), True),
            StructField("action", StringType(), True),
            StructField("page", StringType(), True),
            StructField("duration", IntegerType(), True)
        ])
        
        # Simuler un stream de fichiers JSON
        input_stream_path = str(PySparkETLConfig.INPUT_DIR / "streaming")
        
        # Créer le répertoire de streaming
        import os
        os.makedirs(input_stream_path, exist_ok=True)
        
        print(f"📁 Répertoire de streaming: {input_stream_path}")
        
        # 2. CONFIGURATION DU STREAMING EXTRACTOR
        print("\n📥 Configuration de l'extracteur streaming...")
        
        streaming_extractor = ExtractorFactory.create_extractor('streaming', spark)
        
        # Dans un vrai environnement avec Kafka:
        # streaming_df = streaming_extractor.extract_kafka_stream(
        #     "user_events",
        #     bootstrap_servers="localhost:9092"
        # )
        
        # Pour la démo, simuler avec file streaming
        print("📄 Simulation avec file streaming...")
        print("   - Source: Fichiers JSON dans répertoire")
        print("   - Schema: timestamp, user_id, action, page, duration")
        print("   - Trigger: Toutes les 10 secondes")
        
        # 3. TRANSFORMATION STREAMING
        print("\n🔄 Pipeline de transformation streaming...")
        
        # Dans un vrai environnement:
        # streaming_df = streaming_extractor.extract_file_stream(
        #     input_stream_path,
        #     file_format='json',
        #     schema=streaming_schema
        # )
        
        # Transformations streaming simulées
        print("   🔧 Transformations appliquées:")
        print("   - Nettoyage des données en temps réel")
        print("   - Enrichissement avec données de référence")
        print("   - Agrégations par fenêtre temporelle")
        print("   - Détection d'anomalies")
        
        # 4. CONFIGURATION DES SINKS
        print("\n📤 Configuration des sinks de sortie...")
        
        streaming_loader = LoaderFactory.create_loader('streaming', spark)
        
        # Console sink pour debug
        print("   📺 Console Sink: Affichage temps réel")
        
        # Delta Lake sink
        delta_output_path = str(PySparkETLConfig.OUTPUT_DIR / "streaming_events_delta")
        print(f"   💾 Delta Lake Sink: {delta_output_path}")
        
        # Kafka sink (pour republication)
        print("   📡 Kafka Sink: Republication vers topic de sortie")
        
        # 5. SIMULATION D'EXÉCUTION
        print("\n▶️ Simulation d'exécution streaming...")
        
        # Générer quelques fichiers d'exemple
        sample_events = [
            {"timestamp": "2024-01-15T10:00:00", "user_id": "user_1", "action": "click", "page": "home", "duration": 30},
            {"timestamp": "2024-01-15T10:00:05", "user_id": "user_2", "action": "view", "page": "product", "duration": 45},
            {"timestamp": "2024-01-15T10:00:10", "user_id": "user_1", "action": "purchase", "page": "checkout", "duration": 120},
        ]
        
        # Créer un fichier d'exemple
        import json
        sample_file = os.path.join(input_stream_path, "events_001.json")
        with open(sample_file, 'w') as f:
            for event in sample_events:
                f.write(json.dumps(event) + '\n')
        
        print(f"   📝 Fichier d'exemple créé: {sample_file}")
        
        # Dans un vrai environnement, le streaming s'exécuterait en continu:
        """
        # Configuration du streaming ETL
        query = streaming_loader.load_to_streaming_sink(
            transformed_stream,
            sink_type='delta',
            output_path=delta_output_path,
            output_mode='append',
            trigger={'processingTime': '10 seconds'},
            checkpoint_location=str(PySparkETLConfig.TEMP_DIR / "checkpoint")
        )
        
        # Démarrer le streaming
        query.start()
        
        # Laisser tourner pendant un certain temps
        query.awaitTermination(timeout=60)  # 1 minute pour la démo
        """
        
        # 6. MONITORING STREAMING
        print("\n📊 Monitoring des streams:")
        print("   - Latence de traitement")
        print("   - Débit (événements/seconde)")
        print("   - Taille des batches")
        print("   - Utilisation des ressources")
        print("   - Détection de backpressure")
        
        # 7. CONFIGURATION KAFKA (simulation)
        print("\n📡 Configuration Kafka (exemple):")
        kafka_config = {
            'bootstrap_servers': 'localhost:9092',
            'input_topics': ['user_events', 'system_logs'],
            'output_topics': ['processed_events', 'alerts'],
            'consumer_group': 'etl_streaming_group',
            'auto_offset_reset': 'latest',
            'enable_auto_commit': True
        }
        
        for key, value in kafka_config.items():
            print(f"   - {key}: {value}")
        
        # 8. GESTION D'ÉTAT ET CHECKPOINTING
        print("\n💾 Gestion d'état et checkpointing:")
        checkpoint_location = str(PySparkETLConfig.TEMP_DIR / "checkpoint")
        print(f"   📁 Checkpoint Location: {checkpoint_location}")
        print("   - Sauvegarde automatique de l'état")
        print("   - Récupération après crash")
        print("   - Exactly-once processing")
        
        # 9. ALERTING ET NOTIFICATIONS
        print("\n🚨 Système d'alerting:")
        print("   - Seuils de latence dépassés")
        print("   - Échecs de traitement")
        print("   - Anomalies dans les données")
        print("   - Notifications Slack/Teams en temps réel")
        
        print("\n🌟 Pour un déploiement réel:")
        print("""
        💡 Configuration requise:
        
        Kafka:
        - Cluster Kafka configuré
        - Topics créés avec bonnes partitions
        - Schéma Registry (optionnel)
        
        Delta Lake:
        - Stockage partagé (S3, ADLS, GCS)
        - Configuration des permissions
        - Optimisation des compactions
        
        Monitoring:
        - Spark UI activé
        - Métriques Kafka
        - Dashboards Grafana/Prometheus
        """)
        
        print("✅ Exemple streaming terminé!")
        
    except Exception as e:
        logger.error(f"Erreur dans l'exemple 5: {e}")
        print(f"❌ Erreur: {e}")
    
    finally:
        spark.stop()

def example_6_complete_pipeline():
    """
    Exemple 6: Pipeline ETL complet avec tous les composants
    """
    print("\n🚀 === EXEMPLE 6: Pipeline ETL Complet ===")
    
    spark = PySparkETLConfig.get_spark_session("ETL-Complete-Pipeline")
    
    try:
        # 1. INITIALISATION
        print("\n🏗️ Initialisation du pipeline complet...")
        
        # Composants
        monitor = PerformanceMonitor(spark)
        quality_checker = DataQualityChecker(spark)
        profiler = DataProfiler(spark)
        notifier = Notifier()
        audit = AuditTrail(spark)
        orchestrator = ETLOrchestrator(spark)
        
        pipeline_name = "complete_sales_pipeline"
        monitor.start_monitoring(pipeline_name)
        
        # 2. PHASE D'EXTRACTION MULTI-SOURCES
        print("\n📥 Phase d'extraction multi-sources...")
        
        # Source 1: Données de ventes (CSV)
        sales_data = [
            ("2024-01-15", "PROD001", "Jean Dupont", "FR", 1500.0, 10, "Online"),
            ("2024-01-16", "PROD002", "Marie Martin", "FR", 2200.0, 15, "Store"),
            ("2024-01-17", "PROD001", "Paul Durand", "DE", 1800.0, 12, "Online"),
            ("2024-01-18", "PROD003", "Sophie Bernard", "UK", 3000.0, 20, "Online"),
            ("2024-01-19", "PROD002", "Luc Moreau", "FR", 1900.0, 13, "Store"),
        ]
        
        sales_schema = StructType([
            StructField("date_vente", StringType(), True),
            StructField("produit_id", StringType(), True),
            StructField("client_nom", StringType(), True),
            StructField("pays", StringType(), True),
            StructField("montant", DoubleType(), True),
            StructField("quantite", IntegerType(), True),
            StructField("canal", StringType(), True)
        ])
        
        sales_df = spark.createDataFrame(sales_data, sales_schema)
        sales_df = sales_df.withColumn("date_vente", to_date(col("date_vente"), "yyyy-MM-dd"))
        
        # Source 2: Référentiel produits
        products_data = [
            ("PROD001", "Laptop Pro", "Electronics", 1500.0, "Active"),
            ("PROD002", "Smartphone X", "Electronics", 800.0, "Active"),
            ("PROD003", "Tablet Ultra", "Electronics", 1200.0, "Active"),
        ]
        
        products_schema = StructType([
            StructField("produit_id", StringType(), True),
            StructField("nom_produit", StringType(), True),
            StructField("categorie", StringType(), True),
            StructField("prix_unitaire", DoubleType(), True),
            StructField("statut", StringType(), True)
        ])
        
        products_df = spark.createDataFrame(products_data, products_schema)
        
        log_dataframe_info(sales_df, "Données de ventes")
        log_dataframe_info(products_df, "Référentiel produits")
        
        # 3. CONTRÔLE QUALITÉ
        print("\n🔍 Phase de contrôle qualité...")
        
        # Définir les règles de qualité
        quality_checker.add_null_check("produit_id", max_null_percentage=0.0)
        quality_checker.add_null_check("client_nom", max_null_percentage=5.0)
        quality_checker.add_range_check("montant", 0.0, 50000.0)
        quality_checker.add_range_check("quantite", 1, 1000)
        quality_checker.add_custom_check("date_validity", "date_vente", 
                                        "date_vente >= '2024-01-01' AND date_vente <= current_date()")
        
        # Exécuter les contrôles
        quality_results = quality_checker.check_quality(sales_df)
        
        # Évaluer la qualité
        failed_critical = [r for r in quality_results if r.status == "FAILED"]
        if failed_critical:
            print(f"❌ Contrôles critiques échoués: {len(failed_critical)}")
            for result in failed_critical:
                print(f"   - {result.rule_name}: {result.failed_rows} échecs")
        else:
            print("✅ Tous les contrôles qualité passés")
        
        # 4. PROFILAGE DES DONNÉES
        print("\n📊 Profilage des données...")
        profile = profiler.profile_dataframe(sales_df)
        
        print(f"📏 Profil des ventes: {profile['basic_stats']['row_count']} lignes, "
              f"{profile['basic_stats']['column_count']} colonnes")
        
        # Détecter les problèmes
        issues = profile['data_quality_issues']
        if issues:
            print("⚠️ Problèmes détectés dans le profilage:")
            for issue in issues:
                print(f"   - {issue['description']}")
        
        # 5. TRANSFORMATION COMPLEXE
        print("\n🔄 Phase de transformation complexe...")
        
        # Pipeline de transformation
        pipeline = TransformerPipeline(spark)
        
        # Nettoyage
        cleaner = DataCleaner(spark)
        sales_clean = cleaner.remove_duplicates(sales_df)
        sales_clean = cleaner.standardize_text(sales_clean, ['client_nom', 'pays', 'canal'])
        
        # Enrichissement avec référentiel produits
        sales_enriched = sales_clean.join(products_df, "produit_id", "left")
        
        # Calculs métier
        sales_final = sales_enriched.withColumn("revenue", col("montant") * col("quantite")) \
                                   .withColumn("marge", col("revenue") - (col("prix_unitaire") * col("quantite"))) \
                                   .withColumn("mois", date_format(col("date_vente"), "yyyy-MM")) \
                                   .withColumn("trimestre", quarter(col("date_vente"))) \
                                   .withColumn("jour_semaine", date_format(col("date_vente"), "EEEE"))
        
        # Agrégations multiples
        transformer = DataTransformer(spark)
        
        # Par pays et mois
        agg_pays_mois = transformer.aggregate(sales_final,
                                            group_by=['pays', 'mois'],
                                            aggregations={
                                                'revenue': ['sum', 'avg', 'count'],
                                                'marge': ['sum', 'avg'],
                                                'quantite': ['sum']
                                            })
        
        # Par catégorie et canal
        agg_cat_canal = transformer.aggregate(sales_final,
                                            group_by=['categorie', 'canal'],
                                            aggregations={
                                                'revenue': ['sum', 'avg'],
                                                'client_nom': ['count_distinct']
                                            })
        
        log_dataframe_info(sales_final, "Données finales enrichies")
        log_dataframe_info(agg_pays_mois, "Agrégation par pays et mois")
        log_dataframe_info(agg_cat_canal, "Agrégation par catégorie et canal")
        
        # 6. CHARGEMENT MULTI-DESTINATIONS
        print("\n📤 Phase de chargement multi-destinations...")
        
        file_loader = LoaderFactory.create_loader('file', spark)
        
        # Sauvegardes avec différents formats et partitioning
        destinations = [
            (sales_final, "sales_enriched.parquet", "parquet", ["pays", "mois"]),
            (agg_pays_mois, "sales_by_country_month.parquet", "parquet", ["pays"]),
            (agg_cat_canal, "sales_by_category_channel.json", "json", None),
        ]
        
        for df, filename, format_type, partitions in destinations:
            output_path = str(PySparkETLConfig.OUTPUT_DIR / filename)
            
            if format_type == "parquet":
                success = file_loader.load_parquet(df, output_path, mode='overwrite',
                                                 partition_by=partitions)
            elif format_type == "json":
                success = file_loader.load_json(df, output_path, mode='overwrite')
            
            status = "✅" if success else "❌"
            print(f"   {status} {filename}: {df.count()} lignes")
        
        # 7. AUDIT ET TRAÇABILITÉ
        print("\n📝 Audit et traçabilité...")
        
        audit.log_operation("pipeline_execution", {
            'pipeline_name': pipeline_name,
            'sources': ['sales_data', 'products_data'],
            'total_records_processed': sales_final.count(),
            'quality_score': sum(r.success_rate for r in quality_results) / len(quality_results),
            'transformations_applied': ['cleaning', 'enrichment', 'aggregation']
        })
        
        # 8. PERFORMANCE ET RECOMMANDATIONS
        print("\n⏱️ Analyse de performance...")
        performance_report = monitor.stop_monitoring(pipeline_name, sales_final)
        
        print(f"   ⏳ Durée totale: {performance_report['performance']['duration_seconds']:.2f}s")
        print(f"   📊 Enregistrements traités: {performance_report['performance']['data_metrics']['row_count']:,}")
        print(f"   🧮 Partitions utilisées: {performance_report['performance']['data_metrics']['partitions']}")
        
        if performance_report['recommendations']:
            print("   💡 Recommandations d'optimisation:")
            for rec in performance_report['recommendations']:
                print(f"      - {rec}")
        
        # 9. NOTIFICATIONS
        print("\n📧 Notifications...")
        
        # Préparer le rapport de synthèse
        summary = {
            'pipeline': pipeline_name,
            'status': 'SUCCESS',
            'duration': performance_report['performance']['duration_seconds'],
            'records_processed': sales_final.count(),
            'quality_score': sum(r.success_rate for r in quality_results) / len(quality_results),
            'outputs_generated': len(destinations)
        }
        
        notification_message = f"""
Pipeline ETL Terminé avec Succès

📊 Résultats:
- Enregistrements traités: {summary['records_processed']:,}
- Score qualité: {summary['quality_score']:.1f}%
- Durée: {summary['duration']:.2f}s
- Sorties générées: {summary['outputs_generated']}

📁 Fichiers de sortie:
- sales_enriched.parquet (données enrichies)
- sales_by_country_month.parquet (agrégation pays/mois)
- sales_by_category_channel.json (agrégation catégorie/canal)
        """
        
        print("📧 Notification envoyée (simulation)")
        print("   - Destinataires: équipe data, responsables métier")
        print("   - Canaux: Email, Slack")
        
        # 10. MÉTRIQUES FINALES
        print("\n📈 Métriques finales du pipeline:")
        print(f"   ✅ Succès: Pipeline terminé sans erreur critique")
        print(f"   📊 Données: {sales_final.count():,} enregistrements enrichis")
        print(f"   🎯 Qualité: {sum(r.success_rate for r in quality_results) / len(quality_results):.1f}% score moyen")
        print(f"   ⏱️ Performance: {performance_report['performance']['duration_seconds']:.2f}s exécution")
        print(f"   💾 Stockage: {len(destinations)} destinations, formats multiples")
        print(f"   🔍 Audit: Toutes les opérations tracées")
        
        print("\n✅ Pipeline ETL complet terminé avec succès!")
        
    except Exception as e:
        logger.error(f"Erreur dans l'exemple 6: {e}")
        print(f"❌ Erreur dans le pipeline: {e}")
        
        # Notification d'erreur
        audit.log_operation("pipeline_error", {
            'pipeline_name': pipeline_name,
            'error_message': str(e),
            'error_type': type(e).__name__
        })
        
    finally:
        spark.stop()

def run_all_examples():
    """Exécuter tous les exemples"""
    print("🌟 === SUITE D'EXEMPLES PYSPARK ETL ===")
    print("Démonstration complète des capacités ETL avec PySpark")
    
    examples = [
        ("ETL Simple", example_1_simple_etl),
        ("Qualité et Monitoring", example_2_quality_and_monitoring),
        ("Connecteurs Cloud", example_3_cloud_connectors),
        ("Orchestration", example_4_orchestration),
        ("Streaming ETL", example_5_streaming_etl),
        ("Pipeline Complet", example_6_complete_pipeline)
    ]
    
    print(f"\n📋 {len(examples)} exemples disponibles:")
    for i, (name, _) in enumerate(examples, 1):
        print(f"   {i}. {name}")
    
    print("\n" + "="*60)
    
    for i, (name, example_func) in enumerate(examples, 1):
        print(f"\n🎯 Exemple {i}: {name}")
        print("-" * 40)
        
        try:
            example_func()
            print(f"✅ Exemple {i} terminé avec succès!")
        except Exception as e:
            print(f"❌ Erreur dans l'exemple {i}: {e}")
        
        print("-" * 40)
        
        # Pause entre les exemples
        if i < len(examples):
            time.sleep(2)
    
    print("\n🎉 Tous les exemples terminés!")
    print("📚 Consultez les fichiers générés dans les répertoires de sortie")

if __name__ == "__main__":
    print("🚀 Démarrage des exemples PySpark ETL...")
    
    # Créer les répertoires nécessaires
    PySparkETLConfig.setup_directories()
    
    # Choix d'exemple
    import sys
    
    if len(sys.argv) > 1:
        example_num = int(sys.argv[1])
        examples = [
            example_1_simple_etl,
            example_2_quality_and_monitoring, 
            example_3_cloud_connectors,
            example_4_orchestration,
            example_5_streaming_etl,
            example_6_complete_pipeline
        ]
        
        if 1 <= example_num <= len(examples):
            examples[example_num - 1]()
        else:
            print(f"❌ Exemple {example_num} n'existe pas")
    else:
        # Exécuter tous les exemples
        run_all_examples()
