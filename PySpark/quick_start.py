#!/usr/bin/env python3
"""
Script de démarrage rapide pour la suite ETL PySpark
Démonstration des fonctionnalités principales en quelques minutes
"""

import sys
import time
from pathlib import Path
from datetime import datetime

def print_banner():
    """Afficher la bannière de démarrage"""
    banner = """
🚀 =============================================== 🚀
    SUITE ETL PYSPARK - DÉMARRAGE RAPIDE
    
    ✨ ETL moderne avec Apache Spark
    ☁️  Connecteurs cloud (AWS, Azure, GCP)
    🔄 Transformations avancées
    📊 Contrôle qualité intégré
    🎼 Orchestration professionnelle
🚀 =============================================== 🚀
    """
    print(banner)

def check_dependencies():
    """Vérifier les dépendances nécessaires"""
    print("🔍 Vérification des dépendances...")
    
    dependencies = [
        ('pyspark', 'Apache Spark'),
        ('pandas', 'Pandas'),
        ('requests', 'Requests'),
        ('python-dotenv', 'Python-dotenv')
    ]
    
    missing = []
    for module, name in dependencies:
        try:
            __import__(module.replace('-', '_'))
            print(f"   ✅ {name}")
        except ImportError:
            missing.append(module)
            print(f"   ❌ {name}")
    
    if missing:
        print(f"\n⚠️  Dépendances manquantes: {', '.join(missing)}")
        print("📦 Installation: pip install -r requirements.txt")
        return False
    
    print("✅ Toutes les dépendances sont installées")
    return True

def setup_environment():
    """Configurer l'environnement de démonstration"""
    print("\n🏗️ Configuration de l'environnement...")
    
    try:
        from config import PySparkETLConfig
        
        # Créer les répertoires nécessaires
        PySparkETLConfig.setup_directories()
        print("   ✅ Répertoires créés")
        
        # Vérifier la configuration Spark
        spark = PySparkETLConfig.get_spark_session("Quick-Start-Demo")
        print(f"   ✅ Spark {spark.version} initialisé")
        print(f"   📊 Parallelisme: {spark.sparkContext.defaultParallelism}")
        
        spark.stop()
        return True
        
    except Exception as e:
        print(f"   ❌ Erreur de configuration: {e}")
        return False

def demo_simple_etl():
    """Démonstration d'un ETL simple"""
    print("\n🎯 === DÉMONSTRATION ETL SIMPLE ===")
    
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import *
        from pyspark.sql.types import *
        from config import PySparkETLConfig
        from extractors import ExtractorFactory
        from transformers import DataCleaner, DataTransformer
        from loaders import LoaderFactory
        from logger import get_logger
        
        logger = get_logger("quick_start")
        
        # 1. Initialisation
        print("📱 Initialisation de Spark...")
        spark = PySparkETLConfig.get_spark_session("Quick-Start-ETL")
        
        # 2. Création de données d'exemple
        print("📊 Création de données d'exemple...")
        sample_data = [
            ("1", "Alice Martin", "alice@email.com", "2023-01-15", "Paris", 50000, "Marketing"),
            ("2", "Bob Durand", "bob@email.com", "2023-02-20", "Lyon", 55000, "IT"),
            ("3", "Claire Bernard", "", "2023-01-10", "Marseille", 48000, "Ventes"),  # Email manquant
            ("4", "David Moreau", "david@email.com", "2023-03-01", "Paris", 62000, "IT"),
            ("5", "Eve Lambert", "eve@email.com", "2023-01-25", "Lyon", 53000, "Marketing"),
            ("2", "Bob Durand", "bob@email.com", "2023-02-20", "Lyon", 55000, "IT"),  # Doublon
        ]
        
        schema = StructType([
            StructField("id", StringType(), True),
            StructField("nom", StringType(), True),
            StructField("email", StringType(), True),
            StructField("date_embauche", StringType(), True),
            StructField("ville", StringType(), True),
            StructField("salaire", IntegerType(), True),
            StructField("departement", StringType(), True)
        ])
        
        df = spark.createDataFrame(sample_data, schema)
        df = df.withColumn("date_embauche", to_date(col("date_embauche"), "yyyy-MM-dd"))
        
        print(f"   📋 {df.count()} enregistrements créés")
        print("   📄 Aperçu des données:")
        df.show(truncate=False)
        
        # 3. Transformation avec nettoyage
        print("\n🧹 Nettoyage des données...")
        cleaner = DataCleaner(spark)
        
        # Supprimer les doublons
        df_clean = cleaner.remove_duplicates(df)
        print(f"   🔄 Doublons supprimés: {df.count()} → {df_clean.count()} lignes")
        
        # Gérer les emails manquants
        df_clean = cleaner.handle_missing_values(df_clean, strategy='drop', columns=['email'])
        print(f"   📧 Lignes avec email manquant supprimées: {df_clean.count()} lignes restantes")
        
        # Standardiser le texte
        df_clean = cleaner.standardize_text(df_clean, ['nom', 'ville', 'departement'])
        print("   ✨ Texte standardisé (casse, espaces)")
        
        # 4. Transformations métier
        print("\n🔄 Transformations métier...")
        transformer = DataTransformer(spark)
        
        # Ajouter des colonnes calculées
        df_enriched = df_clean.withColumn("anciennete_jours", 
                                         datediff(current_date(), col("date_embauche"))) \
                              .withColumn("salaire_k", round(col("salaire") / 1000, 1)) \
                              .withColumn("niveau_salaire",
                                         when(col("salaire") < 50000, "Junior")
                                         .when(col("salaire") < 60000, "Senior")
                                         .otherwise("Expert"))
        
        print("   ➕ Colonnes ajoutées: ancienneté, salaire_k, niveau")
        
        # Agrégation par département et ville
        df_summary = transformer.aggregate(df_enriched,
                                         group_by=['departement', 'ville'],
                                         aggregations={
                                             'salaire': ['avg', 'min', 'max', 'count'],
                                             'anciennete_jours': ['avg']
                                         })
        
        print(f"   📊 Résumé par département/ville: {df_summary.count()} groupes")
        
        # 5. Affichage des résultats
        print("\n📊 Données finales enrichies:")
        df_enriched.show(truncate=False)
        
        print("\n📈 Résumé par département et ville:")
        df_summary.show(truncate=False)
        
        # 6. Sauvegarde
        print("\n💾 Sauvegarde des résultats...")
        loader = LoaderFactory.create_loader('file', spark)
        
        # Sauvegarder les données détaillées
        detail_path = str(PySparkETLConfig.OUTPUT_DIR / "quick_start_employees.parquet")
        success1 = loader.load_parquet(df_enriched, detail_path, mode='overwrite')
        
        # Sauvegarder le résumé
        summary_path = str(PySparkETLConfig.OUTPUT_DIR / "quick_start_summary.json")
        success2 = loader.load_json(df_summary, summary_path, mode='overwrite')
        
        if success1 and success2:
            print(f"   ✅ Données détaillées: {detail_path}")
            print(f"   ✅ Résumé: {summary_path}")
        else:
            print("   ❌ Erreur lors de la sauvegarde")
        
        # 7. Statistiques finales
        print(f"\n📊 Statistiques ETL:")
        print(f"   📥 Entrée: {len(sample_data)} enregistrements")
        print(f"   🧹 Après nettoyage: {df_clean.count()} enregistrements")
        print(f"   📤 Sortie détaillée: {df_enriched.count()} enregistrements")
        print(f"   📈 Résumé: {df_summary.count()} groupes")
        
        spark.stop()
        print("✅ Démonstration ETL simple terminée avec succès!")
        return True
        
    except Exception as e:
        print(f"❌ Erreur dans la démonstration ETL: {e}")
        return False

def demo_cloud_capabilities():
    """Démonstration des capacités cloud"""
    print("\n☁️ === CAPACITÉS CLOUD DISPONIBLES ===")
    
    print("🔷 Azure:")
    print("   • Azure Data Lake Storage (ADLS Gen2)")
    print("   • Azure Blob Storage")
    print("   • Azure Synapse Analytics")
    print("   • Authentification: Access Key, Service Principal")
    
    print("\n🔶 Google Cloud Platform:")
    print("   • Google Cloud Storage (GCS)")
    print("   • Google BigQuery")
    print("   • Google Cloud Datastore")
    print("   • Authentification: Service Account, ADC")
    
    print("\n☁️ Amazon Web Services:")
    print("   • Amazon S3")
    print("   • Amazon RDS/Redshift")
    print("   • Authentification: Access Key, IAM Role")
    
    print("\n📡 Streaming:")
    print("   • Apache Kafka")
    print("   • File Streaming")
    print("   • Delta Lake")
    
    print("\n💡 Configuration:")
    print("   • Variables d'environnement dans .env")
    print("   • Authentification sécurisée")
    print("   • Optimisations automatiques")

def demo_quality_monitoring():
    """Démonstration du contrôle qualité"""
    print("\n🔍 === CONTRÔLE QUALITÉ ET MONITORING ===")
    
    try:
        from utilities import DataQualityChecker, PerformanceMonitor, DataProfiler
        from config import PySparkETLConfig
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import *
        from pyspark.sql.types import *
        
        # Initialisation
        spark = PySparkETLConfig.get_spark_session("Quality-Demo")
        
        # Données avec problèmes de qualité
        problematic_data = [
            ("1", "Jean Dupont", "jean@email.com", 25, 50000),
            ("2", "Marie Martin", None, 30, 55000),  # Email manquant
            ("3", "Paul Durand", "invalid-email", 150, -1000),  # Age et salaire invalides
            ("", "Sophie Bernard", "sophie@email.com", 28, 52000),  # ID manquant
            ("5", "Luc Moreau", "luc@email.com", 35, 65000),
        ]
        
        schema = StructType([
            StructField("id", StringType(), True),
            StructField("nom", StringType(), True),
            StructField("email", StringType(), True),
            StructField("age", IntegerType(), True),
            StructField("salaire", IntegerType(), True)
        ])
        
        df = spark.createDataFrame(problematic_data, schema)
        
        print(f"📊 Données de test ({df.count()} lignes):")
        df.show()
        
        # Contrôle qualité
        print("\n🔍 Exécution des contrôles qualité...")
        quality_checker = DataQualityChecker(spark)
        
        # Définir les règles
        quality_checker.add_null_check("id", max_null_percentage=0.0)
        quality_checker.add_null_check("email", max_null_percentage=20.0, severity="WARNING")
        quality_checker.add_range_check("age", 18, 65)
        quality_checker.add_range_check("salaire", 30000, 100000, severity="WARNING")
        quality_checker.add_format_check("email", r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$')
        
        # Exécuter les contrôles
        results = quality_checker.check_quality(df)
        
        # Afficher les résultats
        print("\n📋 Résultats des contrôles:")
        for result in results:
            status_emoji = "✅" if result.status == "PASSED" else "⚠️" if result.status == "WARNING" else "❌"
            print(f"   {status_emoji} {result.rule_name}: {result.success_rate:.1f}% réussite")
            if result.failed_rows > 0:
                print(f"      └─ {result.failed_rows} échecs sur {result.total_rows} lignes")
        
        # Score global
        report = quality_checker.generate_quality_report(results)
        print(f"\n🎯 Score global de qualité: {report['summary']['overall_score']:.1f}%")
        
        # Profilage des données
        print("\n📈 Profilage des données...")
        profiler = DataProfiler(spark)
        profile = profiler.profile_dataframe(df, sample_size=1000)
        
        print(f"   📊 Statistiques: {profile['basic_stats']['row_count']} lignes, {profile['basic_stats']['column_count']} colonnes")
        
        for col_name, col_profile in profile['column_profiles'].items():
            print(f"   📋 {col_name}: {col_profile['distinct_count']} valeurs distinctes, {col_profile['null_percentage']:.1f}% nulles")
        
        # Problèmes détectés
        if profile['data_quality_issues']:
            print("\n⚠️ Problèmes détectés:")
            for issue in profile['data_quality_issues']:
                print(f"   - {issue['description']}")
        
        # Monitoring de performance
        print("\n⏱️ Monitoring de performance...")
        monitor = PerformanceMonitor(spark)
        monitor.start_monitoring("quality_demo")
        
        # Simulation de traitement
        time.sleep(1)
        
        perf_report = monitor.stop_monitoring("quality_demo", df)
        print(f"   ⏳ Durée: {perf_report['performance']['duration_seconds']:.2f}s")
        print(f"   💾 Mémoire: {perf_report['performance']['end_system_metrics']['memory_percent']:.1f}%")
        
        if perf_report['recommendations']:
            print("   💡 Recommandations:")
            for rec in perf_report['recommendations']:
                print(f"      - {rec}")
        
        spark.stop()
        print("\n✅ Démonstration qualité et monitoring terminée!")
        return True
        
    except Exception as e:
        print(f"❌ Erreur dans la démonstration qualité: {e}")
        return False

def show_next_steps():
    """Afficher les prochaines étapes"""
    print("\n🎯 === PROCHAINES ÉTAPES ===")
    
    print("📚 Exemples disponibles:")
    print("   python examples.py 1  # ETL Simple")
    print("   python examples.py 2  # Qualité et Monitoring")
    print("   python examples.py 3  # Connecteurs Cloud")
    print("   python examples.py 4  # Orchestration")
    print("   python examples.py 5  # Streaming ETL")
    print("   python examples.py 6  # Pipeline Complet")
    
    print("\n⚙️ Configuration:")
    print("   1. Copier .env.example vers .env")
    print("   2. Configurer vos accès cloud (AWS, Azure, GCP)")
    print("   3. Configurer vos bases de données")
    print("   4. Configurer les notifications (email, Slack)")
    
    print("\n🏗️ Développement:")
    print("   • Adapter les extractors/transformers/loaders")
    print("   • Créer vos propres jobs ETL")
    print("   • Configurer l'orchestration")
    print("   • Déployer en production")
    
    print("\n📖 Documentation:")
    print("   • README.md - Guide complet")
    print("   • Code commenté et documenté")
    print("   • Exemples pratiques inclus")
    
    print("\n🤝 Support:")
    print("   • Issues GitHub pour bugs/questions")
    print("   • Documentation inline")
    print("   • Exemples de configuration")

def main():
    """Fonction principale du démarrage rapide"""
    print_banner()
    
    # Vérifications préliminaires
    if not check_dependencies():
        print("\n❌ Veuillez installer les dépendances avant de continuer")
        sys.exit(1)
    
    if not setup_environment():
        print("\n❌ Erreur de configuration de l'environnement")
        sys.exit(1)
    
    # Menu interactif
    print("\n🎯 Que souhaitez-vous démontrer ?")
    print("1. 🔄 ETL Simple (Recommandé pour débuter)")
    print("2. 🔍 Contrôle Qualité et Monitoring")
    print("3. ☁️ Aperçu des Capacités Cloud")
    print("4. 📚 Voir tous les exemples disponibles")
    print("5. 🚪 Quitter")
    
    try:
        choice = input("\n👉 Votre choix (1-5): ").strip()
        
        if choice == "1":
            print("\n" + "="*50)
            success = demo_simple_etl()
            if success:
                show_next_steps()
        
        elif choice == "2":
            print("\n" + "="*50)
            success = demo_quality_monitoring()
            if success:
                show_next_steps()
        
        elif choice == "3":
            print("\n" + "="*50)
            demo_cloud_capabilities()
            show_next_steps()
        
        elif choice == "4":
            print("\n" + "="*50)
            print("📚 Lancement de tous les exemples...")
            print("⚠️ Cela peut prendre plusieurs minutes")
            confirm = input("Continuer ? (y/N): ").strip().lower()
            if confirm == 'y':
                from examples import run_all_examples
                run_all_examples()
            else:
                print("❌ Annulé")
        
        elif choice == "5":
            print("\n👋 À bientôt !")
            sys.exit(0)
        
        else:
            print("\n❌ Choix invalide")
            sys.exit(1)
    
    except KeyboardInterrupt:
        print("\n\n👋 Arrêt demandé par l'utilisateur")
        sys.exit(0)
    
    except Exception as e:
        print(f"\n❌ Erreur inattendue: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
