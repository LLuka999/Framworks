"""
Exemples d'utilisation des scripts ETL
"""
import pandas as pd
from datetime import datetime
import os

# Import des modules ETL
from config import ETLConfig
from logger import etl_logger
from extractors import ExtractorFactory
from transformers import DataCleaner, DataValidator, DataTransformer, TransformerPipeline
from loaders import LoaderFactory
from orchestrator import ETLJob, ETLOrchestrator
from utilities import DataQualityChecker, PerformanceMonitor, DataProfiler

logger = etl_logger.get_logger("examples")

def exemple_extraction_csv():
    """Exemple d'extraction depuis un fichier CSV"""
    logger.info("=== EXEMPLE: Extraction CSV ===")
    
    # Créer des données d'exemple
    sample_data = {
        'id': [1, 2, 3, 4, 5],
        'nom': ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve'],
        'age': [25, 30, 35, 28, 32],
        'email': ['alice@example.com', 'bob@example.com', 'charlie@example.com', 'diana@example.com', 'eve@example.com'],
        'salaire': [50000, 60000, 70000, 55000, 65000]
    }
    
    df_sample = pd.DataFrame(sample_data)
    
    # Créer le répertoire et sauvegarder
    ETLConfig.create_directories()
    sample_file = ETLConfig.INPUT_DIR / "employees.csv"
    df_sample.to_csv(sample_file, index=False)
    
    # Extraction
    extractor = ExtractorFactory.create_extractor('file')
    df_extracted = extractor.extract_csv(str(sample_file))
    
    logger.info(f"Données extraites: {len(df_extracted)} lignes")
    print(df_extracted.head())
    
    return df_extracted

def exemple_transformation_complete():
    """Exemple de transformation complète avec pipeline"""
    logger.info("=== EXEMPLE: Transformation complète ===")
    
    # Données avec des problèmes de qualité
    problematic_data = {
        'id': [1, 2, 3, 4, 5, 5, 6],  # Doublons
        'nom': ['Alice', 'BOB', 'charlie ', ' Diana', 'Eve', 'Eve', None],  # Problèmes de casse et espaces
        'age': [25, 30, -5, 28, 150, 150, 32],  # Valeurs aberrantes
        'email': ['alice@example.com', 'invalid-email', 'charlie@example.com', 'diana@example.com', 'eve@example.com', 'eve@example.com', 'test@example.com'],
        'salaire': [50000, 60000, None, 55000, 65000, 65000, 70000]
    }
    
    df = pd.DataFrame(problematic_data)
    logger.info(f"Données originales: {len(df)} lignes")
    
    # Créer le pipeline de transformation
    pipeline = TransformerPipeline()
    
    # Étape 1: Nettoyage des doublons
    cleaner = DataCleaner()
    pipeline.add_step(cleaner, 'remove_duplicates', subset=['id'])
    
    # Étape 2: Standardisation du texte
    pipeline.add_step(cleaner, 'standardize_text', 
                     columns=['nom'], 
                     lowercase=False,  # Garder la casse pour les noms
                     strip=True,
                     normalize_spaces=True)
    
    # Étape 3: Gestion des valeurs manquantes
    pipeline.add_step(cleaner, 'handle_missing_values', 
                     strategy='fill', 
                     fill_value={'salaire': 0})
    
    # Étape 4: Suppression des valeurs aberrantes
    pipeline.add_step(cleaner, 'remove_outliers', 
                     columns=['age'], 
                     method='percentile',
                     lower_percentile=1,
                     upper_percentile=99)
    
    # Exécuter le pipeline
    df_transformed = pipeline.execute(df)
    
    logger.info(f"Données transformées: {len(df_transformed)} lignes")
    print("Données après transformation:")
    print(df_transformed)
    
    return df_transformed

def exemple_validation_donnees():
    """Exemple de validation des données"""
    logger.info("=== EXEMPLE: Validation des données ===")
    
    # Créer des données pour validation
    df = exemple_extraction_csv()
    
    # Définir des règles de validation
    validation_rules = {
        'age': {
            'range': (18, 65),
            'allowed_values': None
        },
        'email': {
            'pattern': r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        },
        'salaire': {
            'range': (20000, 200000)
        }
    }
    
    # Effectuer la validation
    validator = DataValidator()
    
    # Validation des types
    type_mapping = {
        'id': 'numeric',
        'nom': 'string',
        'age': 'numeric',
        'email': 'string',
        'salaire': 'numeric'
    }
    
    df_typed, type_errors = validator.validate_data_types(df, type_mapping)
    logger.info(f"Erreurs de type: {type_errors}")
    
    # Validation des plages
    df_ranges, range_errors = validator.validate_ranges(df_typed, validation_rules)
    logger.info(f"Erreurs de plage: {range_errors}")
    
    # Validation des patterns
    pattern_rules = {col: rules['pattern'] for col, rules in validation_rules.items() if 'pattern' in rules}
    df_patterns, pattern_errors = validator.validate_patterns(df_ranges, pattern_rules)
    logger.info(f"Erreurs de pattern: {pattern_errors}")
    
    return df_patterns

def exemple_chargement_multiple():
    """Exemple de chargement vers plusieurs destinations"""
    logger.info("=== EXEMPLE: Chargement multiple ===")
    
    # Données à charger
    df = exemple_transformation_complete()
    
    # Chargement vers fichier CSV
    file_loader = LoaderFactory.create_loader('file')
    output_csv = ETLConfig.OUTPUT_DIR / "processed_employees.csv"
    success_csv = file_loader.load_csv(df, str(output_csv))
    logger.info(f"Chargement CSV: {'Réussi' if success_csv else 'Échoué'}")
    
    # Chargement vers JSON
    output_json = ETLConfig.OUTPUT_DIR / "processed_employees.json"
    success_json = file_loader.load_json(df, str(output_json), orient='records', indent=2)
    logger.info(f"Chargement JSON: {'Réussi' if success_json else 'Échoué'}")
    
    # Chargement vers Excel
    output_excel = ETLConfig.OUTPUT_DIR / "processed_employees.xlsx"
    success_excel = file_loader.load_excel(df, str(output_excel), sheet_name='Employees')
    logger.info(f"Chargement Excel: {'Réussi' if success_excel else 'Échoué'}")
    
    return success_csv and success_json and success_excel

def exemple_job_etl_complet():
    """Exemple de job ETL complet avec orchestrateur"""
    logger.info("=== EXEMPLE: Job ETL complet ===")
    
    # Créer l'orchestrateur
    orchestrator = ETLOrchestrator()
    
    # Définir un job ETL
    job = ETLJob(
        job_id="example_employees_etl",
        name="Traitement des données employés",
        description="Extraction, transformation et chargement des données employés"
    )
    
    # Configuration de l'extraction
    input_file = ETLConfig.INPUT_DIR / "employees.csv"
    job.set_extraction(
        source_type='file',
        file_type='csv',
        file_path=str(input_file)
    )
    
    # Configuration des transformations
    transformations = [
        {
            'type': 'cleaner',
            'method': 'remove_duplicates',
            'params': {'subset': ['id']}
        },
        {
            'type': 'cleaner',
            'method': 'standardize_text',
            'params': {
                'columns': ['nom'],
                'strip': True,
                'normalize_spaces': True
            }
        },
        {
            'type': 'cleaner',
            'method': 'handle_missing_values',
            'params': {
                'strategy': 'fill',
                'fill_value': 0
            }
        }
    ]
    job.set_transformation(transformations)
    
    # Configuration du chargement
    output_file = ETLConfig.OUTPUT_DIR / "final_employees.csv"
    job.set_loading(
        destination_type='file',
        file_type='csv',
        file_path=str(output_file)
    )
    
    # Ajouter le job à l'orchestrateur
    orchestrator.add_job(job)
    
    # Exécuter le job
    execution = orchestrator.execute_job("example_employees_etl")
    
    logger.info(f"Statut d'exécution: {execution.status}")
    logger.info(f"Durée: {execution.get_duration()}")
    logger.info(f"Métriques: {execution.metrics}")
    
    return execution

def exemple_qualite_donnees():
    """Exemple de vérification de qualité des données"""
    logger.info("=== EXEMPLE: Vérification de qualité ===")
    
    # Créer des données avec différents problèmes de qualité
    quality_test_data = {
        'id': [1, 2, 3, 4, 5, None, 7, 8],
        'nom': ['Alice', 'BOB', 'charlie', None, 'Eve', 'Frank', 'Grace', 'Henry'],
        'age': [25, 30, -5, 28, 150, 32, 45, None],
        'email': ['alice@example.com', 'invalid-email', 'charlie@example.com', 'diana@example.com', 'eve@example.com', 'frank@example.com', None, 'henry@example.com'],
        'salaire': [50000, 60000, None, 55000, 1000000, 65000, 70000, 75000]
    }
    
    df = pd.DataFrame(quality_test_data)
    
    # Règles de qualité
    quality_rules = {
        'age': {
            'range': (18, 65)
        },
        'salaire': {
            'range': (20000, 200000)
        },
        'email': {
            'pattern': r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        }
    }
    
    # Vérifier la qualité
    quality_checker = DataQualityChecker()
    quality_report = quality_checker.check_data_quality(df, quality_rules)
    
    logger.info(f"Score de qualité: {quality_report['quality_score']:.2f}/100")
    logger.info("Détails du rapport de qualité:")
    
    for check_type, results in quality_report['checks'].items():
        logger.info(f"  {check_type}: {results}")
    
    return quality_report

def exemple_profiling_donnees():
    """Exemple de profilage des données"""
    logger.info("=== EXEMPLE: Profilage des données ===")
    
    # Créer un dataset plus riche pour le profilage
    profiling_data = {
        'client_id': range(1, 1001),
        'nom': [f'Client_{i}' for i in range(1, 1001)],
        'age': [20 + (i % 50) for i in range(1000)],
        'salaire': [30000 + (i * 100) + (i % 1000) for i in range(1000)],
        'ville': ['Paris', 'Lyon', 'Marseille', 'Toulouse', 'Nice'] * 200,
        'date_inscription': pd.date_range('2020-01-01', periods=1000, freq='D'),
        'actif': [i % 3 == 0 for i in range(1000)]
    }
    
    df = pd.DataFrame(profiling_data)
    
    # Générer le profil
    profiler = DataProfiler()
    profile = profiler.generate_profile(df, sample_size=500)
    
    logger.info("Informations du dataset:")
    logger.info(f"  Lignes: {profile['dataset_info']['rows']}")
    logger.info(f"  Colonnes: {profile['dataset_info']['columns']}")
    logger.info(f"  Mémoire: {profile['dataset_info']['memory_usage_mb']:.2f} MB")
    logger.info(f"  Valeurs manquantes: {profile['dataset_info']['missing_percentage']:.2f}%")
    
    logger.info("\nProfil des colonnes:")
    for col_name, col_profile in profile['columns'].items():
        logger.info(f"  {col_name}:")
        logger.info(f"    Type: {col_profile['dtype']}")
        logger.info(f"    Valeurs uniques: {col_profile['unique_values']}")
        logger.info(f"    Valeurs manquantes: {col_profile['missing_percentage']:.2f}%")
    
    # Sauvegarder le profil
    profile_file = ETLConfig.OUTPUT_DIR / "data_profile.json"
    import json
    with open(profile_file, 'w', encoding='utf-8') as f:
        json.dump(profile, f, indent=2, ensure_ascii=False)
    
    logger.info(f"Profil sauvegardé: {profile_file}")
    return profile

def exemple_monitoring_performance():
    """Exemple de monitoring des performances"""
    logger.info("=== EXEMPLE: Monitoring des performances ===")
    
    # Créer le moniteur
    monitor = PerformanceMonitor()
    
    # Démarrer le monitoring
    monitor.start_monitoring("exemple_etl_process")
    
    # Simuler un processus ETL
    import time
    
    # Extraction (simulation)
    time.sleep(1)
    df = exemple_extraction_csv()
    
    # Transformation (simulation)
    time.sleep(0.5)
    df_transformed = exemple_transformation_complete()
    
    # Chargement (simulation)
    time.sleep(0.3)
    exemple_chargement_multiple()
    
    # Arrêter le monitoring
    metrics = monitor.stop_monitoring("exemple_etl_process")
    
    logger.info("Métriques de performance:")
    logger.info(f"  Durée totale: {metrics['duration']:.2f} secondes")
    logger.info(f"  Mémoire début: {metrics['start_memory']:.2f} MB")
    logger.info(f"  Mémoire fin: {metrics['end_memory']:.2f} MB")
    logger.info(f"  Delta mémoire: {metrics['memory_delta']:.2f} MB")
    logger.info(f"  CPU moyen: {metrics['end_cpu']:.1f}%")
    
    # Métriques système
    system_metrics = monitor.get_system_metrics()
    logger.info("\nMétriques système:")
    logger.info(f"  CPU: {system_metrics['cpu_percent']:.1f}%")
    logger.info(f"  Mémoire: {system_metrics['memory_percent']:.1f}%")
    logger.info(f"  Disque: {system_metrics['disk_usage']:.1f}%")
    
    return metrics

def exemple_etl_planifie():
    """Exemple de job ETL planifié"""
    logger.info("=== EXEMPLE: Job ETL planifié ===")
    
    # Créer l'orchestrateur
    orchestrator = ETLOrchestrator()
    
    # Créer un job quotidien
    daily_job = ETLJob(
        job_id="daily_report",
        name="Rapport quotidien",
        description="Génération du rapport quotidien des ventes"
    )
    
    # Configuration basique du job
    daily_job.set_extraction(
        source_type='file',
        file_type='csv',
        file_path=str(ETLConfig.INPUT_DIR / "employees.csv")
    )
    
    daily_job.set_loading(
        destination_type='file',
        file_type='csv',
        file_path=str(ETLConfig.OUTPUT_DIR / "daily_report.csv")
    )
    
    # Planifier pour s'exécuter tous les jours à 08:00
    daily_job.set_schedule(
        schedule_type='daily',
        time='08:00'
    )
    
    # Ajouter à l'orchestrateur
    orchestrator.add_job(daily_job)
    
    # Configurer le planificateur (sans le démarrer pour cet exemple)
    orchestrator.setup_scheduler()
    
    logger.info("Job planifié configuré - s'exécutera tous les jours à 08:00")
    logger.info("Pour démarrer le planificateur: orchestrator.start_scheduler()")
    
    # Exécuter une fois manuellement pour démonstration
    execution = orchestrator.execute_job("daily_report")
    logger.info(f"Exécution manuelle: {execution.status}")
    
    return orchestrator

def exemple_integration_complete():
    """Exemple d'intégration complète de tous les composants"""
    logger.info("=== EXEMPLE: Intégration complète ===")
    
    try:
        # 1. Vérifier la configuration
        ETLConfig.create_directories()
        logger.info("✓ Configuration initialisée")
        
        # 2. Créer des données d'exemple
        df_source = exemple_extraction_csv()
        logger.info("✓ Données source créées")
        
        # 3. Vérifier la qualité des données
        quality_report = exemple_qualite_donnees()
        logger.info(f"✓ Qualité vérifiée - Score: {quality_report['quality_score']:.1f}")
        
        # 4. Profiler les données
        profile = exemple_profiling_donnees()
        logger.info("✓ Profilage terminé")
        
        # 5. Exécuter le pipeline ETL complet
        execution = exemple_job_etl_complet()
        logger.info(f"✓ Job ETL terminé - Statut: {execution.status}")
        
        # 6. Monitoring des performances
        metrics = exemple_monitoring_performance()
        logger.info(f"✓ Performance monitorée - Durée: {metrics['duration']:.2f}s")
        
        # 7. Configurer la planification
        orchestrator = exemple_etl_planifie()
        logger.info("✓ Planification configurée")
        
        logger.info("\n🎉 INTÉGRATION COMPLÈTE RÉUSSIE! 🎉")
        logger.info("Tous les composants ETL fonctionnent correctement.")
        
        return True
        
    except Exception as e:
        logger.error(f"❌ Erreur dans l'intégration: {e}")
        return False

if __name__ == "__main__":
    """Exécuter tous les exemples"""
    logger.info("Démarrage des exemples ETL...")
    
    # Exécuter l'exemple d'intégration complète
    success = exemple_integration_complete()
    
    if success:
        logger.info("\n✅ Tous les exemples ont été exécutés avec succès!")
        logger.info("Vous pouvez maintenant utiliser ces scripts pour vos propres projets ETL.")
    else:
        logger.error("\n❌ Certains exemples ont échoué. Vérifiez les logs pour plus de détails.")
