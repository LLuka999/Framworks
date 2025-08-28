#!/usr/bin/env python3
"""
Script de démarrage rapide pour les scripts ETL Python
Ce script configure l'environnement et exécute un exemple simple
"""

import sys
import os
from pathlib import Path

def check_dependencies():
    """Vérifier que toutes les dépendances sont installées"""
    required_packages = [
        'pandas', 'numpy', 'sqlalchemy', 'requests', 
        'pymongo', 'openpyxl', 'lxml', 'boto3', 
        'pydantic', 'python-dotenv', 'loguru', 'schedule'
    ]
    
    missing_packages = []
    for package in required_packages:
        try:
            __import__(package)
        except ImportError:
            missing_packages.append(package)
    
    if missing_packages:
        print("❌ Packages manquants:")
        for package in missing_packages:
            print(f"   - {package}")
        print("\n💡 Installez-les avec: pip install -r requirements.txt")
        return False
    
    print("✅ Toutes les dépendances sont installées")
    return True

def setup_environment():
    """Configurer l'environnement de base"""
    from config import ETLConfig
    
    try:
        # Créer les répertoires nécessaires
        ETLConfig.create_directories()
        print("✅ Répertoires créés avec succès")
        
        # Vérifier la configuration
        print(f"📁 Répertoire de base: {ETLConfig.BASE_DIR}")
        print(f"📁 Répertoire des données: {ETLConfig.DATA_DIR}")
        print(f"📁 Répertoire des logs: {ETLConfig.LOGS_DIR}")
        
        return True
    except Exception as e:
        print(f"❌ Erreur lors de la configuration: {e}")
        return False

def run_simple_example():
    """Exécuter un exemple simple d'ETL"""
    try:
        print("\n🚀 Exécution d'un exemple ETL simple...")
        
        # Imports nécessaires
        import pandas as pd
        from extractors import ExtractorFactory
        from transformers import DataCleaner
        from loaders import LoaderFactory
        from config import ETLConfig
        
        # 1. Créer des données d'exemple
        print("📊 Création des données d'exemple...")
        sample_data = {
            'id': [1, 2, 3, 4, 5, 5],  # Doublon intentionnel
            'nom': ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve', 'Eve'],
            'age': [25, 30, 35, 28, 32, 32],
            'email': ['alice@example.com', 'bob@example.com', 'charlie@example.com', 
                     'diana@example.com', 'eve@example.com', 'eve@example.com'],
            'salaire': [50000, 60000, 70000, 55000, 65000, 65000]
        }
        
        df_source = pd.DataFrame(sample_data)
        source_file = ETLConfig.INPUT_DIR / "sample_employees.csv"
        df_source.to_csv(source_file, index=False)
        print(f"✅ Données sauvegardées: {source_file}")
        
        # 2. Extraction
        print("🔄 Phase d'extraction...")
        extractor = ExtractorFactory.create_extractor('file')
        df_extracted = extractor.extract_csv(str(source_file))
        print(f"✅ {len(df_extracted)} lignes extraites")
        
        # 3. Transformation (nettoyage des doublons)
        print("🔧 Phase de transformation...")
        cleaner = DataCleaner()
        df_transformed = cleaner.remove_duplicates(df_extracted, subset=['id'])
        print(f"✅ {len(df_transformed)} lignes après nettoyage")
        
        # 4. Chargement
        print("📤 Phase de chargement...")
        loader = LoaderFactory.create_loader('file')
        output_file = ETLConfig.OUTPUT_DIR / "cleaned_employees.csv"
        success = loader.load_csv(df_transformed, str(output_file))
        
        if success:
            print(f"✅ Données chargées: {output_file}")
            print("\n🎉 Exemple ETL terminé avec succès!")
            print(f"📁 Fichier de sortie: {output_file}")
            return True
        else:
            print("❌ Échec du chargement")
            return False
            
    except Exception as e:
        print(f"❌ Erreur dans l'exemple ETL: {e}")
        return False

def show_next_steps():
    """Afficher les prochaines étapes pour l'utilisateur"""
    print("\n" + "="*60)
    print("🎯 PROCHAINES ÉTAPES")
    print("="*60)
    print("1. 📚 Consultez le README.md pour la documentation complète")
    print("2. 🧪 Exécutez examples.py pour voir tous les exemples")
    print("3. ⚙️  Configurez votre fichier .env pour vos bases de données")
    print("4. 🔧 Personnalisez les scripts selon vos besoins")
    print("\n📖 Exemples disponibles:")
    print("   - python examples.py  # Tous les exemples")
    print("   - Extraction depuis bases de données")
    print("   - Transformations avancées")
    print("   - Orchestration de jobs")
    print("   - Monitoring et qualité des données")
    print("\n🚀 Bon développement avec vos pipelines ETL!")

def main():
    """Fonction principale"""
    print("🐍 DÉMARRAGE RAPIDE - Scripts ETL Python")
    print("="*60)
    
    # 1. Vérifier les dépendances
    if not check_dependencies():
        print("\n❌ Configuration incomplète. Installez d'abord les dépendances.")
        sys.exit(1)
    
    # 2. Configurer l'environnement
    if not setup_environment():
        print("\n❌ Échec de la configuration de l'environnement.")
        sys.exit(1)
    
    # 3. Exécuter un exemple simple
    if not run_simple_example():
        print("\n❌ Échec de l'exemple ETL.")
        sys.exit(1)
    
    # 4. Afficher les prochaines étapes
    show_next_steps()

if __name__ == "__main__":
    main()
