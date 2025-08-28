"""
Transformateurs de données pour le nettoyage, validation et transformation
"""
import pandas as pd
import numpy as np
import re
from typing import Dict, List, Any, Optional, Callable, Union
from datetime import datetime, timedelta
from pydantic import BaseModel, ValidationError, validator
from logger import etl_logger

logger = etl_logger.get_logger("transformers")

class BaseTransformer:
    """Classe de base pour tous les transformateurs"""
    
    def __init__(self):
        self.logger = logger
    
    def transform(self, df: pd.DataFrame, **kwargs) -> pd.DataFrame:
        """Méthode abstraite pour la transformation"""
        raise NotImplementedError("Cette méthode doit être implémentée par les sous-classes")

class DataCleaner(BaseTransformer):
    """Nettoyeur de données"""
    
    def remove_duplicates(self, df: pd.DataFrame, subset: List[str] = None, **kwargs) -> pd.DataFrame:
        """Supprimer les doublons"""
        try:
            initial_count = len(df)
            
            keep = kwargs.get('keep', 'first')  # 'first', 'last', False
            df_cleaned = df.drop_duplicates(subset=subset, keep=keep)
            
            removed_count = initial_count - len(df_cleaned)
            self.logger.info(f"Doublons supprimés: {removed_count} lignes")
            
            return df_cleaned
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la suppression des doublons: {e}")
            raise
    
    def handle_missing_values(self, df: pd.DataFrame, strategy: str = 'drop', **kwargs) -> pd.DataFrame:
        """Gérer les valeurs manquantes"""
        try:
            df_result = df.copy()
            
            if strategy == 'drop':
                # Supprimer les lignes avec des valeurs manquantes
                threshold = kwargs.get('threshold', None)
                df_result = df_result.dropna(thresh=threshold)
                
            elif strategy == 'fill':
                # Remplir les valeurs manquantes
                fill_value = kwargs.get('fill_value', 0)
                method = kwargs.get('method', None)  # 'ffill', 'bfill'
                
                if method:
                    df_result = df_result.fillna(method=method)
                else:
                    df_result = df_result.fillna(fill_value)
                    
            elif strategy == 'interpolate':
                # Interpolation pour les valeurs numériques
                method = kwargs.get('method', 'linear')
                df_result = df_result.interpolate(method=method)
                
            elif strategy == 'custom':
                # Fonction personnalisée
                custom_func = kwargs.get('custom_func')
                if custom_func:
                    df_result = custom_func(df_result)
            
            missing_before = df.isnull().sum().sum()
            missing_after = df_result.isnull().sum().sum()
            self.logger.info(f"Valeurs manquantes traitées: {missing_before} -> {missing_after}")
            
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors du traitement des valeurs manquantes: {e}")
            raise
    
    def remove_outliers(self, df: pd.DataFrame, columns: List[str], method: str = 'iqr', **kwargs) -> pd.DataFrame:
        """Supprimer les valeurs aberrantes"""
        try:
            df_result = df.copy()
            
            for col in columns:
                if col not in df_result.columns:
                    continue
                    
                if method == 'iqr':
                    Q1 = df_result[col].quantile(0.25)
                    Q3 = df_result[col].quantile(0.75)
                    IQR = Q3 - Q1
                    
                    multiplier = kwargs.get('multiplier', 1.5)
                    lower_bound = Q1 - multiplier * IQR
                    upper_bound = Q3 + multiplier * IQR
                    
                    df_result = df_result[
                        (df_result[col] >= lower_bound) & 
                        (df_result[col] <= upper_bound)
                    ]
                    
                elif method == 'zscore':
                    threshold = kwargs.get('threshold', 3)
                    z_scores = np.abs((df_result[col] - df_result[col].mean()) / df_result[col].std())
                    df_result = df_result[z_scores < threshold]
                    
                elif method == 'percentile':
                    lower_percentile = kwargs.get('lower_percentile', 1)
                    upper_percentile = kwargs.get('upper_percentile', 99)
                    
                    lower_bound = df_result[col].quantile(lower_percentile / 100)
                    upper_bound = df_result[col].quantile(upper_percentile / 100)
                    
                    df_result = df_result[
                        (df_result[col] >= lower_bound) & 
                        (df_result[col] <= upper_bound)
                    ]
            
            removed_count = len(df) - len(df_result)
            self.logger.info(f"Valeurs aberrantes supprimées: {removed_count} lignes")
            
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la suppression des valeurs aberrantes: {e}")
            raise
    
    def standardize_text(self, df: pd.DataFrame, columns: List[str], **kwargs) -> pd.DataFrame:
        """Standardiser le texte"""
        try:
            df_result = df.copy()
            
            for col in columns:
                if col not in df_result.columns:
                    continue
                
                # Convertir en string
                df_result[col] = df_result[col].astype(str)
                
                # Options de nettoyage
                if kwargs.get('lowercase', True):
                    df_result[col] = df_result[col].str.lower()
                
                if kwargs.get('strip', True):
                    df_result[col] = df_result[col].str.strip()
                
                if kwargs.get('remove_special_chars', False):
                    df_result[col] = df_result[col].str.replace(r'[^a-zA-Z0-9\s]', '', regex=True)
                
                if kwargs.get('normalize_spaces', True):
                    df_result[col] = df_result[col].str.replace(r'\s+', ' ', regex=True)
                
                # Expressions régulières personnalisées
                custom_regex = kwargs.get('custom_regex')
                if custom_regex:
                    for pattern, replacement in custom_regex.items():
                        df_result[col] = df_result[col].str.replace(pattern, replacement, regex=True)
            
            self.logger.info(f"Texte standardisé pour les colonnes: {columns}")
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la standardisation du texte: {e}")
            raise

class DataValidator(BaseTransformer):
    """Validateur de données"""
    
    def validate_data_types(self, df: pd.DataFrame, type_mapping: Dict[str, str], **kwargs) -> tuple:
        """Valider et convertir les types de données"""
        try:
            df_result = df.copy()
            errors = []
            
            for col, target_type in type_mapping.items():
                if col not in df_result.columns:
                    errors.append(f"Colonne manquante: {col}")
                    continue
                
                try:
                    if target_type == 'datetime':
                        date_format = kwargs.get(f'{col}_format', None)
                        df_result[col] = pd.to_datetime(df_result[col], format=date_format, errors='coerce')
                    elif target_type == 'numeric':
                        df_result[col] = pd.to_numeric(df_result[col], errors='coerce')
                    elif target_type == 'category':
                        df_result[col] = df_result[col].astype('category')
                    elif target_type == 'string':
                        df_result[col] = df_result[col].astype('string')
                    elif target_type == 'boolean':
                        df_result[col] = df_result[col].astype('bool')
                        
                except Exception as e:
                    errors.append(f"Erreur de conversion pour {col}: {e}")
            
            if errors:
                self.logger.warning(f"Erreurs de validation: {errors}")
            else:
                self.logger.info("Validation des types réussie")
            
            return df_result, errors
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la validation des types: {e}")
            raise
    
    def validate_ranges(self, df: pd.DataFrame, range_rules: Dict[str, Dict], **kwargs) -> tuple:
        """Valider les plages de valeurs"""
        try:
            errors = []
            valid_rows = pd.Series([True] * len(df))
            
            for col, rules in range_rules.items():
                if col not in df.columns:
                    errors.append(f"Colonne manquante: {col}")
                    continue
                
                if 'min' in rules:
                    mask = df[col] >= rules['min']
                    valid_rows &= mask
                    invalid_count = (~mask).sum()
                    if invalid_count > 0:
                        errors.append(f"{col}: {invalid_count} valeurs < {rules['min']}")
                
                if 'max' in rules:
                    mask = df[col] <= rules['max']
                    valid_rows &= mask
                    invalid_count = (~mask).sum()
                    if invalid_count > 0:
                        errors.append(f"{col}: {invalid_count} valeurs > {rules['max']}")
                
                if 'allowed_values' in rules:
                    mask = df[col].isin(rules['allowed_values'])
                    valid_rows &= mask
                    invalid_count = (~mask).sum()
                    if invalid_count > 0:
                        errors.append(f"{col}: {invalid_count} valeurs non autorisées")
            
            if kwargs.get('remove_invalid', False):
                df_result = df[valid_rows].copy()
                removed_count = len(df) - len(df_result)
                self.logger.info(f"Lignes invalides supprimées: {removed_count}")
            else:
                df_result = df.copy()
                df_result['_validation_errors'] = ~valid_rows
            
            return df_result, errors
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la validation des plages: {e}")
            raise
    
    def validate_patterns(self, df: pd.DataFrame, pattern_rules: Dict[str, str], **kwargs) -> tuple:
        """Valider avec des expressions régulières"""
        try:
            errors = []
            valid_rows = pd.Series([True] * len(df))
            
            for col, pattern in pattern_rules.items():
                if col not in df.columns:
                    errors.append(f"Colonne manquante: {col}")
                    continue
                
                mask = df[col].astype(str).str.match(pattern, na=False)
                valid_rows &= mask
                invalid_count = (~mask).sum()
                if invalid_count > 0:
                    errors.append(f"{col}: {invalid_count} valeurs ne correspondent pas au pattern")
            
            if kwargs.get('remove_invalid', False):
                df_result = df[valid_rows].copy()
                removed_count = len(df) - len(df_result)
                self.logger.info(f"Lignes avec patterns invalides supprimées: {removed_count}")
            else:
                df_result = df.copy()
                df_result['_pattern_validation_errors'] = ~valid_rows
            
            return df_result, errors
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la validation des patterns: {e}")
            raise

class DataTransformer(BaseTransformer):
    """Transformateur de données avancé"""
    
    def aggregate_data(self, df: pd.DataFrame, group_by: List[str], aggregations: Dict[str, Union[str, List[str]]], **kwargs) -> pd.DataFrame:
        """Agréger les données"""
        try:
            self.logger.info(f"Agrégation par: {group_by}")
            
            # Effectuer l'agrégation
            if isinstance(list(aggregations.values())[0], list):
                # Agrégations multiples par colonne
                agg_result = df.groupby(group_by).agg(aggregations)
                
                # Aplatir les colonnes multi-niveaux
                if kwargs.get('flatten_columns', True):
                    agg_result.columns = ['_'.join(col).strip() for col in agg_result.columns.values]
                    
            else:
                # Agrégation simple
                agg_result = df.groupby(group_by).agg(aggregations)
            
            # Réinitialiser l'index si demandé
            if kwargs.get('reset_index', True):
                agg_result = agg_result.reset_index()
            
            self.logger.info(f"Agrégation réussie: {len(agg_result)} groupes")
            return agg_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'agrégation: {e}")
            raise
    
    def pivot_data(self, df: pd.DataFrame, index: Union[str, List[str]], columns: str, values: str, **kwargs) -> pd.DataFrame:
        """Pivoter les données"""
        try:
            self.logger.info(f"Pivotement: index={index}, columns={columns}, values={values}")
            
            pivot_result = df.pivot_table(
                index=index,
                columns=columns,
                values=values,
                aggfunc=kwargs.get('aggfunc', 'mean'),
                fill_value=kwargs.get('fill_value', None)
            )
            
            # Aplatir les colonnes si demandé
            if kwargs.get('flatten_columns', True):
                pivot_result.columns.name = None
                if kwargs.get('reset_index', True):
                    pivot_result = pivot_result.reset_index()
            
            self.logger.info(f"Pivotement réussi: {pivot_result.shape}")
            return pivot_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors du pivotement: {e}")
            raise
    
    def merge_datasets(self, df1: pd.DataFrame, df2: pd.DataFrame, join_keys: Union[str, List[str]], how: str = 'inner', **kwargs) -> pd.DataFrame:
        """Fusionner des datasets"""
        try:
            self.logger.info(f"Fusion de datasets: {len(df1)} x {len(df2)} lignes")
            
            merge_result = pd.merge(
                df1, df2,
                on=join_keys,
                how=how,
                suffixes=kwargs.get('suffixes', ('_x', '_y')),
                validate=kwargs.get('validate', None)
            )
            
            self.logger.info(f"Fusion réussie: {len(merge_result)} lignes")
            return merge_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la fusion: {e}")
            raise
    
    def create_derived_columns(self, df: pd.DataFrame, derivations: Dict[str, Callable], **kwargs) -> pd.DataFrame:
        """Créer des colonnes dérivées"""
        try:
            df_result = df.copy()
            
            for col_name, func in derivations.items():
                try:
                    df_result[col_name] = func(df_result)
                    self.logger.info(f"Colonne dérivée créée: {col_name}")
                except Exception as e:
                    self.logger.warning(f"Erreur lors de la création de {col_name}: {e}")
            
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la création des colonnes dérivées: {e}")
            raise
    
    def normalize_data(self, df: pd.DataFrame, columns: List[str], method: str = 'minmax', **kwargs) -> pd.DataFrame:
        """Normaliser les données numériques"""
        try:
            df_result = df.copy()
            
            for col in columns:
                if col not in df_result.columns:
                    continue
                
                if method == 'minmax':
                    # Normalisation Min-Max (0-1)
                    min_val = df_result[col].min()
                    max_val = df_result[col].max()
                    df_result[col] = (df_result[col] - min_val) / (max_val - min_val)
                    
                elif method == 'zscore':
                    # Standardisation Z-score
                    mean_val = df_result[col].mean()
                    std_val = df_result[col].std()
                    df_result[col] = (df_result[col] - mean_val) / std_val
                    
                elif method == 'robust':
                    # Normalisation robuste (médiane et IQR)
                    median_val = df_result[col].median()
                    q75, q25 = np.percentile(df_result[col], [75, 25])
                    iqr = q75 - q25
                    df_result[col] = (df_result[col] - median_val) / iqr
            
            self.logger.info(f"Normalisation {method} appliquée aux colonnes: {columns}")
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la normalisation: {e}")
            raise

class TransformerPipeline:
    """Pipeline de transformation"""
    
    def __init__(self):
        self.logger = etl_logger.get_logger("transformer_pipeline")
        self.steps = []
    
    def add_step(self, transformer: BaseTransformer, method: str, **kwargs):
        """Ajouter une étape de transformation"""
        self.steps.append({
            'transformer': transformer,
            'method': method,
            'kwargs': kwargs
        })
        self.logger.info(f"Étape ajoutée: {transformer.__class__.__name__}.{method}")
    
    def execute(self, df: pd.DataFrame) -> pd.DataFrame:
        """Exécuter le pipeline"""
        try:
            self.logger.info(f"Démarrage du pipeline avec {len(self.steps)} étapes")
            result_df = df.copy()
            
            for i, step in enumerate(self.steps):
                self.logger.info(f"Exécution de l'étape {i+1}/{len(self.steps)}")
                
                transformer = step['transformer']
                method = step['method']
                kwargs = step['kwargs']
                
                # Exécuter la méthode de transformation
                transform_func = getattr(transformer, method)
                result_df = transform_func(result_df, **kwargs)
                
                self.logger.info(f"Étape {i+1} terminée: {len(result_df)} lignes")
            
            self.logger.info("Pipeline terminé avec succès")
            return result_df
            
        except Exception as e:
            self.logger.error(f"Erreur dans le pipeline à l'étape {i+1}: {e}")
            raise
