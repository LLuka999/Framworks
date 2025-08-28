"""
Transformateurs de données PySpark pour le nettoyage, validation et transformation
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import re
from typing import Dict, List, Any, Optional, Callable, Union
from datetime import datetime, timedelta
from config import PySparkETLConfig
from logger import get_logger, log_dataframe_info, log_performance_stats

logger = get_logger("transformers")

class BaseTransformer:
    """Classe de base pour tous les transformateurs PySpark"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.logger = logger
    
    def transform(self, df: DataFrame, **kwargs) -> DataFrame:
        """Méthode abstraite pour la transformation"""
        raise NotImplementedError("Cette méthode doit être implémentée par les sous-classes")

class DataCleaner(BaseTransformer):
    """Nettoyeur de données avec PySpark"""
    
    def remove_duplicates(self, df: DataFrame, subset: List[str] = None, **kwargs) -> DataFrame:
        """Supprimer les doublons avec optimisations PySpark"""
        try:
            initial_count = df.count()
            
            # Options pour l'optimisation
            keep = kwargs.get('keep', 'first')  # 'first', 'last'
            
            if subset:
                if keep == 'first':
                    # Utiliser dropDuplicates avec subset
                    df_cleaned = df.dropDuplicates(subset)
                elif keep == 'last':
                    # Pour garder le dernier, utiliser une window function
                    window_spec = Window.partitionBy(*subset).orderBy(monotonically_increasing_id().desc())
                    df_cleaned = df.withColumn("row_num", row_number().over(window_spec)) \
                                   .filter(col("row_num") == 1) \
                                   .drop("row_num")
                else:
                    df_cleaned = df.dropDuplicates(subset)
            else:
                df_cleaned = df.dropDuplicates()
            
            removed_count = initial_count - df_cleaned.count()
            self.logger.info(f"Doublons supprimés: {removed_count} lignes")
            
            log_performance_stats(self.spark, df_cleaned, "REMOVE_DUPLICATES")
            return df_cleaned
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la suppression des doublons: {e}")
            raise
    
    def handle_missing_values(self, df: DataFrame, strategy: str = 'drop', **kwargs) -> DataFrame:
        """Gérer les valeurs manquantes avec PySpark"""
        try:
            if strategy == 'drop':
                # Supprimer les lignes avec des valeurs manquantes
                threshold = kwargs.get('threshold', None)
                subset = kwargs.get('subset', None)
                
                if threshold:
                    df_result = df.dropna(thresh=threshold, subset=subset)
                else:
                    df_result = df.dropna(subset=subset)
                    
            elif strategy == 'fill':
                # Remplir les valeurs manquantes
                fill_value = kwargs.get('fill_value', 0)
                subset = kwargs.get('subset', None)
                
                if isinstance(fill_value, dict):
                    # Remplir par colonne
                    df_result = df.fillna(fill_value, subset=subset)
                else:
                    # Remplir toutes les colonnes avec la même valeur
                    df_result = df.fillna(fill_value, subset=subset)
                    
            elif strategy == 'interpolate':
                # Interpolation avec window functions
                df_result = self._interpolate_missing_values(df, **kwargs)
                
            elif strategy == 'forward_fill':
                # Forward fill avec window functions
                df_result = self._forward_fill_missing_values(df, **kwargs)
                
            elif strategy == 'backward_fill':
                # Backward fill avec window functions
                df_result = self._backward_fill_missing_values(df, **kwargs)
                
            elif strategy == 'mean':
                # Remplir avec la moyenne pour les colonnes numériques
                df_result = self._fill_with_statistics(df, 'mean', **kwargs)
                
            elif strategy == 'median':
                # Remplir avec la médiane pour les colonnes numériques
                df_result = self._fill_with_statistics(df, 'median', **kwargs)
                
            elif strategy == 'mode':
                # Remplir avec le mode (valeur la plus fréquente)
                df_result = self._fill_with_mode(df, **kwargs)
                
            else:
                raise ValueError(f"Stratégie non supportée: {strategy}")
            
            missing_before = df.select([sum(col(c).isNull().cast("int")).alias(c) for c in df.columns])
            missing_after = df_result.select([sum(col(c).isNull().cast("int")).alias(c) for c in df_result.columns])
            
            self.logger.info(f"Valeurs manquantes traitées avec la stratégie: {strategy}")
            log_performance_stats(self.spark, df_result, f"HANDLE_MISSING_{strategy.upper()}")
            
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors du traitement des valeurs manquantes: {e}")
            raise
    
    def _interpolate_missing_values(self, df: DataFrame, **kwargs) -> DataFrame:
        """Interpolation linéaire des valeurs manquantes"""
        order_column = kwargs.get('order_column')
        if not order_column:
            raise ValueError("order_column requis pour l'interpolation")
        
        numeric_columns = [field.name for field in df.schema.fields 
                          if isinstance(field.dataType, (IntegerType, LongType, FloatType, DoubleType))]
        
        df_result = df
        for col_name in numeric_columns:
            if col_name != order_column:
                window_spec = Window.orderBy(order_column).rowsBetween(-1, 1)
                df_result = df_result.withColumn(
                    col_name,
                    when(col(col_name).isNull(), 
                         avg(col(col_name)).over(window_spec)).otherwise(col(col_name))
                )
        
        return df_result
    
    def _forward_fill_missing_values(self, df: DataFrame, **kwargs) -> DataFrame:
        """Forward fill des valeurs manquantes"""
        order_column = kwargs.get('order_column')
        if not order_column:
            raise ValueError("order_column requis pour le forward fill")
        
        window_spec = Window.orderBy(order_column).rowsBetween(Window.unboundedPreceding, 0)
        
        df_result = df
        for col_name in df.columns:
            if col_name != order_column:
                df_result = df_result.withColumn(
                    col_name,
                    when(col(col_name).isNull(),
                         last(col(col_name), ignorenulls=True).over(window_spec)).otherwise(col(col_name))
                )
        
        return df_result
    
    def _backward_fill_missing_values(self, df: DataFrame, **kwargs) -> DataFrame:
        """Backward fill des valeurs manquantes"""
        order_column = kwargs.get('order_column')
        if not order_column:
            raise ValueError("order_column requis pour le backward fill")
        
        window_spec = Window.orderBy(col(order_column).desc()).rowsBetween(Window.unboundedPreceding, 0)
        
        df_result = df
        for col_name in df.columns:
            if col_name != order_column:
                df_result = df_result.withColumn(
                    col_name,
                    when(col(col_name).isNull(),
                         last(col(col_name), ignorenulls=True).over(window_spec)).otherwise(col(col_name))
                )
        
        # Remettre l'ordre original
        df_result = df_result.orderBy(order_column)
        return df_result
    
    def _fill_with_statistics(self, df: DataFrame, statistic: str, **kwargs) -> DataFrame:
        """Remplir avec des statistiques (mean, median)"""
        numeric_columns = kwargs.get('columns') or [field.name for field in df.schema.fields 
                                                    if isinstance(field.dataType, (IntegerType, LongType, FloatType, DoubleType))]
        
        df_result = df
        for col_name in numeric_columns:
            if statistic == 'mean':
                stat_value = df.select(avg(col(col_name))).collect()[0][0]
            elif statistic == 'median':
                stat_value = df.select(expr(f"percentile_approx({col_name}, 0.5)")).collect()[0][0]
            
            if stat_value is not None:
                df_result = df_result.fillna({col_name: stat_value})
        
        return df_result
    
    def _fill_with_mode(self, df: DataFrame, **kwargs) -> DataFrame:
        """Remplir avec le mode (valeur la plus fréquente)"""
        columns = kwargs.get('columns', df.columns)
        
        df_result = df
        for col_name in columns:
            # Trouver la valeur la plus fréquente
            mode_value = df.groupBy(col_name).count().orderBy(desc("count")).first()
            if mode_value and mode_value[0] is not None:
                df_result = df_result.fillna({col_name: mode_value[0]})
        
        return df_result
    
    def remove_outliers(self, df: DataFrame, columns: List[str], method: str = 'iqr', **kwargs) -> DataFrame:
        """Supprimer les valeurs aberrantes avec PySpark"""
        try:
            df_result = df
            
            for col_name in columns:
                if col_name not in df.columns:
                    continue
                
                if method == 'iqr':
                    # Méthode IQR avec percentiles
                    multiplier = kwargs.get('multiplier', 1.5)
                    
                    quantiles = df.select(
                        expr(f"percentile_approx({col_name}, 0.25)").alias("q1"),
                        expr(f"percentile_approx({col_name}, 0.75)").alias("q3")
                    ).collect()[0]
                    
                    q1, q3 = quantiles["q1"], quantiles["q3"]
                    iqr = q3 - q1
                    lower_bound = q1 - multiplier * iqr
                    upper_bound = q3 + multiplier * iqr
                    
                    df_result = df_result.filter(
                        (col(col_name) >= lower_bound) & (col(col_name) <= upper_bound)
                    )
                    
                elif method == 'zscore':
                    # Méthode Z-score
                    threshold = kwargs.get('threshold', 3)
                    
                    stats = df.select(
                        avg(col(col_name)).alias("mean"),
                        stddev(col(col_name)).alias("stddev")
                    ).collect()[0]
                    
                    mean_val, stddev_val = stats["mean"], stats["stddev"]
                    
                    if stddev_val and stddev_val > 0:
                        df_result = df_result.withColumn(
                            "z_score",
                            abs((col(col_name) - mean_val) / stddev_val)
                        ).filter(col("z_score") < threshold).drop("z_score")
                    
                elif method == 'percentile':
                    # Méthode percentile
                    lower_percentile = kwargs.get('lower_percentile', 1) / 100
                    upper_percentile = kwargs.get('upper_percentile', 99) / 100
                    
                    bounds = df.select(
                        expr(f"percentile_approx({col_name}, {lower_percentile})").alias("lower"),
                        expr(f"percentile_approx({col_name}, {upper_percentile})").alias("upper")
                    ).collect()[0]
                    
                    lower_bound, upper_bound = bounds["lower"], bounds["upper"]
                    
                    df_result = df_result.filter(
                        (col(col_name) >= lower_bound) & (col(col_name) <= upper_bound)
                    )
            
            removed_count = df.count() - df_result.count()
            self.logger.info(f"Valeurs aberrantes supprimées ({method}): {removed_count} lignes")
            
            log_performance_stats(self.spark, df_result, f"REMOVE_OUTLIERS_{method.upper()}")
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la suppression des valeurs aberrantes: {e}")
            raise
    
    def standardize_text(self, df: DataFrame, columns: List[str], **kwargs) -> DataFrame:
        """Standardiser le texte avec PySpark"""
        try:
            df_result = df
            
            for col_name in columns:
                if col_name not in df.columns:
                    continue
                
                # Convertir en string si nécessaire
                df_result = df_result.withColumn(col_name, col(col_name).cast(StringType()))
                
                # Options de nettoyage
                if kwargs.get('lowercase', True):
                    df_result = df_result.withColumn(col_name, lower(col(col_name)))
                
                if kwargs.get('uppercase', False):
                    df_result = df_result.withColumn(col_name, upper(col(col_name)))
                
                if kwargs.get('trim', True):
                    df_result = df_result.withColumn(col_name, trim(col(col_name)))
                
                if kwargs.get('remove_special_chars', False):
                    df_result = df_result.withColumn(
                        col_name, 
                        regexp_replace(col(col_name), r'[^a-zA-Z0-9\s]', '')
                    )
                
                if kwargs.get('normalize_spaces', True):
                    df_result = df_result.withColumn(
                        col_name,
                        regexp_replace(col(col_name), r'\s+', ' ')
                    )
                
                if kwargs.get('remove_accents', False):
                    # Utiliser une UDF pour supprimer les accents
                    from pyspark.sql.functions import udf
                    import unicodedata
                    
                    def remove_accents_udf(text):
                        if text is None:
                            return None
                        return ''.join(c for c in unicodedata.normalize('NFD', text) 
                                     if unicodedata.category(c) != 'Mn')
                    
                    remove_accents_func = udf(remove_accents_udf, StringType())
                    df_result = df_result.withColumn(col_name, remove_accents_func(col(col_name)))
                
                # Expressions régulières personnalisées
                custom_regex = kwargs.get('custom_regex', {})
                for pattern, replacement in custom_regex.items():
                    df_result = df_result.withColumn(
                        col_name,
                        regexp_replace(col(col_name), pattern, replacement)
                    )
            
            self.logger.info(f"Texte standardisé pour les colonnes: {columns}")
            log_performance_stats(self.spark, df_result, "STANDARDIZE_TEXT")
            
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la standardisation du texte: {e}")
            raise
    
    def detect_and_fix_encoding_issues(self, df: DataFrame, columns: List[str], **kwargs) -> DataFrame:
        """Détecter et corriger les problèmes d'encodage"""
        try:
            df_result = df
            
            for col_name in columns:
                if col_name not in df.columns:
                    continue
                
                # Corriger les caractères mal encodés courants
                fixes = {
                    'Ã©': 'é', 'Ã¨': 'è', 'Ã ': 'à', 'Ã§': 'ç',
                    'Ã´': 'ô', 'Ã®': 'î', 'Ãª': 'ê', 'Ã¢': 'â',
                    'Ã¹': 'ù', 'Ã»': 'û', 'â€™': "'", 'â€œ': '"', 'â€\x9d': '"'
                }
                
                for wrong, correct in fixes.items():
                    df_result = df_result.withColumn(
                        col_name,
                        regexp_replace(col(col_name), wrong, correct)
                    )
            
            self.logger.info(f"Problèmes d'encodage corrigés pour: {columns}")
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la correction d'encodage: {e}")
            raise
    
    def transform(self, df: DataFrame, **kwargs) -> DataFrame:
        """Transformation par défaut : suppression des doublons"""
        return self.remove_duplicates(df, **kwargs)

class DataValidator(BaseTransformer):
    """Validateur de données avec PySpark"""
    
    def validate_data_types(self, df: DataFrame, type_mapping: Dict[str, str], **kwargs) -> tuple:
        """Valider et convertir les types de données"""
        try:
            df_result = df
            errors = []
            
            for col_name, target_type in type_mapping.items():
                if col_name not in df.columns:
                    errors.append(f"Colonne manquante: {col_name}")
                    continue
                
                try:
                    if target_type == 'string':
                        df_result = df_result.withColumn(col_name, col(col_name).cast(StringType()))
                    elif target_type == 'integer':
                        df_result = df_result.withColumn(col_name, col(col_name).cast(IntegerType()))
                    elif target_type == 'long':
                        df_result = df_result.withColumn(col_name, col(col_name).cast(LongType()))
                    elif target_type == 'double':
                        df_result = df_result.withColumn(col_name, col(col_name).cast(DoubleType()))
                    elif target_type == 'float':
                        df_result = df_result.withColumn(col_name, col(col_name).cast(FloatType()))
                    elif target_type == 'boolean':
                        df_result = df_result.withColumn(col_name, col(col_name).cast(BooleanType()))
                    elif target_type == 'date':
                        date_format = kwargs.get(f'{col_name}_format', 'yyyy-MM-dd')
                        df_result = df_result.withColumn(col_name, to_date(col(col_name), date_format))
                    elif target_type == 'timestamp':
                        timestamp_format = kwargs.get(f'{col_name}_format', 'yyyy-MM-dd HH:mm:ss')
                        df_result = df_result.withColumn(col_name, to_timestamp(col(col_name), timestamp_format))
                    elif target_type == 'decimal':
                        precision = kwargs.get(f'{col_name}_precision', 10)
                        scale = kwargs.get(f'{col_name}_scale', 2)
                        df_result = df_result.withColumn(col_name, col(col_name).cast(DecimalType(precision, scale)))
                        
                except Exception as e:
                    errors.append(f"Erreur de conversion pour {col_name}: {e}")
            
            if errors:
                self.logger.warning(f"Erreurs de validation: {errors}")
            else:
                self.logger.info("Validation des types réussie")
            
            log_performance_stats(self.spark, df_result, "VALIDATE_TYPES")
            return df_result, errors
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la validation des types: {e}")
            raise
    
    def validate_ranges(self, df: DataFrame, range_rules: Dict[str, Dict], **kwargs) -> tuple:
        """Valider les plages de valeurs"""
        try:
            errors = []
            df_result = df
            
            # Créer une colonne de validation globale
            validation_expr = lit(True)
            
            for col_name, rules in range_rules.items():
                if col_name not in df.columns:
                    errors.append(f"Colonne manquante: {col_name}")
                    continue
                
                col_validation = lit(True)
                
                if 'min' in rules:
                    min_val = rules['min']
                    min_check = col(col_name) >= min_val
                    col_validation = col_validation & min_check
                    
                    # Compter les violations
                    invalid_count = df.filter(~min_check).count()
                    if invalid_count > 0:
                        errors.append(f"{col_name}: {invalid_count} valeurs < {min_val}")
                
                if 'max' in rules:
                    max_val = rules['max']
                    max_check = col(col_name) <= max_val
                    col_validation = col_validation & max_check
                    
                    invalid_count = df.filter(~max_check).count()
                    if invalid_count > 0:
                        errors.append(f"{col_name}: {invalid_count} valeurs > {max_val}")
                
                if 'allowed_values' in rules:
                    allowed_values = rules['allowed_values']
                    allowed_check = col(col_name).isin(allowed_values)
                    col_validation = col_validation & allowed_check
                    
                    invalid_count = df.filter(~allowed_check).count()
                    if invalid_count > 0:
                        errors.append(f"{col_name}: {invalid_count} valeurs non autorisées")
                
                validation_expr = validation_expr & col_validation
            
            if kwargs.get('remove_invalid', False):
                df_result = df.filter(validation_expr)
                removed_count = df.count() - df_result.count()
                self.logger.info(f"Lignes invalides supprimées: {removed_count}")
            else:
                df_result = df.withColumn('_validation_errors', ~validation_expr)
            
            log_performance_stats(self.spark, df_result, "VALIDATE_RANGES")
            return df_result, errors
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la validation des plages: {e}")
            raise
    
    def validate_patterns(self, df: DataFrame, pattern_rules: Dict[str, str], **kwargs) -> tuple:
        """Valider avec des expressions régulières"""
        try:
            errors = []
            df_result = df
            
            validation_expr = lit(True)
            
            for col_name, pattern in pattern_rules.items():
                if col_name not in df.columns:
                    errors.append(f"Colonne manquante: {col_name}")
                    continue
                
                pattern_check = col(col_name).rlike(pattern)
                validation_expr = validation_expr & pattern_check
                
                invalid_count = df.filter(~pattern_check).count()
                if invalid_count > 0:
                    errors.append(f"{col_name}: {invalid_count} valeurs ne correspondent pas au pattern")
            
            if kwargs.get('remove_invalid', False):
                df_result = df.filter(validation_expr)
                removed_count = df.count() - df_result.count()
                self.logger.info(f"Lignes avec patterns invalides supprimées: {removed_count}")
            else:
                df_result = df.withColumn('_pattern_validation_errors', ~validation_expr)
            
            log_performance_stats(self.spark, df_result, "VALIDATE_PATTERNS")
            return df_result, errors
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la validation des patterns: {e}")
            raise
    
    def validate_business_rules(self, df: DataFrame, business_rules: Dict[str, str], **kwargs) -> tuple:
        """Valider des règles métier personnalisées"""
        try:
            errors = []
            df_result = df
            
            validation_expr = lit(True)
            
            for rule_name, rule_expression in business_rules.items():
                try:
                    rule_check = expr(rule_expression)
                    validation_expr = validation_expr & rule_check
                    
                    invalid_count = df.filter(~rule_check).count()
                    if invalid_count > 0:
                        errors.append(f"{rule_name}: {invalid_count} violations de règle métier")
                        
                except Exception as e:
                    errors.append(f"Erreur dans la règle {rule_name}: {e}")
            
            if kwargs.get('remove_invalid', False):
                df_result = df.filter(validation_expr)
                removed_count = df.count() - df_result.count()
                self.logger.info(f"Lignes violant les règles métier supprimées: {removed_count}")
            else:
                df_result = df.withColumn('_business_rule_errors', ~validation_expr)
            
            log_performance_stats(self.spark, df_result, "VALIDATE_BUSINESS_RULES")
            return df_result, errors
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la validation des règles métier: {e}")
            raise
    
    def transform(self, df: DataFrame, **kwargs) -> DataFrame:
        """Validation par défaut : pas de changement"""
        return df

class DataTransformer(BaseTransformer):
    """Transformateur de données avancé avec PySpark"""
    
    def aggregate_data(self, df: DataFrame, group_by: List[str], aggregations: Dict[str, Union[str, List[str]]], **kwargs) -> DataFrame:
        """Agréger les données avec PySpark"""
        try:
            self.logger.info(f"Agrégation par: {group_by}")
            
            # Construire les expressions d'agrégation
            agg_exprs = []
            
            for col_name, agg_funcs in aggregations.items():
                if isinstance(agg_funcs, str):
                    agg_funcs = [agg_funcs]
                
                for agg_func in agg_funcs:
                    if agg_func == 'sum':
                        agg_exprs.append(sum(col_name).alias(f"{col_name}_sum"))
                    elif agg_func == 'avg' or agg_func == 'mean':
                        agg_exprs.append(avg(col_name).alias(f"{col_name}_avg"))
                    elif agg_func == 'count':
                        agg_exprs.append(count(col_name).alias(f"{col_name}_count"))
                    elif agg_func == 'min':
                        agg_exprs.append(min(col_name).alias(f"{col_name}_min"))
                    elif agg_func == 'max':
                        agg_exprs.append(max(col_name).alias(f"{col_name}_max"))
                    elif agg_func == 'stddev':
                        agg_exprs.append(stddev(col_name).alias(f"{col_name}_stddev"))
                    elif agg_func == 'variance':
                        agg_exprs.append(variance(col_name).alias(f"{col_name}_variance"))
                    elif agg_func == 'first':
                        agg_exprs.append(first(col_name).alias(f"{col_name}_first"))
                    elif agg_func == 'last':
                        agg_exprs.append(last(col_name).alias(f"{col_name}_last"))
                    elif agg_func == 'collect_list':
                        agg_exprs.append(collect_list(col_name).alias(f"{col_name}_list"))
                    elif agg_func == 'collect_set':
                        agg_exprs.append(collect_set(col_name).alias(f"{col_name}_set"))
                    else:
                        raise ValueError(f"Fonction d'agrégation non supportée: {agg_func}")
            
            # Effectuer l'agrégation
            agg_result = df.groupBy(*group_by).agg(*agg_exprs)
            
            # Réinitialiser l'index si demandé (déjà fait automatiquement avec PySpark)
            if kwargs.get('sort_by'):
                agg_result = agg_result.orderBy(kwargs['sort_by'])
            
            self.logger.info(f"Agrégation réussie: {agg_result.count()} groupes")
            log_performance_stats(self.spark, agg_result, "AGGREGATE_DATA")
            
            return agg_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'agrégation: {e}")
            raise
    
    def pivot_data(self, df: DataFrame, index: Union[str, List[str]], pivot_column: str, 
                   value_columns: Union[str, List[str]], **kwargs) -> DataFrame:
        """Pivoter les données avec PySpark"""
        try:
            self.logger.info(f"Pivotement: index={index}, pivot={pivot_column}, values={value_columns}")
            
            if isinstance(index, str):
                index = [index]
            if isinstance(value_columns, str):
                value_columns = [value_columns]
            
            # Fonction d'agrégation
            agg_func = kwargs.get('agg_func', 'sum')
            
            # Limiter les valeurs de pivot si spécifié (pour la performance)
            pivot_values = kwargs.get('pivot_values')
            
            # Effectuer le pivot
            grouped_df = df.groupBy(*index)
            
            if pivot_values:
                pivot_df = grouped_df.pivot(pivot_column, pivot_values)
            else:
                pivot_df = grouped_df.pivot(pivot_column)
            
            # Appliquer l'agrégation pour chaque colonne de valeur
            if agg_func == 'sum':
                result_df = pivot_df.sum(*value_columns)
            elif agg_func == 'avg':
                result_df = pivot_df.avg(*value_columns)
            elif agg_func == 'count':
                result_df = pivot_df.count()
            elif agg_func == 'max':
                result_df = pivot_df.max(*value_columns)
            elif agg_func == 'min':
                result_df = pivot_df.min(*value_columns)
            else:
                # Agrégation personnalisée
                agg_exprs = [globals()[agg_func](col) for col in value_columns]
                result_df = pivot_df.agg(*agg_exprs)
            
            self.logger.info(f"Pivotement réussi: {result_df.count()} lignes")
            log_performance_stats(self.spark, result_df, "PIVOT_DATA")
            
            return result_df
            
        except Exception as e:
            self.logger.error(f"Erreur lors du pivotement: {e}")
            raise
    
    def merge_datasets(self, df1: DataFrame, df2: DataFrame, join_keys: Union[str, List[str]], 
                       how: str = 'inner', **kwargs) -> DataFrame:
        """Fusionner des datasets avec PySpark"""
        try:
            self.logger.info(f"Fusion de datasets: {df1.count()} x {df2.count()} lignes")
            
            if isinstance(join_keys, str):
                join_keys = [join_keys]
            
            # Construire la condition de jointure
            join_condition = None
            for key in join_keys:
                condition = df1[key] == df2[key]
                if join_condition is None:
                    join_condition = condition
                else:
                    join_condition = join_condition & condition
            
            # Gestion des suffixes pour les colonnes dupliquées
            suffixes = kwargs.get('suffixes', ('_left', '_right'))
            
            if suffixes:
                # Renommer les colonnes dupliquées
                df1_cols = set(df1.columns)
                df2_cols = set(df2.columns)
                common_cols = df1_cols & df2_cols - set(join_keys)
                
                for col_name in common_cols:
                    df1 = df1.withColumnRenamed(col_name, f"{col_name}{suffixes[0]}")
                    df2 = df2.withColumnRenamed(col_name, f"{col_name}{suffixes[1]}")
            
            # Effectuer la jointure
            merge_result = df1.join(df2, join_condition, how)
            
            # Optimisations pour de grosses jointures
            if kwargs.get('broadcast_hint'):
                if kwargs['broadcast_hint'] == 'left':
                    merge_result = df1.hint("broadcast").join(df2, join_condition, how)
                elif kwargs['broadcast_hint'] == 'right':
                    merge_result = df1.join(df2.hint("broadcast"), join_condition, how)
            
            self.logger.info(f"Fusion réussie: {merge_result.count()} lignes")
            log_performance_stats(self.spark, merge_result, f"MERGE_{how.upper()}")
            
            return merge_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la fusion: {e}")
            raise
    
    def create_derived_columns(self, df: DataFrame, derivations: Dict[str, str], **kwargs) -> DataFrame:
        """Créer des colonnes dérivées avec des expressions SQL"""
        try:
            df_result = df
            
            for col_name, expression in derivations.items():
                try:
                    df_result = df_result.withColumn(col_name, expr(expression))
                    self.logger.info(f"Colonne dérivée créée: {col_name}")
                except Exception as e:
                    self.logger.warning(f"Erreur lors de la création de {col_name}: {e}")
            
            log_performance_stats(self.spark, df_result, "CREATE_DERIVED_COLUMNS")
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la création des colonnes dérivées: {e}")
            raise
    
    def normalize_data(self, df: DataFrame, columns: List[str], method: str = 'minmax', **kwargs) -> DataFrame:
        """Normaliser les données numériques avec PySpark"""
        try:
            df_result = df
            
            for col_name in columns:
                if col_name not in df.columns:
                    continue
                
                if method == 'minmax':
                    # Normalisation Min-Max (0-1)
                    stats = df.select(
                        min(col_name).alias("min_val"),
                        max(col_name).alias("max_val")
                    ).collect()[0]
                    
                    min_val, max_val = stats["min_val"], stats["max_val"]
                    
                    if max_val != min_val:
                        df_result = df_result.withColumn(
                            col_name,
                            (col(col_name) - min_val) / (max_val - min_val)
                        )
                    
                elif method == 'zscore':
                    # Standardisation Z-score
                    stats = df.select(
                        avg(col_name).alias("mean_val"),
                        stddev(col_name).alias("stddev_val")
                    ).collect()[0]
                    
                    mean_val, stddev_val = stats["mean_val"], stats["stddev_val"]
                    
                    if stddev_val and stddev_val > 0:
                        df_result = df_result.withColumn(
                            col_name,
                            (col(col_name) - mean_val) / stddev_val
                        )
                    
                elif method == 'robust':
                    # Normalisation robuste (médiane et IQR)
                    stats = df.select(
                        expr(f"percentile_approx({col_name}, 0.5)").alias("median_val"),
                        expr(f"percentile_approx({col_name}, 0.25)").alias("q1"),
                        expr(f"percentile_approx({col_name}, 0.75)").alias("q3")
                    ).collect()[0]
                    
                    median_val = stats["median_val"]
                    q1, q3 = stats["q1"], stats["q3"]
                    iqr = q3 - q1
                    
                    if iqr > 0:
                        df_result = df_result.withColumn(
                            col_name,
                            (col(col_name) - median_val) / iqr
                        )
            
            self.logger.info(f"Normalisation {method} appliquée aux colonnes: {columns}")
            log_performance_stats(self.spark, df_result, f"NORMALIZE_{method.upper()}")
            
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de la normalisation: {e}")
            raise
    
    def window_functions(self, df: DataFrame, window_specs: Dict[str, Dict], **kwargs) -> DataFrame:
        """Appliquer des fonctions de fenêtre"""
        try:
            df_result = df
            
            for col_name, spec in window_specs.items():
                partition_by = spec.get('partition_by', [])
                order_by = spec.get('order_by', [])
                function = spec.get('function', 'row_number')
                
                # Créer la spécification de fenêtre
                window_spec = Window.partitionBy(*partition_by).orderBy(*order_by)
                
                # Ajouter des limites de lignes si spécifiées
                if 'rows_between' in spec:
                    start, end = spec['rows_between']
                    window_spec = window_spec.rowsBetween(start, end)
                
                # Appliquer la fonction de fenêtre
                if function == 'row_number':
                    df_result = df_result.withColumn(col_name, row_number().over(window_spec))
                elif function == 'rank':
                    df_result = df_result.withColumn(col_name, rank().over(window_spec))
                elif function == 'dense_rank':
                    df_result = df_result.withColumn(col_name, dense_rank().over(window_spec))
                elif function == 'lag':
                    offset = spec.get('offset', 1)
                    default_value = spec.get('default_value')
                    source_col = spec.get('source_column', partition_by[0] if partition_by else df.columns[0])
                    df_result = df_result.withColumn(col_name, lag(source_col, offset, default_value).over(window_spec))
                elif function == 'lead':
                    offset = spec.get('offset', 1)
                    default_value = spec.get('default_value')
                    source_col = spec.get('source_column', partition_by[0] if partition_by else df.columns[0])
                    df_result = df_result.withColumn(col_name, lead(source_col, offset, default_value).over(window_spec))
                elif function == 'sum':
                    source_col = spec.get('source_column')
                    df_result = df_result.withColumn(col_name, sum(source_col).over(window_spec))
                elif function == 'avg':
                    source_col = spec.get('source_column')
                    df_result = df_result.withColumn(col_name, avg(source_col).over(window_spec))
            
            log_performance_stats(self.spark, df_result, "WINDOW_FUNCTIONS")
            return df_result
            
        except Exception as e:
            self.logger.error(f"Erreur lors de l'application des fonctions de fenêtre: {e}")
            raise
    
    def transform(self, df: DataFrame, **kwargs) -> DataFrame:
        """Transformation par défaut : pas de changement"""
        return df

class TransformerPipeline:
    """Pipeline de transformation PySpark"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.logger = get_logger("transformer_pipeline")
        self.steps = []
    
    def add_step(self, transformer: BaseTransformer, method: str, **kwargs):
        """Ajouter une étape de transformation"""
        self.steps.append({
            'transformer': transformer,
            'method': method,
            'kwargs': kwargs
        })
        self.logger.info(f"Étape ajoutée: {transformer.__class__.__name__}.{method}")
        return self
    
    def execute(self, df: DataFrame, **kwargs) -> DataFrame:
        """Exécuter le pipeline"""
        try:
            self.logger.info(f"Démarrage du pipeline PySpark avec {len(self.steps)} étapes")
            
            result_df = df
            
            # Optionnel : mise en cache du DataFrame initial
            if kwargs.get('cache_intermediate', False):
                result_df = result_df.cache()
            
            for i, step in enumerate(self.steps):
                self.logger.info(f"Exécution de l'étape {i+1}/{len(self.steps)}")
                
                transformer = step['transformer']
                method = step['method']
                step_kwargs = step['kwargs']
                
                # Exécuter la méthode de transformation
                transform_func = getattr(transformer, method)
                result_df = transform_func(result_df, **step_kwargs)
                
                # Logging des performances de l'étape
                log_dataframe_info(result_df, f"Step {i+1} Result")
                self.logger.info(f"Étape {i+1} terminée: {result_df.count()} lignes")
                
                # Optionnel : mise en cache des résultats intermédiaires
                if kwargs.get('cache_intermediate', False) and i < len(self.steps) - 1:
                    result_df = result_df.cache()
            
            # Optimisation finale
            if kwargs.get('optimize_final', True):
                # Repartition si nécessaire
                target_partitions = kwargs.get('target_partitions')
                if target_partitions:
                    result_df = result_df.repartition(target_partitions)
                elif result_df.rdd.getNumPartitions() > self.spark.sparkContext.defaultParallelism * 2:
                    result_df = result_df.coalesce(self.spark.sparkContext.defaultParallelism)
            
            self.logger.info("Pipeline PySpark terminé avec succès")
            log_performance_stats(self.spark, result_df, "PIPELINE_COMPLETE")
            
            return result_df
            
        except Exception as e:
            self.logger.error(f"Erreur dans le pipeline PySpark à l'étape {i+1}: {e}")
            raise
