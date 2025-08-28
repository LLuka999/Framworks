package etl.transformers

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import com.typesafe.scalalogging.Logger
import scala.util.{Try, Success, Failure}
import scala.util.matching.Regex

/**
 * Transformateurs de données pour le nettoyage, validation et transformation
 */

// Trait de base pour tous les transformateurs
trait BaseTransformer {
  protected val logger: Logger = Logger(this.getClass.getName)
  def transform(df: DataFrame, options: Map[String, Any] = Map.empty): Try[DataFrame]
}

// Nettoyeur de données
class DataCleaner extends BaseTransformer {
  
  def removeDuplicates(df: DataFrame, subset: Seq[String] = Seq.empty): Try[DataFrame] = {
    Try {
      val initialCount = df.count()
      
      val cleanedDf = if (subset.nonEmpty) {
        df.dropDuplicates(subset)
      } else {
        df.dropDuplicates()
      }
      
      val removedCount = initialCount - cleanedDf.count()
      logger.info(s"Doublons supprimés: $removedCount lignes")
      
      cleanedDf
    } match {
      case Success(df) => Success(df)
      case Failure(ex) =>
        logger.error(s"Erreur lors de la suppression des doublons: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def handleMissingValues(df: DataFrame, strategy: String = "drop", fillValue: Any = null): Try[DataFrame] = {
    Try {
      strategy.toLowerCase match {
        case "drop" =>
          val cleanedDf = df.na.drop()
          logger.info(s"Lignes avec valeurs manquantes supprimées")
          cleanedDf
          
        case "fill" =>
          val cleanedDf = if (fillValue != null) {
            fillValue match {
              case value: Map[String, Any] @unchecked =>
                // Remplir par colonne
                df.na.fill(value.asInstanceOf[Map[String, Any]])
              case value =>
                // Remplir toutes les colonnes avec la même valeur
                df.na.fill(value)
            }
          } else {
            df.na.fill(0) // Valeur par défaut
          }
          logger.info(s"Valeurs manquantes remplies")
          cleanedDf
          
        case "interpolate" =>
          // Interpolation simple (moyenne pour les colonnes numériques)
          var resultDf = df
          df.schema.fields.foreach { field =>
            if (field.dataType.isInstanceOf[NumericType]) {
              val avgValue = df.agg(avg(field.name)).collect()(0).getDouble(0)
              resultDf = resultDf.na.fill(avgValue, Seq(field.name))
            }
          }
          logger.info(s"Valeurs manquantes interpolées")
          resultDf
          
        case _ =>
          throw new IllegalArgumentException(s"Stratégie non supportée: $strategy")
      }
    } match {
      case Success(df) => Success(df)
      case Failure(ex) =>
        logger.error(s"Erreur lors du traitement des valeurs manquantes: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def removeOutliers(df: DataFrame, columns: Seq[String], method: String = "iqr", options: Map[String, Double] = Map.empty): Try[DataFrame] = {
    Try {
      var resultDf = df
      
      columns.foreach { col =>
        if (df.columns.contains(col)) {
          method.toLowerCase match {
            case "iqr" =>
              val multiplier = options.getOrElse("multiplier", 1.5)
              val quantiles = df.stat.approxQuantile(col, Array(0.25, 0.75), 0.01)
              if (quantiles.length == 2) {
                val q1 = quantiles(0)
                val q3 = quantiles(1)
                val iqr = q3 - q1
                val lowerBound = q1 - multiplier * iqr
                val upperBound = q3 + multiplier * iqr
                
                resultDf = resultDf.filter(
                  resultDf(col) >= lowerBound && resultDf(col) <= upperBound
                )
              }
              
            case "zscore" =>
              val threshold = options.getOrElse("threshold", 3.0)
              val stats = df.agg(avg(col), stddev(col)).collect()(0)
              val mean = stats.getDouble(0)
              val stdDev = stats.getDouble(1)
              
              resultDf = resultDf.filter(
                abs((resultDf(col) - mean) / stdDev) < threshold
              )
              
            case "percentile" =>
              val lowerPercentile = options.getOrElse("lowerPercentile", 1.0) / 100.0
              val upperPercentile = options.getOrElse("upperPercentile", 99.0) / 100.0
              
              val bounds = df.stat.approxQuantile(col, Array(lowerPercentile, upperPercentile), 0.01)
              if (bounds.length == 2) {
                resultDf = resultDf.filter(
                  resultDf(col) >= bounds(0) && resultDf(col) <= bounds(1)
                )
              }
          }
        }
      }
      
      val removedCount = df.count() - resultDf.count()
      logger.info(s"Valeurs aberrantes supprimées: $removedCount lignes")
      
      resultDf
    } match {
      case Success(df) => Success(df)
      case Failure(ex) =>
        logger.error(s"Erreur lors de la suppression des valeurs aberrantes: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def standardizeText(df: DataFrame, columns: Seq[String], options: Map[String, Boolean] = Map.empty): Try[DataFrame] = {
    Try {
      var resultDf = df
      
      val lowercase = options.getOrElse("lowercase", true)
      val trimSpaces = options.getOrElse("trim", true)
      val removeSpecialChars = options.getOrElse("removeSpecialChars", false)
      val normalizeSpaces = options.getOrElse("normalizeSpaces", true)
      
      columns.foreach { col =>
        if (df.columns.contains(col)) {
          var colExpr = resultDf(col)
          
          if (trimSpaces) colExpr = trim(colExpr)
          if (lowercase) colExpr = lower(colExpr)
          if (removeSpecialChars) colExpr = regexp_replace(colExpr, "[^a-zA-Z0-9\\s]", "")
          if (normalizeSpaces) colExpr = regexp_replace(colExpr, "\\s+", " ")
          
          resultDf = resultDf.withColumn(col, colExpr)
        }
      }
      
      logger.info(s"Texte standardisé pour les colonnes: ${columns.mkString(", ")}")
      resultDf
    } match {
      case Success(df) => Success(df)
      case Failure(ex) =>
        logger.error(s"Erreur lors de la standardisation du texte: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  override def transform(df: DataFrame, options: Map[String, Any] = Map.empty): Try[DataFrame] = {
    // Transformation par défaut : suppression des doublons
    removeDuplicates(df)
  }
}

// Validateur de données
class DataValidator extends BaseTransformer {
  
  def validateDataTypes(df: DataFrame, typeMapping: Map[String, String], options: Map[String, Any] = Map.empty): Try[(DataFrame, List[String])] = {
    Try {
      var resultDf = df
      var errors = List.empty[String]
      
      typeMapping.foreach { case (col, targetType) =>
        if (!df.columns.contains(col)) {
          errors = errors :+ s"Colonne manquante: $col"
        } else {
          try {
            targetType.toLowerCase match {
              case "string" =>
                resultDf = resultDf.withColumn(col, resultDf(col).cast(StringType))
              case "integer" | "int" =>
                resultDf = resultDf.withColumn(col, resultDf(col).cast(IntegerType))
              case "long" =>
                resultDf = resultDf.withColumn(col, resultDf(col).cast(LongType))
              case "double" | "numeric" =>
                resultDf = resultDf.withColumn(col, resultDf(col).cast(DoubleType))
              case "boolean" | "bool" =>
                resultDf = resultDf.withColumn(col, resultDf(col).cast(BooleanType))
              case "date" =>
                resultDf = resultDf.withColumn(col, to_date(resultDf(col)))
              case "timestamp" | "datetime" =>
                resultDf = resultDf.withColumn(col, to_timestamp(resultDf(col)))
              case _ =>
                errors = errors :+ s"Type non supporté pour $col: $targetType"
            }
          } catch {
            case ex: Exception =>
              errors = errors :+ s"Erreur de conversion pour $col: ${ex.getMessage}"
          }
        }
      }
      
      if (errors.nonEmpty) {
        logger.warn(s"Erreurs de validation: ${errors.mkString(", ")}")
      } else {
        logger.info("Validation des types réussie")
      }
      
      (resultDf, errors)
    } match {
      case Success(result) => Success(result)
      case Failure(ex) =>
        logger.error(s"Erreur lors de la validation des types: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def validateRanges(df: DataFrame, rangeRules: Map[String, Map[String, Any]], options: Map[String, Any] = Map.empty): Try[(DataFrame, List[String])] = {
    Try {
      var errors = List.empty[String]
      var resultDf = df
      val removeInvalid = options.getOrElse("removeInvalid", false).asInstanceOf[Boolean]
      
      var validRowsCondition = lit(true)
      
      rangeRules.foreach { case (col, rules) =>
        if (!df.columns.contains(col)) {
          errors = errors :+ s"Colonne manquante: $col"
        } else {
          var colCondition = lit(true)
          
          rules.get("min").foreach { minVal =>
            val condition = df(col) >= lit(minVal)
            colCondition = colCondition && condition
            val invalidCount = df.filter(!condition).count()
            if (invalidCount > 0) {
              errors = errors :+ s"$col: $invalidCount valeurs < $minVal"
            }
          }
          
          rules.get("max").foreach { maxVal =>
            val condition = df(col) <= lit(maxVal)
            colCondition = colCondition && condition
            val invalidCount = df.filter(!condition).count()
            if (invalidCount > 0) {
              errors = errors :+ s"$col: $invalidCount valeurs > $maxVal"
            }
          }
          
          rules.get("allowedValues").foreach { allowedValues =>
            val values = allowedValues.asInstanceOf[Seq[Any]]
            val condition = df(col).isin(values: _*)
            colCondition = colCondition && condition
            val invalidCount = df.filter(!condition).count()
            if (invalidCount > 0) {
              errors = errors :+ s"$col: $invalidCount valeurs non autorisées"
            }
          }
          
          validRowsCondition = validRowsCondition && colCondition
        }
      }
      
      if (removeInvalid) {
        resultDf = df.filter(validRowsCondition)
        val removedCount = df.count() - resultDf.count()
        logger.info(s"Lignes invalides supprimées: $removedCount")
      } else {
        resultDf = df.withColumn("_validation_errors", !validRowsCondition)
      }
      
      (resultDf, errors)
    } match {
      case Success(result) => Success(result)
      case Failure(ex) =>
        logger.error(s"Erreur lors de la validation des plages: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def validatePatterns(df: DataFrame, patternRules: Map[String, String], options: Map[String, Any] = Map.empty): Try[(DataFrame, List[String])] = {
    Try {
      var errors = List.empty[String]
      var resultDf = df
      val removeInvalid = options.getOrElse("removeInvalid", false).asInstanceOf[Boolean]
      
      var validRowsCondition = lit(true)
      
      patternRules.foreach { case (col, pattern) =>
        if (!df.columns.contains(col)) {
          errors = errors :+ s"Colonne manquante: $col"
        } else {
          val condition = df(col).rlike(pattern)
          validRowsCondition = validRowsCondition && condition
          val invalidCount = df.filter(!condition).count()
          if (invalidCount > 0) {
            errors = errors :+ s"$col: $invalidCount valeurs ne correspondent pas au pattern"
          }
        }
      }
      
      if (removeInvalid) {
        resultDf = df.filter(validRowsCondition)
        val removedCount = df.count() - resultDf.count()
        logger.info(s"Lignes avec patterns invalides supprimées: $removedCount")
      } else {
        resultDf = df.withColumn("_pattern_validation_errors", !validRowsCondition)
      }
      
      (resultDf, errors)
    } match {
      case Success(result) => Success(result)
      case Failure(ex) =>
        logger.error(s"Erreur lors de la validation des patterns: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  override def transform(df: DataFrame, options: Map[String, Any] = Map.empty): Try[DataFrame] = {
    Success(df) // Validation par défaut : pas de changement
  }
}

// Transformateur de données avancé
class DataTransformer extends BaseTransformer {
  
  def aggregateData(df: DataFrame, groupByCols: Seq[String], aggregations: Map[String, String]): Try[DataFrame] = {
    Try {
      logger.info(s"Agrégation par: ${groupByCols.mkString(", ")}")
      
      val aggExprs = aggregations.map { case (col, aggFunc) =>
        aggFunc.toLowerCase match {
          case "sum" => sum(col).alias(s"${col}_sum")
          case "count" => count(col).alias(s"${col}_count")
          case "avg" | "mean" => avg(col).alias(s"${col}_avg")
          case "max" => max(col).alias(s"${col}_max")
          case "min" => min(col).alias(s"${col}_min")
          case "first" => first(col).alias(s"${col}_first")
          case "last" => last(col).alias(s"${col}_last")
          case "stddev" => stddev(col).alias(s"${col}_stddev")
          case _ => throw new IllegalArgumentException(s"Fonction d'agrégation non supportée: $aggFunc")
        }
      }.toSeq
      
      val resultDf = df.groupBy(groupByCols.map(col): _*).agg(aggExprs.head, aggExprs.tail: _*)
      
      logger.info(s"Agrégation réussie: ${resultDf.count()} groupes")
      resultDf
    } match {
      case Success(df) => Success(df)
      case Failure(ex) =>
        logger.error(s"Erreur lors de l'agrégation: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def pivotData(df: DataFrame, indexCols: Seq[String], pivotCol: String, valueCol: String, aggFunc: String = "sum"): Try[DataFrame] = {
    Try {
      logger.info(s"Pivotement: index=${indexCols.mkString(",")}, pivot=$pivotCol, value=$valueCol")
      
      val aggExpression = aggFunc.toLowerCase match {
        case "sum" => sum(valueCol)
        case "avg" | "mean" => avg(valueCol)
        case "count" => count(valueCol)
        case "max" => max(valueCol)
        case "min" => min(valueCol)
        case _ => throw new IllegalArgumentException(s"Fonction d'agrégation non supportée: $aggFunc")
      }
      
      val pivotDf = df.groupBy(indexCols.map(col): _*)
        .pivot(pivotCol)
        .agg(aggExpression)
      
      logger.info(s"Pivotement réussi: ${pivotDf.count()} lignes")
      pivotDf
    } match {
      case Success(df) => Success(df)
      case Failure(ex) =>
        logger.error(s"Erreur lors du pivotement: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def mergeDatasets(df1: DataFrame, df2: DataFrame, joinKeys: Seq[String], joinType: String = "inner"): Try[DataFrame] = {
    Try {
      logger.info(s"Fusion de datasets: ${df1.count()} x ${df2.count()} lignes")
      
      val joinCondition = joinKeys.map(key => df1(key) === df2(key)).reduce(_ && _)
      val mergedDf = df1.join(df2, joinCondition, joinType)
      
      logger.info(s"Fusion réussie: ${mergedDf.count()} lignes")
      mergedDf
    } match {
      case Success(df) => Success(df)
      case Failure(ex) =>
        logger.error(s"Erreur lors de la fusion: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def addDerivedColumn(df: DataFrame, columnName: String, expression: String): Try[DataFrame] = {
    Try {
      val resultDf = df.withColumn(columnName, expr(expression))
      logger.info(s"Colonne dérivée créée: $columnName")
      resultDf
    } match {
      case Success(df) => Success(df)
      case Failure(ex) =>
        logger.error(s"Erreur lors de la création de colonne dérivée: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  def normalizeData(df: DataFrame, columns: Seq[String], method: String = "minmax"): Try[DataFrame] = {
    Try {
      var resultDf = df
      
      columns.foreach { col =>
        if (df.columns.contains(col)) {
          method.toLowerCase match {
            case "minmax" =>
              val stats = df.agg(min(col), max(col)).collect()(0)
              val minVal = stats.getDouble(0)
              val maxVal = stats.getDouble(1)
              
              resultDf = resultDf.withColumn(col, 
                (resultDf(col) - minVal) / (maxVal - minVal)
              )
              
            case "zscore" =>
              val stats = df.agg(avg(col), stddev(col)).collect()(0)
              val meanVal = stats.getDouble(0)
              val stdVal = stats.getDouble(1)
              
              resultDf = resultDf.withColumn(col,
                (resultDf(col) - meanVal) / stdVal
              )
              
            case "robust" =>
              val quantiles = df.stat.approxQuantile(col, Array(0.25, 0.5, 0.75), 0.01)
              if (quantiles.length == 3) {
                val q1 = quantiles(0)
                val median = quantiles(1)
                val q3 = quantiles(2)
                val iqr = q3 - q1
                
                resultDf = resultDf.withColumn(col,
                  (resultDf(col) - median) / iqr
                )
              }
          }
        }
      }
      
      logger.info(s"Normalisation $method appliquée aux colonnes: ${columns.mkString(", ")}")
      resultDf
    } match {
      case Success(df) => Success(df)
      case Failure(ex) =>
        logger.error(s"Erreur lors de la normalisation: ${ex.getMessage}")
        Failure(ex)
    }
  }
  
  override def transform(df: DataFrame, options: Map[String, Any] = Map.empty): Try[DataFrame] = {
    Success(df) // Transformation par défaut : pas de changement
  }
}

// Pipeline de transformation
class TransformerPipeline {
  private var steps: List[(BaseTransformer, String, Map[String, Any])] = List.empty
  private val logger: Logger = Logger("TransformerPipeline")
  
  def addStep(transformer: BaseTransformer, method: String, options: Map[String, Any] = Map.empty): TransformerPipeline = {
    steps = steps :+ (transformer, method, options)
    logger.info(s"Étape ajoutée: ${transformer.getClass.getSimpleName}.$method")
    this
  }
  
  def execute(df: DataFrame): Try[DataFrame] = {
    Try {
      logger.info(s"Démarrage du pipeline avec ${steps.length} étapes")
      
      steps.zipWithIndex.foldLeft(Success(df): Try[DataFrame]) { case (currentDf, ((transformer, method, options), index)) =>
        currentDf.flatMap { df =>
          logger.info(s"Exécution de l'étape ${index + 1}/${steps.length}")
          
          // Exécuter la transformation selon la méthode
          val result = method match {
            case "removeDuplicates" =>
              transformer.asInstanceOf[DataCleaner].removeDuplicates(df, 
                options.getOrElse("subset", Seq.empty).asInstanceOf[Seq[String]])
            case "handleMissingValues" =>
              transformer.asInstanceOf[DataCleaner].handleMissingValues(df,
                options.getOrElse("strategy", "drop").asInstanceOf[String],
                options.getOrElse("fillValue", null))
            case "removeOutliers" =>
              transformer.asInstanceOf[DataCleaner].removeOutliers(df,
                options.getOrElse("columns", Seq.empty).asInstanceOf[Seq[String]],
                options.getOrElse("method", "iqr").asInstanceOf[String],
                options.getOrElse("outlierOptions", Map.empty).asInstanceOf[Map[String, Double]])
            case "standardizeText" =>
              transformer.asInstanceOf[DataCleaner].standardizeText(df,
                options.getOrElse("columns", Seq.empty).asInstanceOf[Seq[String]],
                options.getOrElse("textOptions", Map.empty).asInstanceOf[Map[String, Boolean]])
            case "aggregateData" =>
              transformer.asInstanceOf[DataTransformer].aggregateData(df,
                options.getOrElse("groupBy", Seq.empty).asInstanceOf[Seq[String]],
                options.getOrElse("aggregations", Map.empty).asInstanceOf[Map[String, String]])
            case "addDerivedColumn" =>
              transformer.asInstanceOf[DataTransformer].addDerivedColumn(df,
                options.getOrElse("columnName", "derived").asInstanceOf[String],
                options.getOrElse("expression", "1").asInstanceOf[String])
            case "normalizeData" =>
              transformer.asInstanceOf[DataTransformer].normalizeData(df,
                options.getOrElse("columns", Seq.empty).asInstanceOf[Seq[String]],
                options.getOrElse("method", "minmax").asInstanceOf[String])
            case _ =>
              transformer.transform(df, options)
          }
          
          result match {
            case Success(transformedDf) =>
              logger.info(s"Étape ${index + 1} terminée: ${transformedDf.count()} lignes")
              Success(transformedDf)
            case Failure(ex) =>
              logger.error(s"Erreur dans l'étape ${index + 1}: ${ex.getMessage}")
              Failure(ex)
          }
        }
      }
    }.flatten match {
      case Success(finalDf) =>
        logger.info("Pipeline terminé avec succès")
        Success(finalDf)
      case Failure(ex) =>
        logger.error(s"Erreur dans le pipeline: ${ex.getMessage}")
        Failure(ex)
    }
  }
}
