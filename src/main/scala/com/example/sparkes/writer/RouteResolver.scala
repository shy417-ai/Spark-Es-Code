package com.example.sparkes.writer

import com.example.sparkes.model.IndexRule
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StringType, StructField, StructType, TimestampType}
import org.apache.spark.sql.{DataFrame, Row}

final case class RoutedData(businessRows: DataFrame, errorRows: DataFrame)

object RouteResolver {
  private val ValidIndexName = "^[a-z0-9][a-z0-9._-]*$"

  def resolve(source: DataFrame, rules: Seq[IndexRule], batchLabel: String): RoutedData = {
    val rows = rules.map { rule =>
      Row(rule.moduleId, rule.tier, rule.targetIndex, rule.indexPrefix, rule.bucketCount, rule.docCount,
        rule.lastBatchId.orNull, rule.enabled, rule.createdAt, rule.updatedAt)
    }
    val ruleFrame = source.sparkSession.createDataFrame(source.sparkSession.sparkContext.parallelize(rows), RuleSchema)
    resolve(source, ruleFrame, batchLabel)
  }

  def resolve(source: DataFrame, rules: DataFrame, batchLabel: String): RoutedData = {
    val originalColumns = source.columns.toSeq
    val preparedRules = rules.select(
      col("module_id").cast(StringType).as("__rule_module_id"),
      col("tier").cast(StringType).as("__rule_tier"),
      col("target_index").cast(StringType).as("__rule_target_index"),
      col("index_prefix").cast(StringType).as("__rule_index_prefix"),
      col("bucket_count").cast(IntegerType).as("__rule_bucket_count"),
      col("enabled").cast(BooleanType).as("__rule_enabled")
    )
    val sourceWithKey = source.withColumn("__source_module_id", trim(col("module_id").cast(StringType)))
    val joined = sourceWithKey.join(
      broadcast(preparedRules),
      sourceWithKey("__source_module_id") === preparedRules("__rule_module_id"),
      "left"
    )
    val docId = trim(col("doc_id").cast(StringType))
    val moduleId = col("__source_module_id")
    val normalRule = col("__rule_tier").isin("HEAD", "MID", "TAIL") && col("__rule_bucket_count") === lit(1) &&
      length(trim(col("__rule_target_index"))).gt(0) &&
      length(trim(col("__rule_index_prefix"))).eqNullSafe(0) &&
      col("__rule_target_index").rlike(ValidIndexName)
    val bucketedRule = col("__rule_tier") === lit("HEAD") && col("__rule_bucket_count") > lit(1) &&
      length(trim(col("__rule_target_index"))).eqNullSafe(0) &&
      length(trim(col("__rule_index_prefix"))).gt(0) &&
      col("__rule_index_prefix").rlike(ValidIndexName)
    val validRule = normalRule || bucketedRule
    val errorReason = when(docId.isNull || length(docId) === 0, lit("blank_doc_id"))
      .when(moduleId.isNull || length(moduleId) === 0, lit("blank_module_id"))
      .when(col("__rule_module_id").isNull, lit("missing_rule"))
      .when(!coalesce(col("__rule_enabled"), lit(false)), lit("disabled_rule"))
      .when(!validRule, lit("invalid_rule"))
    val target = when(
      bucketedRule,
      concat(
        col("__rule_index_prefix"),
        format_string("_%03d", pmod(xxhash64(col("doc_id")), col("__rule_bucket_count")))
      )
    )
      .otherwise(col("__rule_target_index"))
    val routed = joined
      .withColumn("__error_reason", errorReason)
      .withColumn("__es_target_index", target)
    val original = originalColumns.map(col)
    val business = routed.filter(col("__error_reason").isNull)
      .select((original :+ col("__es_target_index").as("es_target_index")): _*)
    val errors = routed.filter(col("__error_reason").isNotNull)
      .select((original ++ Seq(
        col("__error_reason").as("error_reason"),
        lit(batchLabel).as("job_batch_id"),
        current_timestamp().as("error_at")
      )): _*)
    RoutedData(business, errors)
  }

  private val RuleSchema = StructType(Seq(
    StructField("module_id", StringType, nullable = false),
    StructField("tier", StringType, nullable = false),
    StructField("target_index", StringType, nullable = false),
    StructField("index_prefix", StringType, nullable = false),
    StructField("bucket_count", IntegerType, nullable = false),
    StructField("doc_count", LongType, nullable = false),
    StructField("last_batch_id", StringType, nullable = true),
    StructField("enabled", BooleanType, nullable = false),
    StructField("created_at", TimestampType, nullable = false),
    StructField("updated_at", TimestampType, nullable = false)
  ))
}
