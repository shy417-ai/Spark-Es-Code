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
      trim(col("module_id").cast(StringType)).as("__rule_module_id"),
      upper(trim(col("tier").cast(StringType))).as("__rule_tier"),
      coalesce(col("target_index").cast(StringType), lit("")).as("__rule_target_index"),
      coalesce(col("index_prefix").cast(StringType), lit("")).as("__rule_index_prefix"),
      col("bucket_count").cast(IntegerType).as("__rule_bucket_count"),
      col("doc_count").cast(LongType).as("__rule_doc_count"),
      col("enabled").cast(BooleanType).as("__rule_enabled")
    )
    val normalRule = col("__rule_tier").isin("HEAD", "MID", "TAIL") && col("__rule_bucket_count") === lit(1) &&
      col("__rule_doc_count") >= lit(0L) &&
      length(trim(col("__rule_target_index"))).gt(0) &&
      (col("__rule_index_prefix") === lit("") || col("__rule_index_prefix") === col("__rule_target_index")) &&
      col("__rule_target_index").rlike(ValidIndexName)
    val bucketedRule = col("__rule_tier") === lit("HEAD") && col("__rule_bucket_count") > lit(1) &&
      col("__rule_bucket_count") <= lit(1000) && col("__rule_doc_count") >= lit(0L) &&
      length(trim(col("__rule_target_index"))).eqNullSafe(0) &&
      length(trim(col("__rule_index_prefix"))).gt(0) &&
      col("__rule_index_prefix").rlike(ValidIndexName)
    val classifiedRules = preparedRules.withColumn(
      "__rule_structurally_valid",
      coalesce(normalRule || bucketedRule, lit(false))
    )
    val ruleStatus = classifiedRules.groupBy(col("__rule_module_id")).agg(
      count(lit(1)).as("__rule_count"),
      max(when(!coalesce(col("__rule_enabled"), lit(false)), lit(1)).otherwise(lit(0))).as("__has_disabled_rule"),
      max(when(!col("__rule_structurally_valid"), lit(1)).otherwise(lit(0))).as("__has_invalid_rule"),
      first(col("__rule_target_index")).as("__route_target_index"),
      first(col("__rule_index_prefix")).as("__route_index_prefix"),
      first(col("__rule_bucket_count")).as("__route_bucket_count")
    ).withColumn(
      "__rule_status",
      when(col("__rule_count") > lit(1L), lit("duplicate_rule"))
        .when(col("__has_disabled_rule") > lit(0), lit("disabled_rule"))
        .when(col("__has_invalid_rule") > lit(0), lit("invalid_rule"))
        .otherwise(lit("valid_rule"))
    )
    val routingRules = ruleStatus.filter(col("__rule_status") === lit("valid_rule")).select(
      col("__rule_module_id").as("__routing_module_id"),
      col("__route_target_index").as("__rule_target_index"),
      col("__route_index_prefix").as("__rule_index_prefix"),
      col("__route_bucket_count").as("__rule_bucket_count")
    )
    val statusLookup = ruleStatus.select("__rule_module_id", "__rule_status")
    val sourceWithKey = source.withColumn("__source_module_id", trim(col("module_id").cast(StringType)))
    val withRuleStatus = sourceWithKey.join(
      broadcast(statusLookup),
      sourceWithKey("__source_module_id") === statusLookup("__rule_module_id"),
      "left"
    )
    val joined = withRuleStatus.join(
      broadcast(routingRules),
      withRuleStatus("__source_module_id") === routingRules("__routing_module_id"),
      "left"
    )
    val docId = trim(col("doc_id").cast(StringType))
    val bucketKey = if (rules.columns.contains("bucket_no")) col("doc_id").cast(StringType) else col("doc_id")
    val moduleId = col("__source_module_id")
    val errorReason = when(docId.isNull || length(docId) === 0, lit("blank_doc_id"))
      .when(moduleId.isNull || length(moduleId) === 0, lit("blank_module_id"))
      .when(col("__rule_status").isNull, lit("missing_rule"))
      .when(col("__rule_status") =!= lit("valid_rule"), col("__rule_status"))
    val target = when(
      col("__rule_bucket_count") > lit(1),
      concat(
        col("__rule_index_prefix"),
        format_string("_%03d", pmod(xxhash64(bucketKey), col("__rule_bucket_count")))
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
