package com.example.sparkes.planner

import com.example.sparkes.model.IndexRule
import org.apache.spark.sql.functions.{col, lit, regexp_extract, when}
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StringType, StructField, StructType, TimestampType}
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}

final class RuleRepository(spark: SparkSession, tableName: String) {
  import RuleRepository._

  def existsAndNonEmpty: Boolean =
    spark.catalog.tableExists(tableName) && spark.table(tableName).take(1).nonEmpty

  def usesLegacySchema: Boolean =
    spark.catalog.tableExists(tableName) && spark.table(tableName).columns.contains("bucket_no")

  def requireBatchMarker(): Unit = {
    if (spark.catalog.tableExists(tableName) && !spark.table(tableName).columns.contains("last_batch_id"))
      throw new IllegalStateException(s"Add a STRING last_batch_id column to $tableName before running daily mode")
  }

  def load(): Seq[IndexRule] =
    if (spark.catalog.tableExists(tableName)) readRules(spark.table(tableName)) else Seq.empty

  def overwrite(rules: Seq[IndexRule]): Unit = {
    val ruleFrame = toDataFrame(spark, rules)
    val table = spark.table(tableName)
    val legacy = table.columns.contains("bucket_no")
    val projected = table.columns.map {
      case "target_index" if legacy => when(col("bucket_count") === 1, col("target_index")).as("target_index")
      case "index_prefix" if legacy =>
        when(col("bucket_count") === 1, col("target_index")).otherwise(col("index_prefix")).as("index_prefix")
      case "bucket_no" =>
        when(col("tier").isin("MID", "TAIL"), regexp_extract(col("target_index"), "_([0-9]+)$", 1).cast(IntegerType))
          .as("bucket_no")
      case name => col(name)
    }
    ruleFrame.select(projected: _*)
      .write
      .mode(SaveMode.Overwrite)
      .insertInto(tableName)
  }
}

object RuleRepository {
  val ColumnNames: Seq[String] = Seq(
    "module_id",
    "tier",
    "target_index",
    "index_prefix",
    "bucket_count",
    "doc_count",
    "last_batch_id",
    "enabled",
    "created_at",
    "updated_at"
  )

  private val Schema = StructType(Seq(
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

  private[planner] def readRules(table: DataFrame): Seq[IndexRule] = {
    val columns = table.columns.toSet
    val selected = ColumnNames.map {
      case "created_at" if !columns("created_at") => col("updated_at").as("created_at")
      case "last_batch_id" if !columns("last_batch_id") => lit(null).cast(StringType).as("last_batch_id")
      case name => col(name)
    }
    table.select(selected: _*).collect().toSeq.map { row =>
      val targetIndex = Option(row.getString(2)).getOrElse("")
      val indexPrefix = Option(row.getString(3)).getOrElse("")
      val bucketCount = row.getInt(4)
      IndexRule(
        moduleId = requiredString(row, 0),
        tier = requiredString(row, 1),
        targetIndex = targetIndex,
        indexPrefix = if (bucketCount == 1 && indexPrefix == targetIndex) "" else indexPrefix,
        bucketCount = bucketCount,
        docCount = row.getLong(5),
        lastBatchId = Option(row.getString(6)),
        enabled = row.getBoolean(7),
        createdAt = row.getTimestamp(8),
        updatedAt = row.getTimestamp(9)
      )
    }
  }

  private[planner] def toDataFrame(spark: SparkSession, rules: Seq[IndexRule]): DataFrame = {
    val materialized = rules.toVector
    RuleValidator.validate(materialized)
    val rows = materialized.map { rule =>
      Row(
        rule.moduleId,
        rule.tier,
        rule.targetIndex,
        rule.indexPrefix,
        rule.bucketCount,
        rule.docCount,
        rule.lastBatchId.orNull,
        rule.enabled,
        rule.createdAt,
        rule.updatedAt
      )
    }
    spark.createDataFrame(spark.sparkContext.parallelize(rows), Schema)
  }

  private def requiredString(row: Row, index: Int): String = {
    if (row.isNullAt(index)) throw new IllegalArgumentException(s"Rule table contains null ${ColumnNames(index)}")
    row.getString(index)
  }
}
