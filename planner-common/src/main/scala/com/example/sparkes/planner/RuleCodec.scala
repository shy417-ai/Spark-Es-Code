package com.example.sparkes.planner

import com.example.sparkes.model.IndexRule
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StringType, StructField, StructType, TimestampType}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

private[planner] object RuleCodec {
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
