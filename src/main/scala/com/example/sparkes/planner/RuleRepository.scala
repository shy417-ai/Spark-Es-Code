package com.example.sparkes.planner

import com.example.sparkes.model.IndexRule
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StringType, StructField, StructType, TimestampType}
import org.apache.spark.sql.{Row, SaveMode, SparkSession}

final class RuleRepository(spark: SparkSession, tableName: String) {
  import RuleRepository._

  def existsAndNonEmpty: Boolean =
    spark.catalog.tableExists(tableName) && spark.table(tableName).take(1).nonEmpty

  def load(): Seq[IndexRule] = {
    if (!spark.catalog.tableExists(tableName)) Seq.empty
    else {
      spark.table(tableName).select(ColumnNames.head, ColumnNames.tail: _*).collect().toSeq.map { row =>
        IndexRule(
          moduleId = requiredString(row, 0),
          tier = requiredString(row, 1),
          targetIndex = requiredString(row, 2),
          indexPrefix = requiredString(row, 3),
          bucketCount = row.getInt(4),
          docCount = row.getLong(5),
          lastBatchId = Option(row.getString(6)),
          enabled = row.getBoolean(7),
          createdAt = row.getTimestamp(8),
          updatedAt = row.getTimestamp(9)
        )
      }
    }
  }

  def overwrite(rules: Seq[IndexRule]): Unit = {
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
      .write
      .mode(SaveMode.Overwrite)
      .insertInto(tableName)
  }

  private def requiredString(row: Row, index: Int): String = {
    if (row.isNullAt(index)) throw new IllegalArgumentException(s"Rule table contains null ${ColumnNames(index)}")
    row.getString(index)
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
}
