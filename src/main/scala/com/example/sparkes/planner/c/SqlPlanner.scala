package com.example.sparkes.planner.c

import java.sql.Timestamp
import java.util.Locale

import com.example.sparkes.planner.{Planner, RuleFactory}
import com.example.sparkes.model.{IndexRule, ModuleStat, PlannerSettings}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}

final class SqlPlanner(spark: SparkSession, sqlUri: Option[String] = None) extends Planner {
  private val temporaryView = "planner_new_modules"
  private val requiredFields = Seq(
    "module_id" -> StringType,
    "doc_count" -> LongType,
    "tier" -> StringType,
    "target_index" -> StringType
  )

  override def allocate(
    newModules: Seq[ModuleStat],
    existingRules: Seq[IndexRule],
    settings: PlannerSettings,
    now: Timestamp,
    batchId: Option[String]
  ): Seq[IndexRule] = {
    val (headStats, sharedStats) = newModules.partition(stat => RuleFactory.classify(stat.docCount, settings) == "HEAD")
    val headRules = headStats.sortBy(stat => (-stat.docCount, stat.moduleId)).map { stat =>
      val indexModuleId = stat.moduleId.replaceAll("[^a-zA-Z0-9_-]", "_").toLowerCase(Locale.ROOT)
      RuleFactory.headRule(stat.copy(moduleId = indexModuleId), settings, now, batchId).copy(moduleId = stat.moduleId)
    }

    if (sharedStats.isEmpty) headRules
    else {
      validateIndexCounts(sharedStats, settings)
      validateIndexRoot(settings.indexRoot)
      val input = newModuleDataFrame(sharedStats, settings)
      input.createOrReplaceTempView(temporaryView)
      val output = spark.sql(renderSql(SqlResourceLoader.load(spark, sqlUri), settings))
      validateOutputSchema(output.schema)
      val sharedRules = output.collect().toSeq.map(row => sharedRule(row, now, batchId))
      headRules ++ sharedRules
    }
  }

  private def newModuleDataFrame(stats: Seq[ModuleStat], settings: PlannerSettings): DataFrame = {
    val rows = stats.map { stat =>
      Row(stat.moduleId, stat.docCount, RuleFactory.classify(stat.docCount, settings))
    }
    val schema = StructType(Seq(
      StructField("module_id", StringType, nullable = false),
      StructField("doc_count", LongType, nullable = false),
      StructField("tier", StringType, nullable = false)
    ))
    spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
  }

  private def renderSql(script: String, settings: PlannerSettings): String = {
    script
      .replace("${index_root}", settings.indexRoot)
      .replace("${mid_index_count}", settings.midIndexCount.toString)
      .replace("${tail_index_count}", settings.tailIndexCount.toString)
      .replace("${shared_index_digits}", settings.sharedIndexDigits.toString)
  }

  private def validateIndexCounts(stats: Seq[ModuleStat], settings: PlannerSettings): Unit = {
    if (stats.exists(stat => RuleFactory.classify(stat.docCount, settings) == "MID"))
      require(settings.midIndexCount > 0, "MID index count must be positive")
    if (stats.exists(stat => RuleFactory.classify(stat.docCount, settings) == "TAIL"))
      require(settings.tailIndexCount > 0, "TAIL index count must be positive")
  }

  private def validateIndexRoot(indexRoot: String): Unit = {
    if (!indexRoot.matches("[a-z0-9][a-z0-9_-]*"))
      throw new IllegalArgumentException(s"Invalid index root for SQL planner: $indexRoot")
  }

  private def validateOutputSchema(schema: StructType): Unit = {
    val actualNames = schema.fields.map(_.name).toSeq
    val requiredNames = requiredFields.map(_._1)
    if (actualNames != requiredNames)
      throw new IllegalArgumentException(
        s"SQL planner output must have columns ${requiredNames.mkString(", ")}; found ${actualNames.mkString(", ")}"
      )

    requiredFields.zip(schema.fields).foreach {
      case ((name, expectedType), actual) if actual.dataType != expectedType =>
        throw new IllegalArgumentException(
          s"SQL planner output column $name must be $expectedType; found ${actual.dataType}"
        )
      case _ =>
    }
  }

  private def sharedRule(row: Row, now: Timestamp, batchId: Option[String]): IndexRule = {
    val values = requiredFields.indices.map { index =>
      if (row.isNullAt(index)) throw new IllegalArgumentException(s"SQL planner output contains null ${requiredFields(index)._1}")
      row.get(index)
    }
    IndexRule(
      values(0).asInstanceOf[String],
      values(2).asInstanceOf[String],
      values(3).asInstanceOf[String],
      "",
      1,
      values(1).asInstanceOf[Long],
      batchId,
      enabled = true,
      now,
      now
    )
  }
}
