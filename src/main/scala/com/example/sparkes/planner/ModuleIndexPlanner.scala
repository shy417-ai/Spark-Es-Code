package com.example.sparkes.planner

import java.sql.Timestamp

import com.example.sparkes.config.PlannerConfig
import com.example.sparkes.model.{ModuleStat, PlanningResult, PlanningStatus}
import com.example.sparkes.planner.b.GreedyPlanner
import com.example.sparkes.planner.c.SqlPlanner
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, count, lit, trim}
import org.slf4j.LoggerFactory

object ModuleIndexPlanner {
  private val logger = LoggerFactory.getLogger(getClass)

  def run(
    spark: SparkSession,
    config: PlannerConfig,
    env: Map[String, String]
  ): PlanningResult = {
    val repository = new RuleRepository(spark, config.ruleTable)
    if (config.mode == "daily") repository.requireBatchMarker()
    val source = config.where match {
      case Some(condition) => spark.table(config.sourceTable).filter(condition)
      case None => spark.table(config.sourceTable)
    }
    val stats = source
      .filter(col("module_id").isNotNull)
      .groupBy(trim(col("module_id").cast("string")).as("module_id"))
      .agg(count(lit(1)).as("doc_count"))
      .collect()
      .toSeq
      .map(row => ModuleStat(row.getString(0), row.getLong(1)))
    val existing = if (repository.existsAndNonEmpty) repository.load() else Seq.empty
    val planner: Planner = config.plannerType match {
      case "greedy" => new GreedyPlanner
      case "sql" => new SqlPlanner(spark, config.plannerSql)
      case other => throw new IllegalArgumentException(s"Unsupported planner type: $other")
    }
    val result = RuleStateService.plan(
      config,
      stats,
      existing,
      planner,
      if (repository.usesLegacySchema) config.settings.copy(sharedIndexDigits = 2) else config.settings,
      new Timestamp(System.currentTimeMillis())
    )

    result.status match {
      case PlanningStatus.Applied => repository.overwrite(result.rules)
      case PlanningStatus.AlreadyApplied =>
    }
    logCounts(result)
    result
  }

  def main(args: Array[String]): Unit = {
    val env = sys.env
    val config = PlannerConfig.from(args, env)
    val spark = SparkSession.builder()
      .appName("ModuleIndexPlanner")
      .enableHiveSupport()
      .getOrCreate()

    try run(spark, config, env)
    finally spark.stop()
  }

  private def logCounts(result: PlanningResult): Unit = {
    result.rules.groupBy(_.tier).toSeq.sortBy(_._1).foreach { case (tier, rules) =>
      logger.info(s"planned rule count: tier=$tier count=${rules.size}")
    }
    result.rules.groupBy(_.targetIndex).toSeq.sortBy(_._1).foreach { case (targetIndex, rules) =>
      val displayedTarget = if (targetIndex.isEmpty) "<bucketed>" else targetIndex
      logger.info(s"planned rule count: target_index=$displayedTarget count=${rules.size}")
    }
  }
}
