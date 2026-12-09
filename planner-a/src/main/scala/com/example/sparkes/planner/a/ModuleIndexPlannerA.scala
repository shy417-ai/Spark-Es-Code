package com.example.sparkes.planner.a

import java.sql.Timestamp
import java.time.Instant

import com.example.sparkes.config.Cli
import com.example.sparkes.model.{IndexRule, ModuleStat, PlannerSettings}
import com.example.sparkes.planner.{GreedyIndexAllocator, RuleValidator}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, count, length, lit, trim}

object ModuleIndexPlannerA {
  def main(args: Array[String]): Unit = {
    val options = Cli.parse(args)
    val unknown = options.keySet -- Set("action", "database", "version", "source-table", "where")
    require(unknown.isEmpty, s"Unsupported Plan A options: ${unknown.toSeq.sorted.mkString(", ")}")
    val action = options.getOrElse("action", "")
    require(Set("draft", "publish", "status")(action), "--action must be draft, publish, or status")
    val database = options.getOrElse("database", "default")
    require(database.matches("[A-Za-z_][A-Za-z0-9_]*"), "Invalid database name")
    val version = options.getOrElse("version", "")
    if (action != "status") validateVersion(version)
    val source = options.get("source-table").map(Cli.table("source-table", _))
    require(action != "draft" || source.nonEmpty, "--source-table is required for draft")

    val spark = SparkSession.builder().appName("ModuleIndexPlannerA").enableHiveSupport().getOrCreate()
    try {
      val versions = new RuleVersionManager(spark, database)
      action match {
        case "draft" =>
          val current = versions.latestPublication()
          val sourceFrame = spark.table(source.get)
          val stats = options.get("where").map(sourceFrame.filter).getOrElse(sourceFrame)
            .select(trim(col("module_id").cast("string")).as("module_id"))
            .filter(length(col("module_id")) > 0)
            .groupBy("module_id")
            .agg(count(lit(1)).as("doc_count"))
            .collect().map(row => ModuleStat(row.getString(0), row.getLong(1))).toSeq
          val existing = current.toSeq.flatMap(versions.publishedRules)
          val rules = planDraft(stats, existing, Timestamp.from(Instant.now()))
          versions.stage(version, current.map(_.version), rules)
          println(s"$version DRAFT rules=${rules.size}")
        case "publish" =>
          val publication = versions.publish(version)
          println(s"${publication.version} PUBLISHED release=${publication.number}")
        case "status" =>
          versions.showStatus()
      }
    } finally spark.stop()
  }

  private[a] def validateVersion(version: String): Unit =
    require(version.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,79}"), "--version must be a safe identifier")

  private[a] def planDraft(stats: Seq[ModuleStat], existing: Seq[IndexRule], now: Timestamp): Seq[IndexRule] = {
    require(stats.nonEmpty, "The source has no modules")
    require(stats.forall(stat => stat.moduleId.trim.nonEmpty && stat.docCount >= 0L), "Invalid module statistics")
    val byModule = stats.map(stat => stat.moduleId -> stat.docCount).toMap
    require(byModule.size == stats.size, "Duplicate module statistics")

    val retained = existing.map { rule =>
      byModule.get(rule.moduleId) match {
        case Some(count) if count != rule.docCount => rule.copy(docCount = count, updatedAt = now)
        case _ => rule
      }
    }
    val existingIds = retained.iterator.map(_.moduleId).toSet
    val added = GreedyIndexAllocator.allocate(
      stats.filterNot(stat => existingIds(stat.moduleId)),
      retained, PlannerSettings(), now, None, tailByModuleId = true
    )
    val rules = (retained ++ added).sortBy(_.moduleId)
    RuleValidator.validate(rules)
    rules
  }
}
