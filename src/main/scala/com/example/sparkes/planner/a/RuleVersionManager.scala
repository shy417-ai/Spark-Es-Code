package com.example.sparkes.planner.a

import java.util.UUID

import com.example.sparkes.model.IndexRule
import com.example.sparkes.planner.{RuleRepository, RuleValidator}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, lit, max, trim, when}

private[a] final case class Publication(version: String, number: Long)

private[a] final class RuleVersionManager(spark: SparkSession, database: String) {
  private val snapshots = s"`$database`.`module_index_rule_a_snapshot`"
  private val releases = s"`$database`.`module_index_rule_a_publication`"

  def latestPublication(): Option[Publication] = {
    spark.catalog.refreshTable(releases)
    spark.table(releases).select("version_id", "release_no").distinct()
      .orderBy(col("release_no").desc).take(1).headOption.map(row => Publication(row.getString(0), row.getLong(1)))
  }

  def publishedRules(publication: Publication): Seq[IndexRule] =
    RuleRepository.readRules(spark.table(releases).filter(col("release_no") === publication.number))

  def stage(version: String, baseVersion: Option[String], rules: Seq[IndexRule]): Unit = {
    ModuleIndexPlannerA.validateVersion(version)
    require(rules.nonEmpty, "Rule snapshot must not be empty")
    spark.catalog.refreshTable(snapshots)
    require(spark.table(snapshots).filter(col("snapshot_id") === version).take(1).isEmpty,
      s"Version $version already has a snapshot")
    val tablePath = new Path(location(s"DESCRIBE TABLE EXTENDED $snapshots"))
    val dataPath = new Path(tablePath, s"data/$version-${UUID.randomUUID()}")
    RuleRepository.toDataFrame(spark, rules)
      .withColumn("version_id", lit(version))
      .withColumn("base_version", lit(baseVersion.getOrElse("")))
      .write.parquet(dataPath.toString)
    spark.sql(s"ALTER TABLE $snapshots ADD PARTITION (snapshot_id='$version') LOCATION '${escape(dataPath.toString)}'")
  }

  def publish(version: String): Publication = {
    ModuleIndexPlannerA.validateVersion(version)
    val current = latestPublication()
    current.filter(_.version == version).getOrElse {
      spark.catalog.refreshTable(snapshots)
      val draft = spark.table(snapshots).filter(col("snapshot_id") === version)
      val metadata = draft.select("version_id", "base_version").distinct().take(2)
      require(metadata.length == 1 && metadata.head.getString(0) == version, s"Invalid or missing draft $version")
      val publication = RuleVersionManager.nextPublication(version, metadata.head.getString(1), current)
      RuleValidator.validate(RuleRepository.readRules(draft))

      val dataPath = location(s"DESCRIBE TABLE EXTENDED $snapshots PARTITION (snapshot_id='$version')")
      // One metastore partition per release number. Concurrent publishers for that
      // number cannot both register a partition, and no rule files are rewritten.
      spark.sql(s"ALTER TABLE $releases ADD PARTITION (release_no=${publication.number}) LOCATION '${escape(dataPath)}'")
      publication
    }
  }

  def showStatus(): Unit = {
    val active = latestPublication().map(_.version).getOrElse("")
    val published = spark.table(releases).groupBy("version_id").agg(max("release_no").as("release_no"))
    spark.table(snapshots).select("version_id", "base_version").distinct()
      .join(published, Seq("version_id"), "left")
      .withColumn("status",
        when(col("version_id") === active, lit("PUBLISHED"))
          .when(col("release_no").isNotNull, lit("RETIRED"))
          .otherwise(lit("DRAFT")))
      .orderBy("version_id").show(100, truncate = false)
  }

  private def location(description: String): String = {
    val row = spark.sql(description).filter(trim(col("col_name")) === "Location")
      .select("data_type").take(1).headOption
    row.map(_.getString(0)).getOrElse(throw new IllegalStateException(s"Missing storage location for $description"))
  }

  private def escape(value: String): String = value.replace("\\", "\\\\").replace("'", "\\'")
}

private[a] object RuleVersionManager {
  def nextPublication(version: String, baseVersion: String, latest: Option[Publication]): Publication = {
    val currentVersion = latest.map(_.version).getOrElse("")
    require(baseVersion == currentVersion, s"Draft $version is stale. Create a new draft from the active publication.")
    Publication(version, Math.addExact(latest.map(_.number).getOrElse(0L), 1L))
  }
}
