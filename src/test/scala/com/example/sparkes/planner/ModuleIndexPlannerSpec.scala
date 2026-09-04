package com.example.sparkes.planner

import java.sql.Timestamp
import java.util.UUID

import com.example.sparkes.config.PlannerConfig
import com.example.sparkes.model.{IndexRule, PlannerSettings, PlanningStatus}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class ModuleIndexPlannerSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private val suffix = UUID.randomUUID().toString.replace("-", "")
  private val sourceTable = s"default.module_source_$suffix"
  private val ruleTable = s"default.module_rules_$suffix"
  private val ruleColumns = Seq(
    "module_id", "tier", "target_index", "index_prefix", "bucket_count", "doc_count",
    "last_batch_id", "enabled", "created_at", "updated_at"
  )

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    spark = LocalHiveSession.create(getClass.getSimpleName)
    createRuleTable()
  }

  override protected def afterAll(): Unit = {
    if (spark != null) {
      spark.sql(s"DROP TABLE IF EXISTS $sourceTable")
      spark.sql(s"DROP TABLE IF EXISTS $ruleTable")
      spark.stop()
      spark = null
    }
    super.afterAll()
  }

  test("greedy init writes a complete rule table") {
    writeSource(Seq(Row("alpha", "keep"), Row("alpha", "keep"), Row("ignored", "drop"), Row(null, "keep")))
    val config = plannerConfig("init", "greedy", where = Some("kind = 'keep'"))

    val result = ModuleIndexPlanner.run(spark = spark, config = config, env = Map.empty)
    val stored = new RuleRepository(spark, ruleTable).load()

    assert(result.status == PlanningStatus.Applied)
    assert(stored.map(_.moduleId) == Seq("alpha"))
    assert(stored.head.docCount == 2L)
    assert(stored.head.tier == "TAIL")
    assert(stored.head.targetIndex == "doc_meta_tail_000")
    assert(stored.head.indexPrefix.isEmpty)
    assert(stored.head.bucketCount == 1)
    assert(stored.head.lastBatchId.isEmpty)
    assert(stored.head.enabled)
    assert(stored.head.createdAt != null && stored.head.updatedAt != null)
  }

  test("sql init writes the common rule schema") {
    dropTables()
    writeSource(Seq(Row("beta", "keep"), Row("gamma", "keep")))
    val config = plannerConfig("init", "sql")

    val result = ModuleIndexPlanner.run(spark, config, Map.empty)

    assert(result.status == PlanningStatus.Applied)
    assert(spark.table(ruleTable).columns.toSeq == ruleColumns)
    assert(new RuleRepository(spark, ruleTable).load().map(_.moduleId).toSet == Set("beta", "gamma"))
  }

  test("configured planner settings drive allocation") {
    dropTables()
    writeSource(Seq(Row("configured", "keep"), Row("configured", "keep")))
    val config = plannerConfig("init", "greedy").copy(settings = PlannerSettings(
      tailUpperExclusive = 2L,
      midUpperInclusive = 10L,
      hugeHeadThresholdExclusive = 20L,
      docsPerHeadBucket = 10L,
      midIndexCount = 1,
      tailIndexCount = 1,
      indexRoot = "custom_root"
    ))

    ModuleIndexPlanner.run(spark, config, Map.empty)
    val stored = new RuleRepository(spark, ruleTable).load().head

    assert(stored.tier == "MID")
    assert(stored.targetIndex == "custom_root_mid_000")
  }

  test("already-applied daily does not overwrite the table") {
    dropTables()
    writeSource(Seq(Row("stable", "keep")))
    val repository = new RuleRepository(spark, ruleTable)
    val timestamp = Timestamp.valueOf("2026-09-01 00:00:00")
    val existing = IndexRule(
      "stable", "TAIL", "doc_meta_tail_000", "", 1, 5L, Some("batch-1"),
      enabled = true, timestamp, timestamp
    )
    repository.overwrite(Seq(existing))
    val filesBefore = spark.table(ruleTable).inputFiles.toSeq.sorted

    val result = ModuleIndexPlanner.run(spark, plannerConfig("daily", "greedy", Some("batch-1")), Map.empty)
    spark.catalog.refreshTable(ruleTable)

    assert(result.status == PlanningStatus.AlreadyApplied)
    assert(spark.table(ruleTable).inputFiles.toSeq.sorted == filesBefore)
    assert(repository.load() == Seq(existing))
  }

  private def plannerConfig(
    mode: String,
    plannerType: String,
    batchId: Option[String] = None,
    where: Option[String] = None
  ): PlannerConfig = PlannerConfig(
    mode, plannerType, sourceTable, ruleTable, batchId, where, None, allowReinitialize = false
  )

  private def writeSource(rows: Seq[Row]): Unit = {
    val schema = StructType(Seq(
      StructField("module_id", StringType, nullable = true),
      StructField("kind", StringType, nullable = false)
    ))
    spark.sql(s"CREATE TABLE $sourceTable (module_id STRING, kind STRING) STORED AS PARQUET")
    val viewName = s"source_rows_$suffix"
    spark.createDataFrame(spark.sparkContext.parallelize(rows), schema).createOrReplaceTempView(viewName)
    spark.sql(s"INSERT OVERWRITE TABLE $sourceTable SELECT module_id, kind FROM $viewName")
    spark.catalog.dropTempView(viewName)
  }

  private def dropTables(): Unit = {
    spark.sql(s"DROP TABLE IF EXISTS $sourceTable")
    spark.sql(s"DROP TABLE IF EXISTS $ruleTable")
    createRuleTable()
  }

  private def createRuleTable(): Unit = {
    spark.sql(
      s"""
         |CREATE TABLE $ruleTable (
         |  module_id STRING,
         |  tier STRING,
         |  target_index STRING,
         |  index_prefix STRING,
         |  bucket_count INT,
         |  doc_count BIGINT,
         |  last_batch_id STRING,
         |  enabled BOOLEAN,
         |  created_at TIMESTAMP,
         |  updated_at TIMESTAMP
         |) STORED AS PARQUET
         |""".stripMargin
    )
  }
}
