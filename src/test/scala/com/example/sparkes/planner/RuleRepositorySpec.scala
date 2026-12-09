package com.example.sparkes.planner

import java.nio.file.Files
import java.sql.Timestamp
import java.util.UUID

import com.example.sparkes.model.IndexRule
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class RuleRepositorySpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private val tableName = s"default.rule_repository_${UUID.randomUUID().toString.replace("-", "")}"
  private val createdAt = Timestamp.valueOf("2026-09-01 01:02:03")
  private val updatedAt = Timestamp.valueOf("2026-09-04 04:05:06")

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    spark = LocalHiveSession.create(getClass.getSimpleName)
    createRuleTable()
  }

  private def createRuleTable(): Unit = {
    spark.sql(
      s"""
         |CREATE TABLE $tableName (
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

  override protected def afterAll(): Unit = {
    if (spark != null) {
      spark.sql(s"DROP TABLE IF EXISTS $tableName")
      spark.stop()
      spark = null
    }
    super.afterAll()
  }

  test("repository round-trips every module_index_rule field") {
    val repository = new RuleRepository(spark, tableName)
    val rules = Seq(
      IndexRule("ordinary", "MID", "doc_meta_mid_003", "", 1, 42L, Some("batch-7"), enabled = true, createdAt, updatedAt),
      IndexRule("bucketed", "HEAD", "", "doc_meta_head_bucketed", 3, 900L, None, enabled = false, createdAt, updatedAt)
    )

    assert(!repository.existsAndNonEmpty)
    repository.overwrite(rules)

    assert(repository.existsAndNonEmpty)
    assert(spark.table(tableName).columns.toSeq == Seq(
      "module_id", "tier", "target_index", "index_prefix", "bucket_count", "doc_count",
      "last_batch_id", "enabled", "created_at", "updated_at"
    ))
    assert(repository.load().sortBy(_.moduleId) == rules.sortBy(_.moduleId))
  }

  test("failed validation leaves the previous table readable without scheduling a write") {
    val repository = new RuleRepository(spark, tableName)
    val previous = IndexRule(
      "stable", "TAIL", "doc_meta_tail_000", "", 1, 10L, Some("previous"),
      enabled = true, createdAt, updatedAt
    )
    repository.overwrite(Seq(previous))
    val invalid = previous.copy(moduleId = "", docCount = 99L)
    val jobGroup = s"invalid-overwrite-${UUID.randomUUID()}"

    spark.sparkContext.setJobGroup(jobGroup, "invalid overwrite must not reach Spark")
    try {
      val error = intercept[IllegalArgumentException] {
        repository.overwrite(Seq(invalid))
      }

      assert(error.getMessage.contains("moduleId must not be blank"))
      assert(spark.sparkContext.statusTracker.getJobIdsForGroup(jobGroup).isEmpty)
    } finally {
      spark.sparkContext.clearJobGroup()
    }
    assert(repository.load() == Seq(previous))
  }

  test("repository updates the original legacy schema and preserves physical routes") {
    val legacyTable = s"${tableName}_legacy"
    spark.sql(s"""
      CREATE TABLE $legacyTable (
        module_id STRING, tier STRING, target_index STRING, index_prefix STRING, bucket_no INT,
        bucket_count INT, doc_count BIGINT, enabled BOOLEAN, updated_at TIMESTAMP, last_batch_id STRING
      ) STORED AS PARQUET
    """)
    try {
      spark.sql(s"""
        INSERT INTO $legacyTable VALUES
        ('ordinary','MID','doc_meta_mid_03','doc_meta_mid_03',3,1,42,true,TIMESTAMP '2026-09-01 01:02:03','prior'),
        ('bucketed','HEAD',NULL,'doc_meta_head_bucketed',NULL,3,900,false,TIMESTAMP '2026-09-01 01:02:03',NULL)
      """)
      val repository = new RuleRepository(spark, legacyTable)
      assert(repository.usesLegacySchema)
      repository.requireBatchMarker()
      val rules = repository.load().map(rule => rule.copy(docCount = rule.docCount + 1))
      repository.overwrite(rules)

      assert(repository.load().sortBy(_.moduleId) == rules.sortBy(_.moduleId))
      val stored = spark.table(legacyTable).select("module_id", "target_index", "index_prefix", "bucket_no")
        .collect().map(row => row.getString(0) -> row).toMap
      assert(stored("ordinary").getString(2) == "doc_meta_mid_03")
      assert(stored("ordinary").getInt(3) == 3)
      assert(stored("bucketed").isNullAt(1))
    } finally spark.sql(s"DROP TABLE IF EXISTS $legacyTable")
  }
}

private[planner] object LocalHiveSession {
  private val root = Files.createTempDirectory("spark-es-planner-specs")
  System.setProperty("derby.system.home", root.resolve("derby").toString)

  def create(appName: String): SparkSession = {
    val session = SparkSession.builder()
      .master("local[1]")
      .appName(appName)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toUri.toString)
      .enableHiveSupport()
      .getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    session
  }
}
