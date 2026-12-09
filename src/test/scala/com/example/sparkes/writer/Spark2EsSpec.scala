package com.example.sparkes.writer

import java.sql.Timestamp
import java.util.UUID

import com.example.sparkes.config.WriterConfig
import com.example.sparkes.model.IndexRule
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StringType, StructField, StructType, TimestampType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class Spark2EsSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  private val now = Timestamp.valueOf("2026-09-04 00:00:00")

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession.builder().master("local[1]").appName(getClass.getSimpleName)
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override protected def afterAll(): Unit = {
    if (spark != null) spark.stop()
    super.afterAll()
  }

  test("threshold breach fails before either sink is called") {
    val names = createViews(Seq(("missing", "doc-1")), Seq.empty)
    val sink = new RecordingSink

    val error = intercept[IllegalStateException] {
      Spark2Es.run(spark, config(names, errorCountThreshold = 0L, errorRatioThreshold = 1.0), sink)
    }

    assert(error.getMessage.contains("Error thresholds exceeded"))
    assert(sink.businessCalls == 0)
    assert(sink.errorCalls == 0)
  }

  test("dry run returns index and error aggregates without invoking a sink") {
    val names = createViews(
      Seq(("ok", "doc-1"), ("missing", "doc-2")),
      Seq(rule("ok", "MID", "doc_meta_mid_000"))
    )
    val sink = new RecordingSink

    val summary = Spark2Es.run(spark, config(names, dryRun = true, errorCountThreshold = 1L, errorRatioThreshold = 1.0), sink)

    assert(summary.totalCount == 2L)
    assert(summary.businessCount == 1L)
    assert(summary.errorCount == 1L)
    assert(summary.businessByIndex == Map("doc_meta_mid_000" -> 1L))
    assert(summary.errorsByReason == Map("missing_rule" -> 1L))
    assert(sink.businessCalls == 0)
    assert(sink.errorCalls == 0)
  }

  test("normal runs write business and errors through the sink using fixed writer settings") {
    val names = createViews(
      Seq(("ok", "doc-1"), ("missing", "doc-2")),
      Seq(rule("ok", "MID", "doc_meta_mid_000"))
    )
    val sink = new RecordingSink

    Spark2Es.run(spark, config(names, errorCountThreshold = 1L, errorRatioThreshold = 1.0), sink)

    assert(sink.businessCalls == 1)
    assert(sink.errorCalls == 1)
    assert(sink.businessRows == 1L)
    assert(sink.errorRows == 1L)
    assert(sink.errorIndex == "writer_error")
    assert(sink.businessOptions("es.mapping.id") == "doc_id")
    assert(sink.businessOptions("es.write.operation") == "index")
    assert(sink.businessOptions("es.mapping.exclude") == "es_target_index")
  }

  test("user options cannot override fixed dynamic-writer safety settings") {
    val names = createViews(Seq(("ok", "doc-1")), Seq(rule("ok", "MID", "doc_meta_mid_000")))
    val sink = new RecordingSink
    val unsafe = config(names).copy(esOptions = Map("es.mapping.id" -> "other_id"))

    intercept[IllegalArgumentException] {
      Spark2Es.run(spark, unsafe, sink)
    }
    assert(sink.businessCalls == 0)
    assert(sink.errorCalls == 0)
  }

  test("backfill routes empty ids once in batch zero and accepts a legacy index rule") {
    val names = createViews(Seq(("ok", null), ("ok", ""), ("ok", "  "), ("ok", "a")), Seq.empty)
    spark.sql(s"""
      SELECT 'ok' AS module_id, 'MID' AS tier, 'doc_meta_mid_00' AS target_index,
             'doc_meta_mid_00' AS index_prefix, 0 AS bucket_no, 1 AS bucket_count,
             1L AS doc_count, true AS enabled
    """).createOrReplaceTempView(names._2)
    val settings = config(names, dryRun = true, errorCountThreshold = 3L, errorRatioThreshold = 1.0)

    val batchZero = Spark2Es.run(spark, settings.copy(batchId = Some(0)), new RecordingSink)
    val batchSix = Spark2Es.run(spark, settings.copy(batchId = Some(6)), new RecordingSink)
    assert(batchZero.errorsByReason == Map("blank_doc_id" -> 3L))
    assert(batchZero.businessCount == 0L)
    assert(batchSix.businessByIndex == Map("doc_meta_mid_00" -> 1L))
    assert(batchSix.errorCount == 0L)
  }

  private def createViews(sourceRows: Seq[(String, String)], rules: Seq[IndexRule]): (String, String) = {
    val activeSpark = spark
    import activeSpark.implicits._
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val sourceName = s"writer_source_$suffix"
    val ruleName = s"writer_rule_$suffix"
    sourceRows.toDF("module_id", "doc_id").createOrReplaceTempView(sourceName)
    val ruleRows = rules.map { rule => Row(rule.moduleId, rule.tier, rule.targetIndex, rule.indexPrefix, rule.bucketCount, rule.docCount,
      rule.lastBatchId.orNull, rule.enabled, rule.createdAt, rule.updatedAt) }
    spark.createDataFrame(spark.sparkContext.parallelize(ruleRows), ruleSchema).createOrReplaceTempView(ruleName)
    sourceName -> ruleName
  }

  private def config(
      names: (String, String),
      dryRun: Boolean = false,
      errorCountThreshold: Long = 0L,
      errorRatioThreshold: Double = 0.0
  ): WriterConfig = WriterConfig(
    sourceTable = names._1,
    ruleTable = names._2,
    where = None,
    batchId = None,
    dryRun = dryRun,
    writePartitions = 1,
    errorIndex = "writer_error",
    errorCountThreshold = errorCountThreshold,
    errorRatioThreshold = errorRatioThreshold,
    esOptions = Map("es.nodes" -> "localhost")
  )

  private def rule(moduleId: String, tier: String, targetIndex: String): IndexRule =
    IndexRule(moduleId, tier, targetIndex, "", 1, 1L, None, enabled = true, now, now)

  private val ruleSchema = StructType(Seq(
    StructField("module_id", StringType, nullable = false), StructField("tier", StringType, nullable = false),
    StructField("target_index", StringType, nullable = false), StructField("index_prefix", StringType, nullable = false),
    StructField("bucket_count", IntegerType, nullable = false), StructField("doc_count", LongType, nullable = false),
    StructField("last_batch_id", StringType, nullable = true), StructField("enabled", BooleanType, nullable = false),
    StructField("created_at", TimestampType, nullable = false), StructField("updated_at", TimestampType, nullable = false)
  ))
}

private class RecordingSink extends EsSink {
  var businessCalls = 0
  var errorCalls = 0
  var businessRows = 0L
  var errorRows = 0L
  var errorIndex = ""
  var businessOptions = Map.empty[String, String]

  override def writeBusiness(rows: DataFrame, writePartitions: Int, options: Map[String, String]): Unit = {
    businessCalls += 1
    businessRows = rows.count()
    businessOptions = options
  }

  override def writeErrors(rows: DataFrame, index: String, options: Map[String, String]): Unit = {
    errorCalls += 1
    errorRows = rows.count()
    errorIndex = index
  }
}
