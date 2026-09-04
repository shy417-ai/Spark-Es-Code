package com.example.sparkes.writer

import java.sql.Timestamp

import com.example.sparkes.model.IndexRule
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{lit, pmod, xxhash64}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class RouteResolverSpec extends AnyFunSuite with BeforeAndAfterAll {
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

  test("routes normal rules directly and huge Head rules by stable hash bucket") {
    val activeSpark = spark
    import activeSpark.implicits._
    val source = Seq(
      ("mid", "doc-mid", "mid-value"),
      ("tail", "doc-tail", "tail-value"),
      ("head", "doc-head", "head-value"),
      ("huge", "doc-huge", "huge-value")
    ).toDF("module_id", "doc_id", "payload")
    val rules = Seq(
      rule("mid", "MID", "doc_meta_mid_000"),
      rule("tail", "TAIL", "doc_meta_tail_000"),
      rule("head", "HEAD", "doc_meta_head_head"),
      rule("huge", "HEAD", "", "doc_meta_head_huge", 7)
    )

    val routed = RouteResolver.resolve(source, rules, "daily-42")
    val actual = routed.businessRows.select("doc_id", "es_target_index", "payload").as[(String, String, String)].collect()
      .map { case (docId, index, payload) => docId -> (index, payload) }.toMap
    val hugeBucket = spark.range(1).select(pmod(xxhash64(lit("doc-huge")), lit(7)).as("bucket")).head().getLong(0)

    assert(actual("doc-mid") == ("doc_meta_mid_000", "mid-value"))
    assert(actual("doc-tail") == ("doc_meta_tail_000", "tail-value"))
    assert(actual("doc-head") == ("doc_meta_head_head", "head-value"))
    assert(actual("doc-huge") == (f"doc_meta_head_huge_$hugeBucket%03d", "huge-value"))
    assert(!routed.businessRows.columns.contains("error_reason"))
    assert(routed.errorRows.count() == 0L)
  }

  test("splits missing disabled malformed and blank-identifier records into error rows") {
    val activeSpark = spark
    import activeSpark.implicits._
    val source = Seq(
      ("enabled", ""),
      ("disabled", "doc-disabled"),
      ("malformed", "doc-malformed"),
      ("wrong-tier", "doc-wrong-tier"),
      ("missing", "doc-missing"),
      ("", "doc-no-module")
    ).toDF("module_id", "doc_id")
    val rules = Seq(
      rule("enabled", "MID", "doc_meta_mid_000"),
      rule("disabled", "MID", "doc_meta_mid_001", enabled = false),
      rule("malformed", "MID", "INVALID_INDEX"),
      rule("wrong-tier", "OTHER", "doc_meta_mid_002")
    )

    val routed = RouteResolver.resolve(source, rules, "backfill-9")
    val errors = routed.errorRows.select("doc_id", "error_reason", "job_batch_id", "error_at").collect().map { row =>
      row.getString(0) -> (row.getString(1), row.getString(2), row.getTimestamp(3))
    }.toMap

    assert(routed.businessRows.count() == 0L)
    assert(errors("")._1 == "blank_doc_id")
    assert(errors("doc-disabled")._1 == "disabled_rule")
    assert(errors("doc-malformed")._1 == "invalid_rule")
    assert(errors("doc-wrong-tier")._1 == "invalid_rule")
    assert(errors("doc-missing")._1 == "missing_rule")
    assert(errors("doc-no-module")._1 == "blank_module_id")
    assert(errors.values.forall(_._2 == "backfill-9"))
    assert(errors.values.forall(_._3 != null))
  }

  test("uses only enabled valid unique rules and errors every other rule state once") {
    val activeSpark = spark
    import activeSpark.implicits._
    val source = Seq(
      ("valid", "doc-valid"),
      ("disabled", "doc-disabled"),
      ("negative", "doc-negative"),
      ("too-many-buckets", "doc-too-many-buckets"),
      ("duplicate", "doc-duplicate")
    ).toDF("module_id", "doc_id")
    val rules = Seq(
      rule("valid", "MID", "doc_meta_mid_000"),
      rule("disabled", "MID", "doc_meta_mid_001", enabled = false),
      rule("negative", "MID", "doc_meta_mid_002", docCount = -1L),
      rule("too-many-buckets", "HEAD", "", "doc_meta_head_many", bucketCount = 1001),
      rule("duplicate", "MID", "doc_meta_mid_003"),
      rule("duplicate", "MID", "doc_meta_mid_004")
    )

    val routed = RouteResolver.resolve(source, rules, "daily-43")
    val business = routed.businessRows.select("doc_id", "es_target_index").as[(String, String)].collect().toSeq
    val errors = routed.errorRows.select("doc_id", "error_reason").as[(String, String)].collect().toMap

    assert(business == Seq("doc-valid" -> "doc_meta_mid_000"))
    assert(errors == Map(
      "doc-disabled" -> "disabled_rule",
      "doc-negative" -> "invalid_rule",
      "doc-too-many-buckets" -> "invalid_rule",
      "doc-duplicate" -> "duplicate_rule"
    ))
    assert(routed.errorRows.filter("doc_id = 'doc-duplicate'").count() == 1L)
  }

  private def rule(
      moduleId: String,
      tier: String,
      targetIndex: String,
      indexPrefix: String = "",
      bucketCount: Int = 1,
      enabled: Boolean = true,
      docCount: Long = 1L
  ): IndexRule = IndexRule(moduleId, tier, targetIndex, indexPrefix, bucketCount, docCount, None, enabled, now, now)
}
