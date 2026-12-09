package com.example.es

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class Spark2EsSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override protected def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("Spark2EsSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
  }

  override protected def afterAll(): Unit = {
    if (spark != null) spark.stop()
  }

  test("Mid and Tail rows use target_index directly") {
    val session = spark
    import session.implicits._
    val source = Seq(("d1", "mid-1"), ("d2", "tail-1")).toDF("doc_id", "module_id")
    val rules = Seq(
      ("mid-1", "MID", "doc_meta_mid_03", "doc_meta_mid_03", 1, true),
      ("tail-1", "TAIL", "doc_meta_tail_01", "doc_meta_tail_01", 1, true)
    ).toDF("module_id", "tier", "target_index", "index_prefix", "bucket_count", "enabled")

    val routed = Spark2Es.route(source, rules)
      .select("doc_id", "es_target_index", "error_reason")
      .as[(String, String, String)]
      .collect()
      .map { case (docId, target, reason) => docId -> (target, reason) }
      .toMap

    assert(routed("d1")._1 == "doc_meta_mid_03")
    assert(routed("d2")._1 == "doc_meta_tail_01")
  }

  test("oversized Head rows use a deterministic hash bucket") {
    val session = spark
    import session.implicits._
    val source = Seq(("same-doc", "head-1"), ("same-doc", "head-1")).toDF("doc_id", "module_id")
    val rules = Seq(
      ("head-1", "HEAD", null.asInstanceOf[String], "doc_meta_head_head-1", 4, true)
    ).toDF("module_id", "tier", "target_index", "index_prefix", "bucket_count", "enabled")

    val targets = Spark2Es.route(source, rules)
      .select("es_target_index")
      .as[String]
      .collect()

    assert(targets.distinct.length == 1)
    assert(targets.head.matches("doc_meta_head_head-1_00[0-3]"))
  }

  test("a missing module rule is routed to the error path") {
    val session = spark
    import session.implicits._
    val source = Seq(("d1", "unknown")).toDF("doc_id", "module_id")
    val rules = Seq.empty[(String, String, String, String, Int, Boolean)]
      .toDF("module_id", "tier", "target_index", "index_prefix", "bucket_count", "enabled")

    val result = Spark2Es.route(source, rules).select("error_reason").as[String].head()

    assert(result == "RULE_NOT_FOUND")
  }

  test("an invalid bucket count is routed to the error path") {
    val session = spark
    import session.implicits._
    val source = Seq(("d1", "head-1")).toDF("doc_id", "module_id")
    val rules = Seq(
      ("head-1", "HEAD", null.asInstanceOf[String], "doc_meta_head_head-1", 0, true)
    ).toDF("module_id", "tier", "target_index", "index_prefix", "bucket_count", "enabled")

    val result = Spark2Es.route(source, rules).select("error_reason").as[String].head()

    assert(result == "INVALID_RULE")
  }

  test("an empty direct target is routed to the error path") {
    val session = spark
    import session.implicits._
    val source = Seq(("d1", "mid-1")).toDF("doc_id", "module_id")
    val rules = Seq(
      ("mid-1", "MID", null.asInstanceOf[String], "doc_meta_mid_00", 1, true)
    ).toDF("module_id", "tier", "target_index", "index_prefix", "bucket_count", "enabled")

    val result = Spark2Es.route(source, rules).select("error_reason").as[String].head()

    assert(result == "TARGET_INDEX_EMPTY")
  }

  test("error threshold uses count or rate") {
    assert(!Spark2Es.exceedsErrorThreshold(100000L, 100L, 10000L, 0.001))
    assert(Spark2Es.exceedsErrorThreshold(100000L, 101L, 10000L, 0.001))
    assert(Spark2Es.exceedsErrorThreshold(20000000L, 10001L, 10000L, 0.001))
    assert(!Spark2Es.exceedsErrorThreshold(0L, 0L, 10000L, 0.001))
  }

  test("128 batch ids map to continuous four-character md5 ranges") {
    assert(Spark2Es.hashRange(0) == Spark2Es.HashRange("0000", "01ff"))
    assert(Spark2Es.hashRange(1) == Spark2Es.HashRange("0200", "03ff"))
    assert(Spark2Es.hashRange(127) == Spark2Es.HashRange("fe00", "ffff"))

    val ranges = (0 until Spark2Es.HashBatchCount).map(Spark2Es.hashRange)
    val numericRanges = ranges.map(range =>
      Integer.parseInt(range.start, 16) -> Integer.parseInt(range.end, 16)
    )

    assert(numericRanges.head._1 == 0)
    assert(numericRanges.last._2 == 0xffff)
    assert(numericRanges.sliding(2).forall {
      case Seq(current, next) => current._2 + 1 == next._1
      case _ => true
    })
  }

  test("hash batch filter keeps only rows in the selected md5 range") {
    val session = spark
    import session.implicits._
    val source = (1 to 5000)
      .map(value => (s"doc-$value", s"module-${value % 3}"))
      .toDF("doc_id", "module_id")

    val batch0Ids = Spark2Es.filterByHashBatch(source, 0)
      .select("doc_id")
      .as[String]
      .collect()
      .toSet

    val expected = source
      .selectExpr("doc_id", "substring(md5(cast(doc_id as string)), 1, 4) AS hash_prefix")
      .filter("hash_prefix BETWEEN '0000' AND '01ff'")
      .select("doc_id")
      .as[String]
      .collect()
      .toSet

    assert(batch0Ids == expected)
    assert(batch0Ids.nonEmpty)
  }

  test("invalid hash batch id is rejected") {
    assertThrows[IllegalArgumentException](Spark2Es.hashRange(-1))
    assertThrows[IllegalArgumentException](Spark2Es.hashRange(128))
  }
}
