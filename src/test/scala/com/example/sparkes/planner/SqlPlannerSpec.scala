package com.example.sparkes.planner

import java.sql.Timestamp

import com.example.sparkes.planner.c.{SqlPlanner, SqlResourceLoader}

import com.example.sparkes.model.{ModuleStat, PlannerSettings}
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class SqlPlannerSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _

  private val instant = Timestamp.valueOf("2026-09-04 00:00:00")
  private val settings = PlannerSettings(
    tailUpperExclusive = 100L,
    midUpperInclusive = 500L,
    hugeHeadThresholdExclusive = 1000L,
    docsPerHeadBucket = 500L,
    midIndexCount = 2,
    tailIndexCount = 2
  )

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession.builder()
      .master("local[1]")
      .appName(getClass.getSimpleName)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .getOrCreate()
  }

  override protected def afterAll(): Unit = {
    if (spark != null) {
      spark.stop()
      spark = null
    }
    super.afterAll()
  }

  test("loads bundled SQL when URI is absent") {
    val sql = SqlResourceLoader.load(spark, None)

    assert(sql.contains("planner_new_modules"))
  }

  test("loads an external local SQL file") {
    val uri = getClass.getResource("/sql/custom-planner.sql").toURI.toString
    val sql = SqlResourceLoader.load(spark, Some(uri))

    assert(sql.contains("SELECT module_id, doc_count, tier"))
  }

  test("Plan C chooses the least-loaded bucket and breaks load ties by bucket number") {
    val stats = Seq(ModuleStat("b", 60L), ModuleStat("a", 60L), ModuleStat("c", 40L))
    val rules = new SqlPlanner(spark).allocate(stats, Seq.empty, settings, instant, Some("d1"))

    assert(rules.map(rule => rule.moduleId -> rule.targetIndex).toMap == Map(
      "a" -> "doc_meta_tail_000",
      "b" -> "doc_meta_tail_001",
      "c" -> "doc_meta_tail_000"
    ))
    assert(rules.forall(rule => rule.lastBatchId.contains("d1") && rule.enabled))

    val uneven = Seq(ModuleStat("a", 90L), ModuleStat("b", 80L), ModuleStat("c", 70L))
    val allocated = new SqlPlanner(spark).allocate(uneven, Seq.empty, settings, instant, None)
    assert(allocated.find(_.moduleId == "c").exists(_.targetIndex == "doc_meta_tail_001"))
  }

  test("rejects SQL output with a missing required column") {
    val uri = getClass.getResource("/sql/custom-planner.sql").toURI.toString

    val error = intercept[IllegalArgumentException] {
      new SqlPlanner(spark, Some(uri)).allocate(Seq(ModuleStat("a", 60L)), Seq.empty, settings, instant, None)
    }

    assert(error.getMessage.contains("target_index"))
  }
}
