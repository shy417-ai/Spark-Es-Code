package com.example.sparkes.planner

import java.sql.Timestamp

import com.example.sparkes.planner.b.GreedyPlanner

import com.example.sparkes.config.PlannerConfig
import com.example.sparkes.model.{IndexRule, ModuleStat, PlannerSettings, PlanningStatus}
import org.scalatest.funsuite.AnyFunSuite

class RuleStateServiceSpec extends AnyFunSuite {
  private val createdAt = Timestamp.valueOf("2026-09-01 00:00:00")
  private val now = Timestamp.valueOf("2026-09-04 00:00:00")
  private val settings = PlannerSettings(
    tailUpperExclusive = 100L,
    midUpperInclusive = 500L,
    hugeHeadThresholdExclusive = 1000L,
    docsPerHeadBucket = 500L,
    midIndexCount = 2,
    tailIndexCount = 2
  )

  private def config(mode: String, batchId: Option[String] = None, allowReinitialize: Boolean = false): PlannerConfig =
    PlannerConfig(mode, "greedy", "default.source_table", "default.module_index_rule", batchId, None, None, allowReinitialize)

  private def rule(
    moduleId: String = "existing",
    docCount: Long = 10L,
    lastBatchId: Option[String] = None,
    updatedAt: Timestamp = createdAt
  ): IndexRule = IndexRule(
    moduleId, "TAIL", "doc_meta_tail_000", "", 1, docCount, lastBatchId,
    enabled = true, createdAt, updatedAt
  )

  test("init rejects a non-empty rule table without allow-reinitialize") {
    val error = intercept[IllegalStateException] {
      RuleStateService.plan(config("init"), Seq(ModuleStat("new", 1L)), Seq(rule()), new GreedyPlanner(), settings, now)
    }

    assert(error.getMessage.contains("allow-reinitialize"))
  }

  test("daily rejects an empty rule table") {
    val error = intercept[IllegalStateException] {
      RuleStateService.plan(config("daily", Some("batch-1")), Seq(ModuleStat("new", 1L)), Seq.empty, new GreedyPlanner(), settings, now)
    }

    assert(error.getMessage.contains("empty"))
  }

  test("daily adds increments but preserves every routing field") {
    val existing = rule(lastBatchId = Some("previous"))

    val result = RuleStateService.plan(
      config("daily", Some("batch-2")), Seq(ModuleStat("existing", 5L)), Seq(existing), new GreedyPlanner(), settings, now
    )
    val updated = result.rules.head

    assert(result.status == PlanningStatus.Applied)
    assert(updated.tier == existing.tier)
    assert(updated.targetIndex == existing.targetIndex)
    assert(updated.indexPrefix == existing.indexPrefix)
    assert(updated.bucketCount == existing.bucketCount)
    assert(updated.enabled == existing.enabled)
    assert(updated.createdAt == existing.createdAt)
    assert(updated.docCount == 15L)
    assert(updated.lastBatchId.contains("batch-2"))
    assert(updated.updatedAt == now)
  }

  test("daily allocates only modules absent from existing rules") {
    val planner = new RecordingPlanner
    val existing = rule(moduleId = "present", docCount = 10L)

    val result = RuleStateService.plan(
      config("daily", Some("batch-3")), Seq(ModuleStat("present", 2L), ModuleStat("new", 7L)), Seq(existing), planner, settings, now
    )

    assert(planner.allocated.map(_.moduleId) == Seq("new"))
    assert(planner.batchId.contains("batch-3"))
    assert(result.rules.map(_.moduleId).toSet == Set("present", "new"))
    assert(result.rules.find(_.moduleId == "present").exists(_.docCount == 12L))
  }

  test("daily returns AlreadyApplied when every current module has the batch id") {
    val result = RuleStateService.plan(
      config("daily", Some("batch-4")),
      Seq(ModuleStat("one", 2L), ModuleStat("two", 3L)),
      Seq(rule(moduleId = "one", docCount = 12L, lastBatchId = Some("batch-4")), rule(moduleId = "two", docCount = 13L, lastBatchId = Some("batch-4"))),
      new GreedyPlanner(), settings, now
    )

    assert(result.status == PlanningStatus.AlreadyApplied)
    assert(result.rules.map(_.docCount) == Seq(12L, 13L))
  }

  test("daily validates existing rules before returning AlreadyApplied") {
    val error = intercept[IllegalArgumentException] {
      RuleStateService.plan(
        config("daily", Some("batch-4")),
        Seq(ModuleStat("one", 2L)),
        Seq(rule(moduleId = "one", lastBatchId = Some("batch-4")), rule(moduleId = "one", lastBatchId = Some("batch-4"))),
        new GreedyPlanner(), settings, now
      )
    }

    assert(error.getMessage.contains("duplicate moduleId: one"))
  }

  test("daily rejects partially applied current modules") {
    val error = intercept[IllegalStateException] {
      RuleStateService.plan(
        config("daily", Some("batch-5")),
        Seq(ModuleStat("marked", 2L), ModuleStat("unmarked", 3L)),
        Seq(rule(moduleId = "marked", lastBatchId = Some("batch-5")), rule(moduleId = "unmarked")),
        new GreedyPlanner(), settings, now
      )
    }

    assert(error.getMessage.contains("partially applied batch"))
  }

  private final class RecordingPlanner extends Planner {
    var allocated: Seq[ModuleStat] = Seq.empty
    var batchId: Option[String] = None

    override def allocate(
      newModules: Seq[ModuleStat],
      existingRules: Seq[IndexRule],
      plannerSettings: PlannerSettings,
      allocationTime: Timestamp,
      allocationBatchId: Option[String]
    ): Seq[IndexRule] = {
      allocated = newModules
      batchId = allocationBatchId
      newModules.map(stat => rule(moduleId = stat.moduleId, docCount = stat.docCount, lastBatchId = allocationBatchId, updatedAt = allocationTime))
    }
  }
}
