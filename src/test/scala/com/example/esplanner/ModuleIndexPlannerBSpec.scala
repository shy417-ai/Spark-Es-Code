package com.example.esplanner

import com.example.esplanner.ModuleIndexPlannerB._
import org.scalatest.funsuite.AnyFunSuite

class ModuleIndexPlannerBSpec extends AnyFunSuite {
  test("init produces the saved Plan B boundaries and two-digit pool names") {
    val stats = Seq(
      ModuleStat("tail", 19999999L), ModuleStat("mid", 20000000L),
      ModuleStat("last_mid", 100000000L), ModuleStat("head", 100000001L),
      ModuleStat("next_head", 500000000L), ModuleStat("large", 500000001L)
    )
    val rules = plan(stats, Seq.empty, PlannerConfig(), Init, "init").map(rule => rule.moduleId -> rule).toMap

    assert(rules("tail").targetIndex.contains("doc_meta_tail_00"))
    assert(rules("last_mid").targetIndex.contains("doc_meta_mid_00"))
    assert(rules("mid").targetIndex.contains("doc_meta_mid_01"))
    assert(rules("head").targetIndex.contains("doc_meta_head_head"))
    assert(rules("next_head").bucketCount == 1)
    assert(rules("large").targetIndex.isEmpty)
    assert(rules("large").bucketCount == 2)
  }

  test("daily keeps existing routes and only accumulates modules without the current batch marker") {
    val config = PlannerConfig(tailBuckets = 2)
    val previous = plan(Seq(ModuleStat("older", 15L), ModuleStat("marked", 9L)), Seq.empty, config, Init, "init")
      .map(rule => if (rule.moduleId == "marked") rule.copy(lastBatchId = Some("daily")) else rule)
    val stats = Seq(ModuleStat("older", 20000000L), ModuleStat("marked", 7L), ModuleStat("new", 10L))
    val daily = plan(stats, previous, config, Daily, "daily")
    val byModule = daily.map(rule => rule.moduleId -> rule).toMap

    assert(byModule("older").tier == Tail)
    assert(byModule("older").targetIndex.contains("doc_meta_tail_00"))
    assert(byModule("older").docCount == 20000015L)
    assert(byModule("marked").docCount == 9L)
    assert(byModule("new").targetIndex.contains("doc_meta_tail_01"))
    assert(plan(stats, daily, config, Daily, "daily") == daily)
  }
}
