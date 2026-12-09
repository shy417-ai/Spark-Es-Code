package com.example.sparkes.planner

import java.sql.Timestamp

import com.example.sparkes.planner.b.GreedyPlanner

import com.example.sparkes.model.{ModuleStat, PlannerSettings}
import org.scalatest.funsuite.AnyFunSuite

class GreedyPlannerSpec extends AnyFunSuite {
  private val instant = Timestamp.valueOf("2026-09-04 00:00:00")
  // These small thresholds intentionally put the 60/40 fixture in TAIL.
  private val settings = PlannerSettings(
    tailUpperExclusive = 100L,
    midUpperInclusive = 500L,
    hugeHeadThresholdExclusive = 1000L,
    docsPerHeadBucket = 500L,
    midIndexCount = 2,
    tailIndexCount = 2
  )

  test("classification honors exact boundaries") {
    val productionSettings = PlannerSettings()
    assert(RuleFactory.classify(19999999L, productionSettings) == "TAIL")
    assert(RuleFactory.classify(20000000L, productionSettings) == "MID")
    assert(RuleFactory.classify(100000000L, productionSettings) == "MID")
    assert(RuleFactory.classify(100000001L, productionSettings) == "HEAD")
  }

  test("greedy planner places descending modules on least loaded indexes deterministically") {
    val stats = Seq(ModuleStat("b", 60L), ModuleStat("a", 60L), ModuleStat("c", 40L))
    val rules = new GreedyPlanner().allocate(stats, Seq.empty, settings, instant, Some("d1"))

    assert(rules.map(rule => rule.moduleId -> rule.targetIndex).toMap == Map(
      "a" -> "doc_meta_tail_000",
      "b" -> "doc_meta_tail_001",
      "c" -> "doc_meta_tail_000"
    ))
  }

  test("huge head module receives bucketed routing without a target index") {
    val rule = RuleFactory.headRule(ModuleStat("huge", 1001L), settings, instant, Some("d1"))

    assert(rule.tier == "HEAD")
    assert(rule.targetIndex.isEmpty)
    assert(rule.indexPrefix == "doc_meta_head_huge")
    assert(rule.bucketCount == 3)
  }
}
