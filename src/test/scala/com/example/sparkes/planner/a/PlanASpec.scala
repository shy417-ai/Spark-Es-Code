package com.example.sparkes.planner.a

import java.sql.Timestamp

import com.example.sparkes.model.ModuleStat
import org.scalatest.funsuite.AnyFunSuite

class PlanASpec extends AnyFunSuite {
  private val now = Timestamp.valueOf("2026-09-04 00:00:00")

  test("draft keeps published routes and places new TAIL modules in stable id order") {
    val oldRule = ModuleIndexPlannerA.planDraft(Seq(ModuleStat("existing", 1L)), Seq.empty, now).head
      .copy(enabled = false)
    val stats = Seq(
      ModuleStat("existing", 100000001L),
      ModuleStat("z-tail", 10L),
      ModuleStat("a-tail", 5L),
      ModuleStat("large", 500000001L)
    )
    val rules = ModuleIndexPlannerA.planDraft(stats, Seq(oldRule), now).map(rule => rule.moduleId -> rule).toMap

    assert(rules("existing") == oldRule.copy(docCount = 100000001L))
    assert(rules("a-tail").targetIndex == "doc_meta_tail_001")
    assert(rules("z-tail").targetIndex == "doc_meta_tail_002")
    assert(rules("large").bucketCount == 2)
    assert(ModuleIndexPlannerA.planDraft(stats.reverse, Seq(oldRule), now).toSet == rules.values.toSet)
  }

  test("publication sequencing rejects a draft based on an older version") {
    val first = RuleVersionManager.nextPublication("first", "", None)
    val second = RuleVersionManager.nextPublication("second", "first", Some(first))
    assert(first == Publication("first", 1L))
    assert(second == Publication("second", 2L))
    intercept[IllegalArgumentException] {
      RuleVersionManager.nextPublication("third", "first", Some(second))
    }
  }
}
