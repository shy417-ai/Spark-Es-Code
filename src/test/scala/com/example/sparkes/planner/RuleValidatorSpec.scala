package com.example.sparkes.planner

import java.sql.Timestamp

import com.example.sparkes.model.IndexRule
import org.scalatest.funsuite.AnyFunSuite

class RuleValidatorSpec extends AnyFunSuite {
  private val instant = Timestamp.valueOf("2026-09-04 00:00:00")

  private def rule(
    moduleId: String = "module",
    tier: String = "TAIL",
    targetIndex: String = "doc_meta_tail_000",
    indexPrefix: String = "",
    bucketCount: Int = 1,
    docCount: Long = 1L
  ): IndexRule = IndexRule(
    moduleId, tier, targetIndex, indexPrefix, bucketCount, docCount,
    None, enabled = true, instant, instant
  )

  test("validator aggregates all invalid rule violations") {
    val error = intercept[IllegalArgumentException] {
      RuleValidator.validate(Seq(
        rule(moduleId = "duplicate"),
        rule(moduleId = "duplicate", tier = "UNKNOWN", docCount = -1L,
          targetIndex = "Doc_Meta_Tail_001"),
        rule(moduleId = "missing-target", targetIndex = ""),
        rule(moduleId = "missing-prefix", tier = "HEAD", targetIndex = "", bucketCount = 2)
      ))
    }

    assert(error.getMessage.contains("duplicate moduleId: duplicate"))
    assert(error.getMessage.contains("invalid tier for module duplicate: UNKNOWN"))
    assert(error.getMessage.contains("negative docCount for module duplicate"))
    assert(error.getMessage.contains("invalid targetIndex for module duplicate: Doc_Meta_Tail_001"))
    assert(error.getMessage.contains("targetIndex is required for module missing-target"))
    assert(error.getMessage.contains("indexPrefix is required for bucketed HEAD module missing-prefix"))
  }

  test("validator rejects blank and whitespace-only module IDs") {
    val error = intercept[IllegalArgumentException] {
      RuleValidator.validate(Seq(rule(moduleId = ""), rule(moduleId = "   ")))
    }

    assert(error.getMessage.contains("moduleId must not be blank"))
  }
}
