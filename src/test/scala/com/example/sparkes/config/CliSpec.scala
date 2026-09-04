package com.example.sparkes.config

import com.example.sparkes.model.PlannerSettings
import org.scalatest.funsuite.AnyFunSuite

class CliSpec extends AnyFunSuite {
  test("CLI overrides environment and default") {
    val args = Array("--source-table", "cli.source")
    assert(Cli.value("source-table", Cli.parse(args), Map("SOURCE_TABLE" -> "env.source"), "default.source") == "cli.source")
  }

  test("daily planner requires batch id") {
    val error = intercept[IllegalArgumentException] {
      PlannerConfig.from(Array("--mode", "daily"), Map.empty)
    }
    assert(error.getMessage.contains("batch-id"))
  }

  test("planner settings use CLI over environment over defaults") {
    assert(PlannerConfig.from(Array.empty, Map.empty).settings == PlannerSettings())
    val config = PlannerConfig.from(
      Array("--tail-upper-exclusive", "11", "--index-root", "cli_root"),
      Map(
        "TAIL_UPPER_EXCLUSIVE" -> "10",
        "MID_UPPER_INCLUSIVE" -> "20",
        "HUGE_HEAD_THRESHOLD_EXCLUSIVE" -> "30",
        "DOCS_PER_HEAD_BUCKET" -> "40",
        "MID_INDEX_COUNT" -> "2",
        "TAIL_INDEX_COUNT" -> "3",
        "INDEX_ROOT" -> "env_root"
      )
    )

    assert(config.settings == PlannerSettings(
      tailUpperExclusive = 11L,
      midUpperInclusive = 20L,
      hugeHeadThresholdExclusive = 30L,
      docsPerHeadBucket = 40L,
      midIndexCount = 2,
      tailIndexCount = 3,
      indexRoot = "cli_root"
    ))
  }

  test("planner settings reject non-positive thresholds and index counts") {
    intercept[IllegalArgumentException] {
      PlannerConfig.from(Array("--tail-upper-exclusive", "0"), Map.empty)
    }
    intercept[IllegalArgumentException] {
      PlannerConfig.from(Array("--mid-index-count", "0"), Map.empty)
    }
  }

  test("planner settings reject inverted threshold ordering") {
    intercept[IllegalArgumentException] {
      PlannerConfig.from(
        Array("--tail-upper-exclusive", "100", "--mid-upper-inclusive", "99"),
        Map.empty
      )
    }
    intercept[IllegalArgumentException] {
      PlannerConfig.from(
        Array("--mid-upper-inclusive", "100", "--huge-head-threshold-exclusive", "100"),
        Map.empty
      )
    }
  }

  test("planner settings reject an unsafe index root") {
    intercept[IllegalArgumentException] {
      PlannerConfig.from(Array("--index-root", "Unsafe.Root"), Map.empty)
    }
  }

  test("writer rejects backfill batch outside 0 to 127") {
    intercept[IllegalArgumentException] {
      WriterConfig.from(Array("--batch-id", "128"), Map.empty)
    }
  }

  test("writer rejects unknown Elasticsearch options") {
    intercept[IllegalArgumentException] {
      WriterConfig.from(Array("--es-noeds", "es.example.net"), Map.empty)
    }
  }

  test("writer rejects a blank explicitly supplied batch id") {
    intercept[IllegalArgumentException] {
      WriterConfig.from(Array("--batch-id", "  "), Map.empty)
    }
  }

  test("writer emits dotted Elasticsearch keys from CLI and environment") {
    val config = WriterConfig.from(
      Array("--es-net-ssl", "true"),
      Map("ES_NODES" -> "es.example.net")
    )
    assert(config.esOptions("es.net.ssl") == "true")
    assert(config.esOptions("es.nodes") == "es.example.net")
  }
}
