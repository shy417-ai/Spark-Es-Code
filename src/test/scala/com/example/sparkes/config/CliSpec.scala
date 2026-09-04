package com.example.sparkes.config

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

  test("writer rejects backfill batch outside 0 to 127") {
    intercept[IllegalArgumentException] {
      WriterConfig.from(Array("--batch-id", "128"), Map.empty)
    }
  }
}
