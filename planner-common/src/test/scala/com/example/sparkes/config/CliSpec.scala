package com.example.sparkes.config

import org.scalatest.funsuite.AnyFunSuite

class CliSpec extends AnyFunSuite {
  test("CLI overrides environment and default") {
    val args = Array("--source-table", "cli.source")
    assert(Cli.value("source-table", Cli.parse(args), Map("SOURCE_TABLE" -> "env.source"), "default.source") == "cli.source")
  }
}
