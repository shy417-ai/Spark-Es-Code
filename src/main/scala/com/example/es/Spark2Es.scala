package com.example.es

import com.example.sparkes.config.Cli

object Spark2Es {
  private val aliases = Map(
    "partitions" -> "write-partitions",
    "batch-entries" -> "es-batch-size-entries",
    "max-error-count" -> "error-count-threshold",
    "max-error-rate" -> "error-ratio-threshold"
  )

  def main(args: Array[String]): Unit = {
    val provided = Cli.parse(args)
    val renamed = provided.toSeq.map { case (name, value) =>
      aliases.getOrElse(name, name) -> value
    }
    val defaults = Seq(
      "rule-table" -> "module_index_rule",
      "write-partitions" -> "12",
      "es-batch-size-entries" -> "1000",
      "es-nodes-wan-only" -> "true",
      "error-index" -> "doc_meta_write_error",
      "error-count-threshold" -> "10000",
      "error-ratio-threshold" -> "0.001",
      "dry-run" -> "true"
    ).filterNot { case (name, _) => renamed.exists(_._1 == name) }

    com.example.sparkes.writer.Spark2Es.main((renamed ++ defaults).flatMap {
      case (name, value) => Seq(s"--$name", value)
    }.toArray)
  }
}
