package com.example.es

import com.example.sparkes.config.Cli

object ModuleIndexPlannerB {
  def main(args: Array[String]): Unit = {
    val provided = Cli.parse(args)
    val aliases = Map("mid-buckets" -> "mid-index-count", "tail-buckets" -> "tail-index-count")
    val renamed = provided.toSeq.map { case (name, value) => aliases.getOrElse(name, name) -> value }
    val defaults = Seq("rule-table" -> "module_index_rule", "planner-type" -> "greedy")
      .filterNot { case (name, _) => renamed.exists(_._1 == name) }
    com.example.sparkes.planner.ModuleIndexPlanner.main((renamed ++ defaults).flatMap {
      case (name, value) => Seq(s"--$name", value)
    }.toArray)
  }
}
