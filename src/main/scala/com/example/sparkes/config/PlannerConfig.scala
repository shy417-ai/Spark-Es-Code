package com.example.sparkes.config

final case class PlannerConfig(
  mode: String,
  plannerType: String,
  sourceTable: String,
  ruleTable: String,
  batchId: Option[String],
  where: Option[String],
  plannerSql: Option[String],
  allowReinitialize: Boolean
)

object PlannerConfig {
  private val Allowed = Set("mode", "planner-type", "source-table", "rule-table", "batch-id", "where", "planner-sql", "allow-reinitialize")

  def from(args: Array[String], env: Map[String, String]): PlannerConfig = {
    val parsed = Cli.parse(args)
    rejectUnknown(parsed)
    val mode = Cli.value("mode", parsed, env, "init").trim.toLowerCase
    if (!Set("init", "daily").contains(mode)) throw new IllegalArgumentException("--mode must be init or daily")
    val plannerType = Cli.value("planner-type", parsed, env, "greedy").trim.toLowerCase
    if (!Set("greedy", "sql").contains(plannerType)) throw new IllegalArgumentException("--planner-type must be greedy or sql")
    val batchId = Cli.optional("batch-id", parsed, env)
    if (mode == "daily" && batchId.isEmpty) throw new IllegalArgumentException("--batch-id is required for daily mode")
    if (batchId.exists(_.trim.isEmpty)) throw new IllegalArgumentException("--batch-id must not be empty")
    PlannerConfig(
      mode, plannerType,
      table("source-table", Cli.value("source-table", parsed, env, "default.source_table")),
      table("rule-table", Cli.value("rule-table", parsed, env, "default.module_index_rule")),
      batchId,
      Cli.optional("where", parsed, env),
      Cli.optional("planner-sql", parsed, env),
      Cli.boolean("allow-reinitialize", parsed, env, default = false)
    )
  }

  private def rejectUnknown(parsed: Map[String, String]): Unit = parsed.keys.filterNot(Allowed).headOption.foreach { name =>
    throw new IllegalArgumentException(s"Unknown option: --$name")
  }

  private def table(name: String, raw: String): String = {
    val value = raw.trim
    if (!"[A-Za-z_][A-Za-z0-9_]*\\.[A-Za-z_][A-Za-z0-9_]*".r.pattern.matcher(value).matches)
      throw new IllegalArgumentException(s"--$name must be a database.table identifier")
    value
  }
}
