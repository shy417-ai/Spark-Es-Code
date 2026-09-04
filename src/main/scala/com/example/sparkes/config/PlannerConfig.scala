package com.example.sparkes.config

import com.example.sparkes.model.PlannerSettings

final case class PlannerConfig(
  mode: String,
  plannerType: String,
  sourceTable: String,
  ruleTable: String,
  batchId: Option[String],
  where: Option[String],
  plannerSql: Option[String],
  allowReinitialize: Boolean,
  settings: PlannerSettings = PlannerSettings()
)

object PlannerConfig {
  private val Allowed = Set(
    "mode",
    "planner-type",
    "source-table",
    "rule-table",
    "batch-id",
    "where",
    "planner-sql",
    "allow-reinitialize",
    "tail-upper-exclusive",
    "mid-upper-inclusive",
    "huge-head-threshold-exclusive",
    "docs-per-head-bucket",
    "mid-index-count",
    "tail-index-count",
    "index-root"
  )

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
    val settings = plannerSettings(parsed, env)
    PlannerConfig(
      mode, plannerType,
      table("source-table", Cli.value("source-table", parsed, env, "default.source_table")),
      table("rule-table", Cli.value("rule-table", parsed, env, "default.module_index_rule")),
      batchId,
      Cli.optional("where", parsed, env),
      Cli.optional("planner-sql", parsed, env),
      Cli.boolean("allow-reinitialize", parsed, env, default = false),
      settings
    )
  }

  private def plannerSettings(parsed: Map[String, String], env: Map[String, String]): PlannerSettings = {
    val defaults = PlannerSettings()
    val settings = PlannerSettings(
      tailUpperExclusive = positiveLong("tail-upper-exclusive", parsed, env, defaults.tailUpperExclusive),
      midUpperInclusive = positiveLong("mid-upper-inclusive", parsed, env, defaults.midUpperInclusive),
      hugeHeadThresholdExclusive = positiveLong(
        "huge-head-threshold-exclusive", parsed, env, defaults.hugeHeadThresholdExclusive
      ),
      docsPerHeadBucket = positiveLong("docs-per-head-bucket", parsed, env, defaults.docsPerHeadBucket),
      midIndexCount = positiveInt("mid-index-count", parsed, env, defaults.midIndexCount),
      tailIndexCount = positiveInt("tail-index-count", parsed, env, defaults.tailIndexCount),
      indexRoot = Cli.value("index-root", parsed, env, defaults.indexRoot).trim
    )

    if (settings.midUpperInclusive < settings.tailUpperExclusive)
      throw new IllegalArgumentException("--mid-upper-inclusive must be greater than or equal to --tail-upper-exclusive")
    if (settings.hugeHeadThresholdExclusive <= settings.midUpperInclusive)
      throw new IllegalArgumentException("--huge-head-threshold-exclusive must be greater than --mid-upper-inclusive")
    if (!settings.indexRoot.matches("[a-z0-9][a-z0-9_-]*"))
      throw new IllegalArgumentException("--index-root must be a lowercase Elasticsearch-safe name")
    settings
  }

  private def positiveLong(
    name: String,
    parsed: Map[String, String],
    env: Map[String, String],
    default: Long
  ): Long = {
    val value = parseLong(name, Cli.value(name, parsed, env, default.toString))
    if (value <= 0L) throw new IllegalArgumentException(s"--$name must be positive")
    value
  }

  private def positiveInt(
    name: String,
    parsed: Map[String, String],
    env: Map[String, String],
    default: Int
  ): Int = {
    val value = try Cli.value(name, parsed, env, default.toString).trim.toInt
    catch {
      case _: NumberFormatException => throw new IllegalArgumentException(s"--$name must be a whole number")
    }
    if (value <= 0) throw new IllegalArgumentException(s"--$name must be positive")
    value
  }

  private def parseLong(name: String, raw: String): Long = {
    try raw.trim.toLong
    catch {
      case _: NumberFormatException => throw new IllegalArgumentException(s"--$name must be a whole number")
    }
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
