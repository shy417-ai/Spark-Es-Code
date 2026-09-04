package com.example.sparkes.config

final case class WriterConfig(
  sourceTable: String,
  ruleTable: String,
  where: Option[String],
  batchId: Option[Int],
  dryRun: Boolean,
  writePartitions: Int,
  errorIndex: String,
  errorCountThreshold: Long,
  errorRatioThreshold: Double,
  esOptions: Map[String, String]
)

object WriterConfig {
  private val Allowed = Set("source-table", "rule-table", "where", "batch-id", "dry-run", "write-partitions", "error-index", "error-count-threshold", "error-ratio-threshold")
  private val EsOptionNames = Set(
    "es-nodes",
    "es-port",
    "es-net-ssl",
    "es-nodes-wan-only",
    "es-batch-size-entries",
    "es-batch-size-bytes",
    "es-http-timeout"
  )

  def from(args: Array[String], env: Map[String, String]): WriterConfig = {
    val parsed = Cli.parse(args)
    val unknown = parsed.keys.filterNot(name => Allowed(name) || EsOptionNames(name)).headOption
    unknown.foreach(name => throw new IllegalArgumentException(s"Unknown option: --$name"))
    val batchId = Cli.optional("batch-id", parsed, env).map(batch)
    val partitions = integer("write-partitions", Cli.value("write-partitions", parsed, env, "1"))
    if (partitions <= 0) throw new IllegalArgumentException("--write-partitions must be positive")
    val countThreshold = long("error-count-threshold", Cli.value("error-count-threshold", parsed, env, "0"))
    if (countThreshold < 0) throw new IllegalArgumentException("--error-count-threshold must be non-negative")
    val ratioThreshold = decimal("error-ratio-threshold", Cli.value("error-ratio-threshold", parsed, env, "0.0"))
    if (ratioThreshold.isNaN || ratioThreshold.isInfinity || ratioThreshold < 0.0 || ratioThreshold > 1.0)
      throw new IllegalArgumentException("--error-ratio-threshold must be between 0 and 1")
    WriterConfig(
      table("source-table", Cli.value("source-table", parsed, env, "default.source_table")),
      table("rule-table", Cli.value("rule-table", parsed, env, "default.module_index_rule")),
      Cli.optional("where", parsed, env), batchId,
      Cli.boolean("dry-run", parsed, env, default = false), partitions,
      Cli.value("error-index", parsed, env, "module_index_error").trim,
      countThreshold, ratioThreshold,
      esOptions(parsed, env)
    )
  }

  private def esOptions(parsed: Map[String, String], env: Map[String, String]): Map[String, String] = {
    val cli = parsed.collect { case (name, value) if EsOptionNames(name) => dottedEsKey(name) -> value }
    val environment = env.collect {
      case (name, value) if EsOptionNames(name.toLowerCase.replace('_', '-')) => dottedEsKey(name.toLowerCase.replace('_', '-')) -> value
    }
    environment ++ cli
  }

  private def dottedEsKey(name: String): String = name.replace('-', '.')

  private def batch(raw: String): Int = {
    val value = integer("batch-id", raw)
    if (value < 0 || value > 127) throw new IllegalArgumentException("--batch-id must be between 0 and 127")
    value
  }
  private def integer(name: String, raw: String): Int = try raw.trim.toInt catch { case _: NumberFormatException => throw new IllegalArgumentException(s"--$name must be an integer") }
  private def long(name: String, raw: String): Long = try raw.trim.toLong catch { case _: NumberFormatException => throw new IllegalArgumentException(s"--$name must be a whole number") }
  private def decimal(name: String, raw: String): Double = try raw.trim.toDouble catch { case _: NumberFormatException => throw new IllegalArgumentException(s"--$name must be a decimal") }
  private def table(name: String, raw: String): String = {
    val value = raw.trim
    if (!"[A-Za-z_][A-Za-z0-9_]*\\.[A-Za-z_][A-Za-z0-9_]*".r.pattern.matcher(value).matches)
      throw new IllegalArgumentException(s"--$name must be a database.table identifier")
    value
  }
}
