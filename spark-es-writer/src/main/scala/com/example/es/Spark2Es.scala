package com.example.es

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.elasticsearch.spark.sql._

object Spark2Es {

  val HashBatchCount: Int = 128
  private val HashValueCount: Int = 0x10000
  private val HashBatchSize: Int = HashValueCount / HashBatchCount

  final case class HashRange(start: String, end: String)

  final case class Config(
      sourceTable: String,
      esNodes: String,
      ruleTable: String = "module_index_rule",
      sourceWhere: Option[String] = None,
      batchId: Option[Int] = None,
      esPort: String = "9200",
      partitions: Int = 12,
      batchEntries: Int = 1000,
      errorIndex: String = "doc_meta_write_error",
      maxErrorCount: Long = 10000L,
      maxErrorRate: Double = 0.001,
      dryRun: Boolean = true,
      jobId: Option[String] = None
  ) {
    require(sourceTable.trim.nonEmpty, "sourceTable must not be blank")
    require(ruleTable.trim.nonEmpty, "ruleTable must not be blank")
    require(esNodes.trim.nonEmpty, "esNodes must not be blank")
    require(partitions > 0, "partitions must be positive")
    require(batchEntries > 0, "batchEntries must be positive")
    require(maxErrorCount >= 0, "maxErrorCount must not be negative")
    require(maxErrorRate >= 0.0 && maxErrorRate <= 1.0, "maxErrorRate must be between 0 and 1")
    require(
      batchId.forall(id => id >= 0 && id < HashBatchCount),
      s"batchId must be between 0 and ${HashBatchCount - 1}"
    )
  }

  def hashRange(batchId: Int): HashRange = {
    require(
      batchId >= 0 && batchId < HashBatchCount,
      s"batchId must be between 0 and ${HashBatchCount - 1}: $batchId"
    )

    val startValue = batchId * HashBatchSize
    val endValue = startValue + HashBatchSize - 1
    HashRange(f"$startValue%04x", f"$endValue%04x")
  }

  def filterByHashBatch(source: DataFrame, batchId: Int): DataFrame = {
    requireColumns(source, Seq("doc_id"), "source")
    val range = hashRange(batchId)
    val hashPrefix = substring(md5(col("doc_id").cast("string")), 1, 4)

    source.filter(hashPrefix.between(lit(range.start), lit(range.end)))
  }

  def route(source: DataFrame, rules: DataFrame): DataFrame = {
    requireColumns(source, Seq("doc_id", "module_id"), "source")
    requireColumns(
      rules,
      Seq("module_id", "tier", "target_index", "index_prefix", "bucket_count", "enabled"),
      "module_index_rule"
    )

    val normalizedRules = rules
      .filter(coalesce(col("enabled"), lit(false)) === true)
      .select(
        trim(col("module_id").cast("string")).as("__rule_module_id"),
        upper(trim(col("tier").cast("string"))).as("__rule_tier"),
        col("target_index").cast("string").as("__rule_target_index"),
        col("index_prefix").cast("string").as("__rule_index_prefix"),
        col("bucket_count").cast("int").as("__rule_bucket_count")
      )

    val joined = source
      .withColumn("__source_module_id", trim(col("module_id").cast("string")))
      .join(
        broadcast(normalizedRules),
        col("__source_module_id") === col("__rule_module_id"),
        "left"
      )

    val ruleFound = col("__rule_module_id").isNotNull
    val invalidTier = not(col("__rule_tier").isin("HEAD", "MID", "TAIL"))
    val invalidBucketCount = col("__rule_bucket_count").isNull || col("__rule_bucket_count") <= 0
    val invalidHeadPrefix =
      col("__rule_tier") === "HEAD" &&
        col("__rule_bucket_count") > 1 &&
        isBlank(col("__rule_index_prefix"))

    val invalidRule = ruleFound && (invalidTier || invalidBucketCount || invalidHeadPrefix)

    val targetCandidate = when(
      col("__rule_tier") === "HEAD" && col("__rule_bucket_count") > 1,
      concat(
        col("__rule_index_prefix"),
        lit("_"),
        lpad(
          pmod(xxhash64(col("doc_id").cast("string")), col("__rule_bucket_count"))
            .cast("string"),
          3,
          "0"
        )
      )
    ).otherwise(col("__rule_target_index"))

    joined
      .withColumn("__target_candidate", targetCandidate)
      .withColumn(
        "error_reason",
        when(not(ruleFound), lit("RULE_NOT_FOUND"))
          .when(invalidRule, lit("INVALID_RULE"))
          .when(isBlank(col("__target_candidate")), lit("TARGET_INDEX_EMPTY"))
          .otherwise(lit(null).cast("string"))
      )
      .withColumn(
        "es_target_index",
        when(col("error_reason").isNull, col("__target_candidate"))
          .otherwise(lit(null).cast("string"))
      )
      .drop("__target_candidate")
  }

  def exceedsErrorThreshold(
      totalCount: Long,
      errorCount: Long,
      maxErrorCount: Long,
      maxErrorRate: Double
  ): Boolean = {
    require(totalCount >= 0, "totalCount must not be negative")
    require(errorCount >= 0, "errorCount must not be negative")
    require(errorCount <= totalCount, "errorCount must not exceed totalCount")
    val errorRate = if (totalCount == 0L) 0.0 else errorCount.toDouble / totalCount.toDouble
    errorCount > maxErrorCount || errorRate > maxErrorRate
  }

  private def validateRuleTable(rules: DataFrame): Unit = {
    val duplicate = rules
      .filter(coalesce(col("enabled"), lit(false)) === true)
      .groupBy(trim(col("module_id").cast("string")).as("module_id"))
      .count()
      .filter(col("count") > 1)
      .limit(1)
      .collect()

    val duplicateValue = duplicate.headOption.map(_.toString()).getOrElse("")
    require(duplicate.isEmpty, s"module_index_rule contains duplicate enabled module: $duplicateValue")
  }

  private def writeErrorRows(
      errorRows: DataFrame,
      config: Config,
      jobId: String,
      esOptions: Map[String, String]
  ): Unit = {
    val errorDf = errorRows.select(
      col("doc_id").cast("string").as("doc_id"),
      col("module_id").cast("string").as("module_id"),
      col("error_reason"),
      lit(config.sourceTable).as("source_table"),
      lit(jobId).as("job_id"),
      current_timestamp().as("error_time")
    )

    errorDf
      .repartition(math.min(config.partitions, 4), col("doc_id"))
      .saveToEs(config.errorIndex, esOptions)
  }

  private def writeBusinessRows(
      routed: DataFrame,
      sourceColumns: Array[String],
      config: Config,
      esOptions: Map[String, String]
  ): Unit = {
    val selectedColumns = sourceColumns.map(quotedColumn) :+ col("es_target_index")
    routed
      .filter(col("error_reason").isNull)
      .select(selectedColumns: _*)
      .repartition(config.partitions, col("es_target_index"), col("doc_id"))
      .saveToEs("{es_target_index}", esOptions + ("es.mapping.exclude" -> "es_target_index"))
  }

  private def baseEsOptions(spark: SparkSession, config: Config): Map[String, String] = {
    val forwarded = spark.sparkContext.getConf.getAll.collect {
      case (key, value) if key.startsWith("spark.es.") => key.stripPrefix("spark.") -> value
    }.toMap

    forwarded ++ Map(
      "es.nodes" -> config.esNodes,
      "es.port" -> config.esPort,
      "es.nodes.wan.only" -> "true",
      "es.mapping.id" -> "doc_id",
      "es.write.operation" -> "index",
      "es.batch.size.entries" -> config.batchEntries.toString,
      "es.batch.write.refresh" -> "false",
      "es.batch.write.retry.count" -> "3",
      "es.batch.write.retry.wait" -> "10s"
    )
  }

  private def printDryRunSummary(routed: DataFrame): Unit = {
    println("=== Target index distribution ===")
    routed
      .filter(col("error_reason").isNull)
      .groupBy("es_target_index")
      .count()
      .orderBy(col("count").desc)
      .show(200, truncate = false)

    println("=== Error distribution ===")
    routed
      .filter(col("error_reason").isNotNull)
      .groupBy("error_reason")
      .count()
      .orderBy(col("count").desc)
      .show(100, truncate = false)
  }

  private def parseArgs(args: Array[String]): Config = {
    require(args.length % 2 == 0, "arguments must be provided as --key value pairs")
    val options = args.grouped(2).map {
      case Array(key, value) if key.startsWith("--") => key.drop(2) -> value
      case pair => throw new IllegalArgumentException(s"invalid argument pair: ${pair.mkString(" ")}")
    }.toMap

    def required(name: String): String =
      options.getOrElse(name, throw new IllegalArgumentException(s"--$name is required"))

    Config(
      sourceTable = required("source-table"),
      ruleTable = options.getOrElse("rule-table", "module_index_rule"),
      esNodes = required("es-nodes"),
      sourceWhere = options.get("where"),
      batchId = options.get("batch-id").map(_.toInt),
      esPort = options.getOrElse("es-port", "9200"),
      partitions = options.get("partitions").map(_.toInt).getOrElse(12),
      batchEntries = options.get("batch-entries").map(_.toInt).getOrElse(1000),
      errorIndex = options.getOrElse("error-index", "doc_meta_write_error"),
      maxErrorCount = options.get("max-error-count").map(_.toLong).getOrElse(10000L),
      maxErrorRate = options.get("max-error-rate").map(_.toDouble).getOrElse(0.001),
      dryRun = options.get("dry-run").forall(_.toBoolean),
      jobId = options.get("job-id")
    )
  }

  private def requireColumns(dataFrame: DataFrame, required: Seq[String], label: String): Unit = {
    val actual = dataFrame.columns.toSet
    val missing = required.filterNot(actual.contains)
    require(missing.isEmpty, s"$label is missing columns: ${missing.mkString(",")}")
  }

  private def isBlank(column: Column): Column =
    column.isNull || length(trim(column)) === 0

  private def quotedColumn(name: String): Column =
    col(s"`${name.replace("`", "``")}`")

  def main(args: Array[String]): Unit = {
    val config = parseArgs(args)
    val spark = SparkSession.builder()
      .appName("Spark2Es")
      .enableHiveSupport()
      .getOrCreate()

    try {
      val sourceBase = spark.table(config.sourceTable)
      val sourceWithWhere = config.sourceWhere
        .filter(_.trim.nonEmpty)
        .map(condition => sourceBase.filter(expr(condition)))
        .getOrElse(sourceBase)
      val source = config.batchId
        .map { batchId =>
          val range = hashRange(batchId)
          println(
            s"hash batch enabled: batchId=$batchId/${HashBatchCount - 1}, " +
              s"hashRange=${range.start}-${range.end}"
          )
          filterByHashBatch(sourceWithWhere, batchId)
        }
        .getOrElse(sourceWithWhere)
      val rules = spark.table(config.ruleTable)
      validateRuleTable(rules)

      val routed = route(source, rules).persist(StorageLevel.MEMORY_AND_DISK)
      try {
        val totalCount = routed.count()
        val errorRows = routed.filter(col("error_reason").isNotNull)
        val errorCount = errorRows.count()
        val validCount = totalCount - errorCount
        val errorRate = if (totalCount == 0L) 0.0 else errorCount.toDouble / totalCount.toDouble

        println(f"total=$totalCount%d, valid=$validCount%d, error=$errorCount%d, errorRate=$errorRate%.6f")
        printDryRunSummary(routed)

        if (exceedsErrorThreshold(totalCount, errorCount, config.maxErrorCount, config.maxErrorRate)) {
          throw new IllegalStateException(
            f"error threshold exceeded: count=$errorCount%d/${config.maxErrorCount}%d, " +
              f"rate=$errorRate%.6f/${config.maxErrorRate}%.6f"
          )
        }

        if (config.dryRun) {
          println("dry-run enabled: Elasticsearch write skipped")
        } else {
          val esOptions = baseEsOptions(spark, config)
          val jobId = config.jobId.getOrElse(spark.sparkContext.applicationId)

          if (errorCount > 0L) writeErrorRows(errorRows, config, jobId, esOptions)
          if (validCount > 0L) writeBusinessRows(routed, source.columns, config, esOptions)
        }
      } finally {
        routed.unpersist()
      }
    } finally {
      spark.stop()
    }
  }
}
