package com.example.sparkes.writer

import com.example.sparkes.config.WriterConfig
import org.apache.spark.sql.functions.{col, length, lit, md5, substring, trim}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.elasticsearch.spark.sql._

final case class WriteSummary(
  totalCount: Long,
  businessCount: Long,
  errorCount: Long,
  businessByIndex: Map[String, Long],
  errorsByReason: Map[String, Long]
)

trait EsSink {
  def writeBusiness(rows: DataFrame, writePartitions: Int, options: Map[String, String]): Unit
  def writeErrors(rows: DataFrame, index: String, options: Map[String, String]): Unit
}

object EsSink {
  object Elasticsearch extends EsSink {
    override def writeBusiness(rows: DataFrame, writePartitions: Int, options: Map[String, String]): Unit =
      rows.repartition(writePartitions, col("es_target_index"), col("doc_id")).saveToEs("{es_target_index}", options)

    override def writeErrors(rows: DataFrame, index: String, options: Map[String, String]): Unit =
      rows.saveToEs(index, options)
  }
}

object Spark2Es {
  private val FixedBusinessOptions = Map(
    "es.mapping.id" -> "doc_id",
    "es.write.operation" -> "index",
    "es.mapping.exclude" -> "es_target_index"
  )

  def run(spark: SparkSession, config: WriterConfig): WriteSummary = run(spark, config, EsSink.Elasticsearch)

  def run(spark: SparkSession, config: WriterConfig, sink: EsSink): WriteSummary = {
    rejectUnsafeOptions(config.esOptions)
    val source = sourceForRun(spark, config)
    val rules = spark.table(config.ruleTable).persist(StorageLevel.MEMORY_AND_DISK)
    try {
      rules.count()
      writeRouted(source, rules, config, sink)
    } finally rules.unpersist()
  }

  private def writeRouted(source: DataFrame, rules: DataFrame, config: WriterConfig, sink: EsSink): WriteSummary = {
    val batchLabel = config.jobId.orElse(config.batchId.map(_.toString)).getOrElse("daily")
    val routed = RouteResolver.resolve(source, rules, batchLabel)
    val businessByIndex = countBy(routed.businessRows, "es_target_index")
    val errorsByReason = countBy(routed.errorRows, "error_reason")
    val businessCount = businessByIndex.values.sum
    val errorCount = errorsByReason.values.sum
    val totalCount = businessCount + errorCount
    val summary = WriteSummary(
      totalCount,
      businessCount,
      errorCount,
      businessByIndex,
      errorsByReason
    )

    if (errorCount > config.errorCountThreshold ||
      (totalCount > 0L && errorCount.toDouble / totalCount > config.errorRatioThreshold))
      throw new IllegalStateException(
        s"Error thresholds exceeded: total=$totalCount errors=$errorCount " +
          s"countThreshold=${config.errorCountThreshold} ratioThreshold=${config.errorRatioThreshold}"
      )

    if (!config.dryRun) {
      if (errorCount > 0L) sink.writeErrors(routed.errorRows, config.errorIndex, config.esOptions)
      if (businessCount > 0L) sink.writeBusiness(routed.businessRows, config.writePartitions, config.esOptions ++ FixedBusinessOptions)
    }
    summary
  }

  def main(args: Array[String]): Unit = {
    val config = WriterConfig.from(args, sys.env)
    val spark = SparkSession.builder().appName("Spark2Es").enableHiveSupport().getOrCreate()
    try {
      val summary = run(spark, config)
      println(s"total=${summary.totalCount} valid=${summary.businessCount} errors=${summary.errorCount}")
      if (config.dryRun) {
        summary.businessByIndex.toSeq.sortBy(_._1).foreach { case (index, count) => println(s"index=$index count=$count") }
        summary.errorsByReason.toSeq.sortBy(_._1).foreach { case (reason, count) => println(s"error=$reason count=$count") }
      }
    }
    finally spark.stop()
  }

  private def sourceForRun(spark: SparkSession, config: WriterConfig): DataFrame = {
    val scoped = config.where.map(spark.table(config.sourceTable).filter).getOrElse(spark.table(config.sourceTable))
    config.batchId match {
      case Some(batchId) =>
        val range = BackfillRange.forBatch(batchId)
        val docId = col("doc_id").cast("string")
        val blank = docId.isNull || length(trim(docId)) === lit(0)
        val inRange = substring(md5(docId), 1, 4).between(lit(range.start), lit(range.end))
        scoped.filter((!blank && inRange) || (blank && lit(batchId == 0)))
      case None => scoped
    }
  }

  private def countBy(rows: DataFrame, column: String): Map[String, Long] =
    rows.groupBy(col(column)).count().collect().map(row => row.getString(0) -> row.getLong(1)).toMap

  private def rejectUnsafeOptions(options: Map[String, String]): Unit = {
    val fixedNames = FixedBusinessOptions.keySet.map(_.toLowerCase)
    options.keys.map(_.trim.toLowerCase).find(fixedNames.contains).foreach { name =>
      throw new IllegalArgumentException(s"ES option $name is fixed by the writer and cannot be overridden")
    }
  }
}
