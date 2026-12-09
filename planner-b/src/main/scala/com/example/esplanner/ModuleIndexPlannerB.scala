package com.example.esplanner

import java.sql.Timestamp
import java.time.Instant

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}

import scala.collection.mutable

/**
 * ============================================================================
 * 方案 B：单表生产简化版
 *
 * 持久化对象：module_index_rule
 * 临时对象：模块统计 DataFrame 和内存规划结果
 *
 * 首次初始化：
 * --mode init --source-table ods.metadata_full --batch-id INIT_20260903
 *
 * 每日增量：
 * --mode daily --source-table ods.metadata_daily --batch-id 20260903
 *
 * 核心规则：
 * 1. init：读取全量表，规则表必须为空，首次生成全部模块规则。
 * 2. daily：读取增量表，规则表必须存在且非空。
 * 3. 已有模块保持 tier、target_index 和 bucket 配置，doc_count 累加当批增量。
 * 4. 新增 Mid/Tail 模块按 doc_count 降序，贪心放入当前负载最小的 index。
 * 5. batch_id 记录模块最后累计批次，同一批次重跑时不重复累加。
 * 6. 每次将“保留的旧规则 + 新规则”覆盖写回同一张规则表。
 * ============================================================================
 */
object ModuleIndexPlannerB {

  sealed trait ModuleTier { def value: String }
  case object Head extends ModuleTier { override val value: String = "HEAD" }
  case object Mid extends ModuleTier { override val value: String = "MID" }
  case object Tail extends ModuleTier { override val value: String = "TAIL" }

  sealed trait RunMode { def value: String }
  case object Init extends RunMode { override val value: String = "init" }
  case object Daily extends RunMode { override val value: String = "daily" }

  final case class ModuleStat(moduleId: String, docCount: Long)

  final case class PlannedRule(
      moduleId: String,
      tier: ModuleTier,
      targetIndex: Option[String],
      indexPrefix: String,
      bucketNo: Option[Int],
      bucketCount: Int,
      docCount: Long,
      lastBatchId: Option[String]
  )

  final case class PlannerConfig(
      midBuckets: Int = 8,
      tailBuckets: Int = 4,
      midPrefix: String = "doc_meta_mid_",
      tailPrefix: String = "doc_meta_tail_",
      headPrefix: String = "doc_meta_head_"
  ) {
    require(midBuckets > 0, "midBuckets must be positive")
    require(tailBuckets > 0, "tailBuckets must be positive")
  }

  private final case class Bucket(number: Int, name: String, load: Long)

  private final case class RuleRow(
      moduleId: String,
      tier: String,
      targetIndex: Option[String],
      indexPrefix: String,
      bucketNo: Option[Int],
      bucketCount: Int,
      docCount: Long,
      enabled: Boolean,
      updatedAt: Timestamp,
      lastBatchId: Option[String]
  )

  def classify(docCount: Long): ModuleTier = {
    require(docCount >= 0L, "docCount must not be negative")
    if (docCount > 100000000L) Head
    else if (docCount >= 20000000L) Mid
    else Tail
  }

  def plan(
      stats: Seq[ModuleStat],
      existingRules: Seq[PlannedRule],
      config: PlannerConfig,
      mode: RunMode,
      batchId: String
  ): Seq[PlannedRule] = {
    validateInput(stats, existingRules)
    require(batchId.trim.nonEmpty, "batchId must not be blank")
    mode match {
      case Init  => require(existingRules.isEmpty, "init mode requires an empty rule table")
      case Daily => require(existingRules.nonEmpty, "daily mode requires a non-empty rule table")
    }

    val batchCountsByModule = stats.iterator.map(stat => stat.moduleId -> stat.docCount).toMap
    val existingIds = existingRules.iterator.map(_.moduleId).toSet

    // Daily 只累加本批新增量；同一 batch_id 重跑时保持原数量，避免重复累计。
    // 已有模块始终保留 tier、target_index、index_prefix 和 bucket 配置。
    val retainedRules = existingRules.map { rule =>
      batchCountsByModule.get(rule.moduleId) match {
        case Some(_) if rule.lastBatchId.contains(batchId) => rule
        case Some(batchCount) =>
          rule.copy(
            docCount = Math.addExact(rule.docCount, batchCount),
            lastBatchId = Some(batchId)
          )
        case None => rule
      }
    }

    val newStats = stats.filterNot(stat => existingIds.contains(stat.moduleId))

    val newHeadRules = newStats
      .filter(stat => classify(stat.docCount) == Head)
      .map(toHeadRule(_, config, batchId))

    val newMidRules = allocateShared(
      newStats.filter(stat => classify(stat.docCount) == Mid),
      retainedRules,
      Mid,
      config.midBuckets,
      config.midPrefix,
      batchId
    )

    val newTailRules = allocateShared(
      newStats.filter(stat => classify(stat.docCount) == Tail),
      retainedRules,
      Tail,
      config.tailBuckets,
      config.tailPrefix,
      batchId
    )

    (retainedRules ++ newHeadRules ++ newMidRules ++ newTailRules).sortBy(_.moduleId)
  }

  private def validateInput(stats: Seq[ModuleStat], existingRules: Seq[PlannedRule]): Unit = {
    require(stats.forall(stat => stat.moduleId.trim.nonEmpty), "moduleId must not be blank")
    require(stats.forall(_.docCount >= 0L), "docCount must not be negative")
    require(stats.map(_.moduleId).distinct.size == stats.size, "module stats contain duplicates")
    require(
      existingRules.map(_.moduleId).distinct.size == existingRules.size,
      "existing rules contain duplicates"
    )
  }

  private def allocateShared(
      modules: Seq[ModuleStat],
      retainedRules: Seq[PlannedRule],
      tier: ModuleTier,
      bucketCount: Int,
      prefix: String,
      batchId: String
  ): Seq[PlannedRule] = {
    val bucketNames = (0 until bucketCount).map(number => number -> f"$prefix$number%02d")
    val initialLoads = mutable.Map(bucketNames.map { case (_, name) => name -> 0L }: _*)

    retainedRules.iterator
      .filter(_.tier == tier)
      .flatMap(rule => rule.targetIndex.map(_ -> rule.docCount))
      .foreach { case (indexName, count) =>
        if (initialLoads.contains(indexName)) {
          initialLoads.update(indexName, initialLoads(indexName) + count)
        }
      }

    // Scala PriorityQueue 默认取最大值；负载和编号取负后，优先取负载最小、编号最小的桶。
    implicit val minLoadOrdering: Ordering[Bucket] =
      Ordering.by[Bucket, (Long, Int)](bucket => (-bucket.load, -bucket.number))

    val queue = mutable.PriorityQueue.empty[Bucket]
    bucketNames.foreach { case (number, name) =>
      queue.enqueue(Bucket(number, name, initialLoads(name)))
    }

    modules.sortBy(stat => (-stat.docCount, stat.moduleId)).map { stat =>
      val bucket = queue.dequeue()
      val rule = PlannedRule(
        moduleId = stat.moduleId,
        tier = tier,
        targetIndex = Some(bucket.name),
        indexPrefix = bucket.name,
        bucketNo = Some(bucket.number),
        bucketCount = 1,
        docCount = stat.docCount,
        lastBatchId = Some(batchId)
      )
      queue.enqueue(bucket.copy(load = bucket.load + stat.docCount))
      rule
    }
  }

  private def toHeadRule(
      stat: ModuleStat,
      config: PlannerConfig,
      batchId: String
  ): PlannedRule = {
    val prefix = config.headPrefix + sanitize(stat.moduleId)
    val bucketCount =
      if (stat.docCount <= 500000000L) 1
      else ((stat.docCount - 1L) / 500000000L + 1L).toInt

    PlannedRule(
      moduleId = stat.moduleId,
      tier = Head,
      targetIndex = if (bucketCount == 1) Some(prefix) else None,
      indexPrefix = prefix,
      bucketNo = None,
      bucketCount = bucketCount,
      docCount = stat.docCount,
      lastBatchId = Some(batchId)
    )
  }

  private def sanitize(moduleId: String): String =
    moduleId.toLowerCase.replaceAll("[^a-z0-9_-]", "_")

  private def tierFrom(value: String): ModuleTier = value.toUpperCase match {
    case "HEAD" => Head
    case "MID"  => Mid
    case "TAIL" => Tail
    case other  => throw new IllegalArgumentException(s"unknown tier: $other")
  }

  private def modeFrom(value: String): RunMode = value.toLowerCase match {
    case "init"  => Init
    case "daily" => Daily
    case other => throw new IllegalArgumentException(s"unknown mode: $other; expected init or daily")
  }

  private def parseArgs(args: Array[String]): Map[String, String] = {
    require(args.length % 2 == 0, "arguments must be provided as --key value pairs")
    args.grouped(2).map {
      case Array(key, value) if key.startsWith("--") => key.drop(2) -> value
      case pair => throw new IllegalArgumentException(s"invalid argument pair: ${pair.mkString(" ")}")
    }.toMap
  }

  private def validateTableName(tableName: String): String = {
    require(
      tableName.matches("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)*"),
      s"invalid table name: $tableName"
    )
    tableName
  }

  private def createRuleTable(spark: SparkSession, ruleTable: String): Unit = {
    spark.sql(
      s"""
         |CREATE TABLE IF NOT EXISTS $ruleTable (
         |    module_id      STRING COMMENT '业务模块 ID',
         |    tier           STRING COMMENT 'HEAD/MID/TAIL',
         |    target_index   STRING COMMENT '单索引名称；Head Hash 索引组为空',
         |    index_prefix   STRING COMMENT '索引名称或 Hash 索引前缀',
         |    bucket_no      INT COMMENT 'Mid/Tail 共享索引编号；Head 为空',
         |    bucket_count   INT COMMENT 'Head Hash 桶数量；普通规则为 1',
         |    doc_count      BIGINT COMMENT '模块文档数量',
         |    enabled        BOOLEAN COMMENT '规则是否启用',
         |    updated_at     TIMESTAMP COMMENT '规则更新时间',
         |    last_batch_id  STRING COMMENT '最后一次累计的批次 ID，用于防止重跑重复累加'
         |)
         |USING PARQUET
         |""".stripMargin
    )
  }

  private def loadModuleStats(spark: SparkSession, sourceTable: String): Seq[ModuleStat] = {
    import spark.implicits._

    spark.table(sourceTable)
      .select(trim(col("module_id").cast("string")).as("moduleId"))
      .filter(col("moduleId").isNotNull && length(col("moduleId")) > 0)
      .groupBy("moduleId")
      .agg(count(lit(1)).as("docCount"))
      .as[ModuleStat]
      .collect()
      .toSeq
  }

  private def loadExistingRules(spark: SparkSession, ruleTable: String): Seq[PlannedRule] = {
    spark.table(ruleTable)
      .filter(col("enabled") === true)
      .select(
        col("module_id").as("moduleId"),
        col("tier"),
        col("target_index").as("targetIndex"),
        col("index_prefix").as("indexPrefix"),
        col("bucket_no").as("bucketNo"),
        col("bucket_count").as("bucketCount"),
        col("doc_count").as("docCount"),
        col("last_batch_id").as("lastBatchId")
      )
      .collect()
      .map(toPlannedRule)
      .toSeq
  }

  private def toPlannedRule(row: Row): PlannedRule =
    PlannedRule(
      moduleId = row.getAs[String]("moduleId"),
      tier = tierFrom(row.getAs[String]("tier")),
      targetIndex = Option(row.getAs[String]("targetIndex")),
      indexPrefix = row.getAs[String]("indexPrefix"),
      bucketNo = Option(row.getAs[java.lang.Integer]("bucketNo")).map(_.intValue()),
      bucketCount = row.getAs[Int]("bucketCount"),
      docCount = row.getAs[Long]("docCount"),
      lastBatchId = Option(row.getAs[String]("lastBatchId"))
    )

  private def writeRules(
      spark: SparkSession,
      ruleTable: String,
      rules: Seq[PlannedRule]
  ): Unit = {
    import spark.implicits._

    val updatedAt = Timestamp.from(Instant.now())
    rules.map { rule =>
      RuleRow(
        moduleId = rule.moduleId,
        tier = rule.tier.value,
        targetIndex = rule.targetIndex,
        indexPrefix = rule.indexPrefix,
        bucketNo = rule.bucketNo,
        bucketCount = rule.bucketCount,
        docCount = rule.docCount,
        enabled = true,
        updatedAt = updatedAt,
        lastBatchId = rule.lastBatchId
      )
    }.toDF()
      .write
      .mode(SaveMode.Overwrite)
      .insertInto(ruleTable)
  }

  private def validateRules(stats: Seq[ModuleStat], rules: Seq[PlannedRule]): Unit = {
    val duplicateIds = rules.groupBy(_.moduleId).collect {
      case (moduleId, values) if values.size > 1 => moduleId
    }
    require(duplicateIds.isEmpty, s"duplicate module rules: ${duplicateIds.mkString(",")}")

    val ruleIds = rules.iterator.map(_.moduleId).toSet
    val missingIds = stats.iterator.map(_.moduleId).filterNot(ruleIds.contains).toSeq
    require(missingIds.isEmpty, s"missing module rules: ${missingIds.mkString(",")}")

    val invalidIds = rules.filterNot {
      case rule if rule.tier == Mid  => rule.targetIndex.exists(_.startsWith("doc_meta_mid_"))
      case rule if rule.tier == Tail => rule.targetIndex.exists(_.startsWith("doc_meta_tail_"))
      case rule if rule.tier == Head && rule.bucketCount == 1 => rule.targetIndex.nonEmpty
      case rule if rule.tier == Head && rule.bucketCount > 1  => rule.targetIndex.isEmpty
      case _ => false
    }.map(_.moduleId)
    require(invalidIds.isEmpty, s"invalid module rules: ${invalidIds.mkString(",")}")
  }

  private def showValidation(spark: SparkSession, ruleTable: String, sourceCount: Int): Unit = {
    val rules: DataFrame = spark.table(ruleTable)

    val ruleCount = rules.count()
    val distinctRuleCount = rules.select("module_id").distinct().count()
    println(
      s"[CHECK] source_module_count=$sourceCount, rule_count=$ruleCount, " +
        s"distinct_rule_count=$distinctRuleCount"
    )

    println("[CHECK] Head/Mid/Tail distribution")
    rules.groupBy("tier")
      .agg(count(lit(1)).as("module_count"), sum("doc_count").as("doc_count"))
      .orderBy("tier")
      .show(100, truncate = false)

    println("[CHECK] Mid/Tail index load")
    rules.filter(col("tier").isin("MID", "TAIL"))
      .groupBy("tier", "target_index")
      .agg(count(lit(1)).as("module_count"), sum("doc_count").as("doc_count"))
      .orderBy("tier", "target_index")
      .show(100, truncate = false)
  }

  def main(args: Array[String]): Unit = {
    val options = parseArgs(args)
    val mode = modeFrom(
      options.getOrElse("mode", throw new IllegalArgumentException("--mode is required: init or daily"))
    )
    val batchId = options
      .getOrElse("batch-id", throw new IllegalArgumentException("--batch-id is required"))
      .trim
    require(batchId.nonEmpty, "--batch-id must not be blank")

    val sourceTable = validateTableName(
      options.getOrElse("source-table", throw new IllegalArgumentException("--source-table is required"))
    )
    val ruleTable = validateTableName(options.getOrElse("rule-table", "module_index_rule"))
    val config = PlannerConfig(
      midBuckets = options.get("mid-buckets").map(_.toInt).getOrElse(8),
      tailBuckets = options.get("tail-buckets").map(_.toInt).getOrElse(4)
    )

    val spark = SparkSession.builder()
      .appName("ModuleIndexPlanner-B-Simple")
      .enableHiveSupport()
      .getOrCreate()

    try {
      val ruleTableExists = spark.catalog.tableExists(ruleTable)
      mode match {
        case Init =>
          if (!ruleTableExists) createRuleTable(spark, ruleTable)
        case Daily =>
          require(ruleTableExists, s"daily mode requires existing rule table: $ruleTable")
      }

      val stats = loadModuleStats(spark, sourceTable)
      val existingRules = loadExistingRules(spark, ruleTable)
      val plannedRules = plan(stats, existingRules, config, mode, batchId)

      validateRules(stats, plannedRules)
      writeRules(spark, ruleTable, plannedRules)
      showValidation(spark, ruleTable, stats.size)
    } finally {
      spark.stop()
    }
  }
}
