package com.example.sparkes.planner

import java.sql.Timestamp

import com.example.sparkes.model.{IndexRule, ModuleStat, PlannerSettings}

object RuleFactory {
  def classify(docCount: Long, settings: PlannerSettings): String = {
    if (docCount < settings.tailUpperExclusive) "TAIL"
    else if (docCount <= settings.midUpperInclusive) "MID"
    else "HEAD"
  }

  def headRule(
    stat: ModuleStat,
    settings: PlannerSettings,
    now: Timestamp,
    batchId: Option[String]
  ): IndexRule = {
    val baseName = s"${settings.indexRoot}_head_${stat.moduleId}"
    if (stat.docCount > settings.hugeHeadThresholdExclusive) {
      val bucketCount = math.max(2, math.ceil(stat.docCount.toDouble / settings.docsPerHeadBucket).toInt)
      IndexRule(stat.moduleId, "HEAD", "", baseName, bucketCount, stat.docCount, batchId, enabled = true, now, now)
    } else {
      IndexRule(stat.moduleId, "HEAD", baseName, "", 1, stat.docCount, batchId, enabled = true, now, now)
    }
  }
}
