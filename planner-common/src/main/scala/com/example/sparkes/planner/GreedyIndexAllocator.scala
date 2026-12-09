package com.example.sparkes.planner

import java.sql.Timestamp
import java.util.Locale

import scala.collection.immutable.TreeSet

import com.example.sparkes.model.{IndexRule, ModuleStat, PlannerSettings}

private[planner] object GreedyIndexAllocator {
  def allocate(
    newModules: Seq[ModuleStat],
    existingRules: Seq[IndexRule],
    settings: PlannerSettings,
    now: Timestamp,
    batchId: Option[String],
    tailByModuleId: Boolean,
    normalizeHeadName: Boolean = false
  ): Seq[IndexRule] = {
    val (headStats, sharedStats) = newModules.partition(stat => RuleFactory.classify(stat.docCount, settings) == "HEAD")
    val headRules = headStats.sortBy(stat => (-stat.docCount, stat.moduleId)).map { stat =>
      val physicalId = if (normalizeHeadName) stat.moduleId.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_-]", "_") else stat.moduleId
      RuleFactory.headRule(stat.copy(moduleId = physicalId), settings, now, batchId).copy(moduleId = stat.moduleId)
    }
    val midRules = allocateShared("MID", sharedStats.filter(stat => RuleFactory.classify(stat.docCount, settings) == "MID"), existingRules, settings, now, batchId, byModuleId = false)
    val tailRules = allocateShared("TAIL", sharedStats.filter(stat => RuleFactory.classify(stat.docCount, settings) == "TAIL"), existingRules, settings, now, batchId, byModuleId = tailByModuleId)
    headRules ++ midRules ++ tailRules
  }

  private def allocateShared(
    tier: String,
    stats: Seq[ModuleStat],
    existingRules: Seq[IndexRule],
    settings: PlannerSettings,
    now: Timestamp,
    batchId: Option[String],
    byModuleId: Boolean
  ): Seq[IndexRule] = {
    val indexCount = if (tier == "MID") settings.midIndexCount else settings.tailIndexCount
    require(indexCount > 0, s"$tier index count must be positive")
    val format = s"%0${settings.sharedIndexDigits}d"
    val indexes = (0 until indexCount).map(number => s"${settings.indexRoot}_${tier.toLowerCase}_${format.format(number)}")
    val existingLoads = existingRules.filter(_.tier == tier).groupBy(_.targetIndex).mapValues(_.map(_.docCount).sum)
    var queue = TreeSet.empty[(Long, String)] ++ indexes.map(index => existingLoads.getOrElse(index, 0L) -> index)

    val ordered = if (byModuleId) stats.sortBy(_.moduleId) else stats.sortBy(stat => (-stat.docCount, stat.moduleId))
    ordered.map { stat =>
      val (load, targetIndex) = queue.head
      queue -= ((load, targetIndex))
      queue += ((Math.addExact(load, stat.docCount), targetIndex))
      IndexRule(stat.moduleId, tier, targetIndex, "", 1, stat.docCount, batchId, enabled = true, now, now)
    }
  }
}
