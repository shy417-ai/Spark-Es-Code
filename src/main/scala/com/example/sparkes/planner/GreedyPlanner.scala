package com.example.sparkes.planner

import java.sql.Timestamp

import scala.collection.immutable.TreeSet

import com.example.sparkes.model.{IndexRule, ModuleStat, PlannerSettings}

final class GreedyPlanner extends Planner {
  override def allocate(
    newModules: Seq[ModuleStat],
    existingRules: Seq[IndexRule],
    settings: PlannerSettings,
    now: Timestamp,
    batchId: Option[String]
  ): Seq[IndexRule] = {
    val (headStats, sharedStats) = newModules.partition(stat => RuleFactory.classify(stat.docCount, settings) == "HEAD")
    val headRules = headStats.sortBy(stat => (-stat.docCount, stat.moduleId)).map(RuleFactory.headRule(_, settings, now, batchId))
    val midRules = allocateShared("MID", sharedStats.filter(stat => RuleFactory.classify(stat.docCount, settings) == "MID"), existingRules, settings, now, batchId)
    val tailRules = allocateShared("TAIL", sharedStats.filter(stat => RuleFactory.classify(stat.docCount, settings) == "TAIL"), existingRules, settings, now, batchId)
    headRules ++ midRules ++ tailRules
  }

  private def allocateShared(
    tier: String,
    stats: Seq[ModuleStat],
    existingRules: Seq[IndexRule],
    settings: PlannerSettings,
    now: Timestamp,
    batchId: Option[String]
  ): Seq[IndexRule] = {
    val indexCount = if (tier == "MID") settings.midIndexCount else settings.tailIndexCount
    require(indexCount > 0, s"$tier index count must be positive")
    val format = s"%0${settings.sharedIndexDigits}d"
    val indexes = (0 until indexCount).map(number => s"${settings.indexRoot}_${tier.toLowerCase}_${format.format(number)}")
    val existingLoads = existingRules.filter(_.tier == tier).groupBy(_.targetIndex).mapValues(_.map(_.docCount).sum)
    var queue = TreeSet.empty[(Long, String)] ++ indexes.map(index => existingLoads.getOrElse(index, 0L) -> index)

    stats.sortBy(stat => (-stat.docCount, stat.moduleId)).map { stat =>
      val (load, targetIndex) = queue.head
      queue -= ((load, targetIndex))
      queue += ((load + stat.docCount, targetIndex))
      IndexRule(stat.moduleId, tier, targetIndex, "", 1, stat.docCount, batchId, enabled = true, now, now)
    }
  }
}
