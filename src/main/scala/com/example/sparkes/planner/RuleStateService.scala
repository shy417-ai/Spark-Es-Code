package com.example.sparkes.planner

import java.sql.Timestamp

import com.example.sparkes.config.PlannerConfig
import com.example.sparkes.model.{IndexRule, ModuleStat, PlannerSettings, PlanningResult, PlanningStatus}

object RuleStateService {
  def plan(
    config: PlannerConfig,
    stats: Seq[ModuleStat],
    existing: Seq[IndexRule],
    planner: Planner,
    settings: PlannerSettings,
    now: Timestamp
  ): PlanningResult = {
    validateStats(stats)

    config.mode match {
      case "init" => planInitial(config, stats, existing, planner, settings, now)
      case "daily" => planDaily(config, stats, existing, planner, settings, now)
      case other => throw new IllegalArgumentException(s"Unsupported planning mode: $other")
    }
  }

  private def planInitial(
    config: PlannerConfig,
    stats: Seq[ModuleStat],
    existing: Seq[IndexRule],
    planner: Planner,
    settings: PlannerSettings,
    now: Timestamp
  ): PlanningResult = {
    if (existing.nonEmpty && !config.allowReinitialize)
      throw new IllegalStateException("init requires an empty rule table unless --allow-reinitialize is set")

    val rules = planner.allocate(stats, Seq.empty, settings, now, config.batchId)
    RuleValidator.validate(rules)
    PlanningResult(rules, PlanningStatus.Applied)
  }

  private def planDaily(
    config: PlannerConfig,
    stats: Seq[ModuleStat],
    existing: Seq[IndexRule],
    planner: Planner,
    settings: PlannerSettings,
    now: Timestamp
  ): PlanningResult = {
    if (existing.isEmpty) throw new IllegalStateException("daily requires a non-empty rule table")
    val batchId = config.batchId.getOrElse(throw new IllegalArgumentException("daily mode requires a batch id"))
    val existingByModule = existing.map(rule => rule.moduleId -> rule).toMap
    val matchedExisting = stats.flatMap(stat => existingByModule.get(stat.moduleId))
    val markers = matchedExisting.map(_.lastBatchId.contains(batchId))

    if (stats.nonEmpty && matchedExisting.size == stats.size && markers.forall(identity)) {
      RuleValidator.validate(existing)
      PlanningResult(existing, PlanningStatus.AlreadyApplied)
    } else if (markers.exists(identity)) {
      throw new IllegalStateException("partially applied batch")
    } else {
      val statsByModule = stats.map(stat => stat.moduleId -> stat).toMap
      val updatedExisting = existing.map { existingRule =>
        statsByModule.get(existingRule.moduleId) match {
          case Some(stat) => existingRule.copy(
            docCount = existingRule.docCount + stat.docCount,
            lastBatchId = Some(batchId),
            updatedAt = now
          )
          case None => existingRule
        }
      }
      val newStats = stats.filterNot(stat => existingByModule.contains(stat.moduleId))
      val allocated = planner.allocate(newStats, updatedExisting, settings, now, Some(batchId))
      val rules = updatedExisting ++ allocated
      RuleValidator.validate(rules)
      PlanningResult(rules, PlanningStatus.Applied)
    }
  }

  private def validateStats(stats: Seq[ModuleStat]): Unit = {
    stats.foreach { stat =>
      if (stat.moduleId.trim.isEmpty) throw new IllegalArgumentException("moduleId must not be blank")
      if (stat.docCount < 0L) throw new IllegalArgumentException(s"negative docCount for module ${stat.moduleId}")
    }
  }
}
