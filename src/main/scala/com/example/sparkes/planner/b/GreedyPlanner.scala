package com.example.sparkes.planner.b

import java.sql.Timestamp

import com.example.sparkes.model.{IndexRule, ModuleStat, PlannerSettings}
import com.example.sparkes.planner.{GreedyIndexAllocator, Planner}

final class GreedyPlanner extends Planner {
  override def allocate(
    newModules: Seq[ModuleStat],
    existingRules: Seq[IndexRule],
    settings: PlannerSettings,
    now: Timestamp,
    batchId: Option[String]
  ): Seq[IndexRule] =
    GreedyIndexAllocator.allocate(newModules, existingRules, settings, now, batchId, tailByModuleId = false)
}
