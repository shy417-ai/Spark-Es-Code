package com.example.sparkes.planner

import java.sql.Timestamp

import com.example.sparkes.model.{IndexRule, ModuleStat, PlannerSettings}

trait Planner {
  def allocate(
    newModules: Seq[ModuleStat],
    existingRules: Seq[IndexRule],
    settings: PlannerSettings,
    now: Timestamp,
    batchId: Option[String]
  ): Seq[IndexRule]
}
