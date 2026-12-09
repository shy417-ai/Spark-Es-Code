package com.example.esplanner

import com.example.sparkes.planner.b.{ModuleIndexPlannerB => PlanB}

object ModuleIndexPlannerB {
  type ModuleTier = PlanB.ModuleTier
  type RunMode = PlanB.RunMode
  type ModuleStat = PlanB.ModuleStat
  type PlannedRule = PlanB.PlannedRule
  type PlannerConfig = PlanB.PlannerConfig

  val Head = PlanB.Head
  val Mid = PlanB.Mid
  val Tail = PlanB.Tail
  val Init = PlanB.Init
  val Daily = PlanB.Daily
  val ModuleStat = PlanB.ModuleStat
  val PlannedRule = PlanB.PlannedRule
  val PlannerConfig = PlanB.PlannerConfig

  def classify(docCount: Long): ModuleTier = PlanB.classify(docCount)

  def plan(
    stats: Seq[ModuleStat],
    existingRules: Seq[PlannedRule],
    config: PlannerConfig,
    mode: RunMode,
    batchId: String
  ): Seq[PlannedRule] = PlanB.plan(stats, existingRules, config, mode, batchId)

  def main(args: Array[String]): Unit = PlanB.main(args)
}
