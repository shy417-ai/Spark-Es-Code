package com.example.sparkes.model

sealed trait PlanningStatus

object PlanningStatus {
  case object Applied extends PlanningStatus
  case object AlreadyApplied extends PlanningStatus
}

final case class PlanningResult(rules: Seq[IndexRule], status: PlanningStatus)
