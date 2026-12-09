package com.example.sparkes.planner

import com.example.sparkes.model.IndexRule

object RuleValidator {
  private val ValidTiers = Set("HEAD", "MID", "TAIL")
  private val ValidIndexName = "[a-z0-9][a-z0-9._-]*".r

  def validate(rules: Seq[IndexRule]): Unit = {
    val violations = Vector.newBuilder[String]
    rules.groupBy(_.moduleId).collect { case (moduleId, copies) if copies.size > 1 => moduleId }.toSeq.sorted.foreach { moduleId =>
      violations += s"duplicate moduleId: $moduleId"
    }

    rules.foreach { rule =>
      if (rule.moduleId.trim.isEmpty) violations += "moduleId must not be blank"
      if (!ValidTiers.contains(rule.tier)) violations += s"invalid tier for module ${rule.moduleId}: ${rule.tier}"
      if (rule.docCount < 0L) violations += s"negative docCount for module ${rule.moduleId}"
      if (rule.bucketCount < 1) violations += s"bucketCount must be positive for module ${rule.moduleId}"

      if (rule.bucketCount == 1 && rule.targetIndex.isEmpty)
        violations += s"targetIndex is required for module ${rule.moduleId}"
      if (rule.bucketCount > 1 && rule.tier != "HEAD")
        violations += s"bucketed routing is only allowed for HEAD module ${rule.moduleId}"
      if (rule.bucketCount > 1 && rule.targetIndex.nonEmpty)
        violations += s"targetIndex must be empty for bucketed HEAD module ${rule.moduleId}"
      if (rule.bucketCount > 1 && rule.indexPrefix.isEmpty)
        violations += s"indexPrefix is required for bucketed HEAD module ${rule.moduleId}"
      if (rule.bucketCount == 1 && rule.indexPrefix.nonEmpty)
        violations += s"indexPrefix must be empty for non-bucketed module ${rule.moduleId}"

      validateIndexName("targetIndex", rule.targetIndex, rule.moduleId, violations)
      validateIndexName("indexPrefix", rule.indexPrefix, rule.moduleId, violations)
    }

    val messages = violations.result()
    if (messages.nonEmpty) throw new IllegalArgumentException(messages.mkString("Invalid index rules: ", "; ", ""))
  }

  private def validateIndexName(
    field: String,
    value: String,
    moduleId: String,
    violations: scala.collection.mutable.Builder[String, Vector[String]]
  ): Unit = {
    if (value.nonEmpty && !ValidIndexName.pattern.matcher(value).matches)
      violations += s"invalid $field for module $moduleId: $value"
  }
}
