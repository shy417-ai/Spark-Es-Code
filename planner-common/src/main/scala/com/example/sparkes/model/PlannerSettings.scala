package com.example.sparkes.model

final case class PlannerSettings(
  tailUpperExclusive: Long = 20000000L,
  midUpperInclusive: Long = 100000000L,
  hugeHeadThresholdExclusive: Long = 500000000L,
  docsPerHeadBucket: Long = 500000000L,
  midIndexCount: Int = 8,
  tailIndexCount: Int = 4,
  indexRoot: String = "doc_meta",
  sharedIndexDigits: Int = 3
)
