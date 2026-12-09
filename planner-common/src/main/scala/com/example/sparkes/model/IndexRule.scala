package com.example.sparkes.model

import java.sql.Timestamp

final case class IndexRule(
  moduleId: String,
  tier: String,
  targetIndex: String,
  indexPrefix: String,
  bucketCount: Int,
  docCount: Long,
  lastBatchId: Option[String],
  enabled: Boolean,
  createdAt: Timestamp,
  updatedAt: Timestamp
)
