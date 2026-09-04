package com.example.sparkes.writer

final case class BackfillRange(start: String, end: String)

object BackfillRange {
  private val BatchCount = 128
  private val PrefixesPerBatch = 512

  def forBatch(batchId: Int): BackfillRange = {
    if (batchId < 0 || batchId >= BatchCount)
      throw new IllegalArgumentException(s"batchId must be between 0 and ${BatchCount - 1}")
    val start = batchId * PrefixesPerBatch
    BackfillRange(f"$start%04x", f"${start + PrefixesPerBatch - 1}%04x")
  }
}
