package com.example.sparkes.writer

import org.scalatest.funsuite.AnyFunSuite

class BackfillRangeSpec extends AnyFunSuite {
  test("each batch maps to its inclusive MD5 prefix range") {
    assert(BackfillRange.forBatch(0) == BackfillRange("0000", "01ff"))
    assert(BackfillRange.forBatch(1) == BackfillRange("0200", "03ff"))
    assert(BackfillRange.forBatch(127) == BackfillRange("fe00", "ffff"))
  }

  test("batches outside the 128-way partition are rejected") {
    intercept[IllegalArgumentException](BackfillRange.forBatch(128))
    intercept[IllegalArgumentException](BackfillRange.forBatch(-1))
  }
}
