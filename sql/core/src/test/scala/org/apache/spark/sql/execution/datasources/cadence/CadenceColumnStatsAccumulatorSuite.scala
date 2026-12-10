/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution.datasources.cadence

import java.math.BigInteger
import java.nio.{ByteBuffer, ByteOrder}
import java.util.Base64

import org.apache.datasketches.theta.UpdateSketchBuilder

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

class CadenceColumnStatsAccumulatorSuite extends SparkFunSuite {

  private val schema = new StructType()
    .add("id", IntegerType)
    .add("name", StringType)

  private def row(id: Any, name: String): GenericInternalRow = new GenericInternalRow(
    Array[Any](id, if (name == null) null else UTF8String.fromString(name)))

  test("row count, null count, min/max and NDV over a small batch") {
    val acc = new CadenceColumnStatsAccumulator(schema, Array(0, 1), lgK = 12)
    (1 to 100).foreach(i => acc.update(row(i, s"name-${i % 10}")))
    acc.update(row(null, null))

    assert(acc.rowsSeen === 101)
    val stats = acc.result()

    val idStats = stats("id")
    assert(idStats.nullCount === 1)
    assert(idStats.min.contains("1"))
    assert(idStats.max.contains("100"))
    assert(idStats.ndv >= 90 && idStats.ndv <= 110,
      s"expected ~100 distinct ids, got ${idStats.ndv}")

    val nameStats = stats("name")
    assert(nameStats.nullCount === 1)
    // string min/max is intentionally not computed, matching Spark's own ANALYZE (design 4.7)
    assert(nameStats.min.isEmpty && nameStats.max.isEmpty)
    assert(nameStats.ndv >= 8 && nameStats.ndv <= 12,
      s"expected ~10 distinct names, got ${nameStats.ndv}")
    assert(nameStats.avgLen > 0)
  }

  test("all-null column and empty input are tracked, not thrown") {
    val acc = new CadenceColumnStatsAccumulator(schema, Array(0, 1), lgK = 12)
    acc.update(row(null, null))
    acc.update(row(null, null))
    val stats = acc.result()
    assert(acc.rowsSeen === 2)
    assert(stats("id").nullCount === 2)
    assert(stats("id").min.isEmpty && stats("id").max.isEmpty)
    assert(stats("id").ndv === 0)

    val emptyAcc = new CadenceColumnStatsAccumulator(schema, Array(0, 1), lgK = 12)
    assert(emptyAcc.rowsSeen === 0)
    assert(emptyAcc.result()("id").ndv === 0)
  }

  /** The sketch Iceberg/Trino would build from these single-value serializations. */
  private def referenceSketch(serialized: Seq[Array[Byte]]): String = {
    val sk = new UpdateSketchBuilder().setLogNominalEntries(12).build()
    serialized.foreach(b => sk.update(b))
    Base64.getEncoder.encodeToString(sk.rebuild().compact().toByteArrayCompressed)
  }

  private def le(bytes: Int)(fill: ByteBuffer => ByteBuffer): Array[Byte] =
    fill(ByteBuffer.allocate(bytes).order(ByteOrder.LITTLE_ENDIAN)).array()

  private def sketchOf(dataType: DataType, values: Seq[Any], unsafe: Boolean): String = {
    val sch = new StructType().add("c", dataType)
    val acc = new CadenceColumnStatsAccumulator(sch, Array(0), lgK = 12)
    val proj = UnsafeProjection.create(sch)
    values.foreach { v =>
      val r = new GenericInternalRow(Array[Any](v))
      acc.update(if (unsafe) proj(r) else r)
    }
    acc.result()("c").sketchBase64
  }

  // POC defect 6: the sketch must hash Iceberg's single-value serialization, not toString.
  test("NDV sketches hash Iceberg single-value serialization for every type") {
    def int4(v: Int): Array[Byte] = le(4)(_.putInt(v))
    def long8(v: Long): Array[Byte] = le(8)(_.putLong(v))
    val strings = Seq("a", "h" + 233.toChar + "llo", "x" * 300) // multi-byte, and > 64 bytes
    val bigDec = Decimal(BigDecimal("12345678901234567890.123"), 38, 3)
    val cases: Seq[(DataType, Seq[Any], Seq[Array[Byte]])] = Seq(
      (ByteType, Seq(1.toByte, (-3).toByte), Seq(int4(1), int4(-3))),
      (ShortType, Seq(7.toShort, (-300).toShort), Seq(int4(7), int4(-300))),
      (IntegerType, Seq(0, 42, -1, Int.MaxValue), Seq(int4(0), int4(42), int4(-1),
        int4(Int.MaxValue))),
      (DateType, Seq(19000, -5), Seq(int4(19000), int4(-5))),
      (LongType, Seq(0L, 1L << 40, -9L), Seq(long8(0L), long8(1L << 40), long8(-9L))),
      (TimestampType, Seq(1700000000000000L), Seq(long8(1700000000000000L))),
      (TimestampNTZType, Seq(-1L), Seq(long8(-1L))),
      (FloatType, Seq(1.5f, -0.25f), Seq(le(4)(_.putFloat(1.5f)), le(4)(_.putFloat(-0.25f)))),
      (DoubleType, Seq(3.25d, -1e300d), Seq(le(8)(_.putDouble(3.25d)),
        le(8)(_.putDouble(-1e300d)))),
      (DecimalType(7, 2), Seq(Decimal(12345L, 7, 2), Decimal(-1L, 7, 2), Decimal(0L, 7, 2),
        Decimal(12800L, 7, 2)), Seq(BigInteger.valueOf(12345L), BigInteger.valueOf(-1L),
        BigInteger.ZERO, BigInteger.valueOf(12800L)).map(_.toByteArray)),
      (DecimalType(38, 3), Seq(bigDec), Seq(bigDec.toJavaBigDecimal.unscaledValue.toByteArray)),
      (StringType, strings.map(UTF8String.fromString), strings.map(_.getBytes("UTF-8"))),
      (BinaryType, Seq(Array[Byte](1, 2, 3)), Seq(Array[Byte](1, 2, 3))),
      (BooleanType, Seq(true, false, true), Seq(Array[Byte](1), Array[Byte](0))))
    cases.foreach { case (dt, values, serialized) =>
      val expected = referenceSketch(serialized)
      assert(sketchOf(dt, values, unsafe = true) === expected, s"$dt (UnsafeRow)")
      assert(sketchOf(dt, values, unsafe = false) === expected, s"$dt (GenericInternalRow)")
    }
  }

  test("typed min/max match Catalyst ordering for every type") {
    def minMax(dt: DataType, values: Any*): (Option[String], Option[String]) = {
      val sch = new StructType().add("c", dt)
      val acc = new CadenceColumnStatsAccumulator(sch, Array(0), lgK = 12)
      val proj = UnsafeProjection.create(sch)
      values.foreach(v => acc.update(proj(new GenericInternalRow(Array[Any](v)))))
      acc.update(proj(new GenericInternalRow(Array[Any](null))))
      val c = acc.result()("c")
      assert(c.nullCount === 1)
      (c.min, c.max)
    }
    assert(minMax(ByteType, 3.toByte, (-2).toByte) === (Some("-2"), Some("3")))
    assert(minMax(ShortType, 300.toShort, 5.toShort) === (Some("5"), Some("300")))
    assert(minMax(IntegerType, 7, -7, 0) === (Some("-7"), Some("7")))
    assert(minMax(LongType, Long.MaxValue, 1L) === (Some("1"), Some(Long.MaxValue.toString)))
    assert(minMax(DoubleType, 1.5, Double.NaN, -2.0) === (Some("-2.0"), Some("NaN")))
    assert(minMax(FloatType, 0.5f, -0.5f) === (Some("-0.5"), Some("0.5")))
    assert(minMax(DecimalType(7, 2), Decimal(150L, 7, 2), Decimal(-25L, 7, 2)) ===
      (Some("-0.25"), Some("1.50")))
    assert(minMax(DecimalType(30, 1), Decimal(BigDecimal("1e25"), 30, 1),
      Decimal(BigDecimal("-3.5"), 30, 1)) === (Some("-3.5"), Some("10000000000000000000000000.0")))
    assert(minMax(BooleanType, true) === (Some("true"), Some("true")))
    assert(minMax(BooleanType, true, false) === (Some("false"), Some("true")))
    assert(minMax(DateType, 19000, 18000) === (Some("2019-04-14"), Some("2022-01-08")))
    assert(minMax(StringType, UTF8String.fromString("b")) === (None, None))
  }

  // POC defect 5: partition columns get exact statistics from newPartition, attributed by file.
  private val dataSchema = new StructType().add("v", IntegerType)
  private val partSchema = new StructType().add("p", StringType).add("q", IntegerType)

  private def part(p: String, q: Any): InternalRow =
    UnsafeProjection.create(partSchema)(new GenericInternalRow(
      Array[Any](if (p == null) null else UTF8String.fromString(p), q)))

  private def tracker(
      static: (StructType, InternalRow) = (new StructType(), InternalRow.empty)) =
    new CadenceWriteTaskStatsTracker(dataSchema, Array(0), 12,
      CadencePartitionColumns(partSchema, static._1, static._2))

  private def finalColumns(t: CadenceWriteTaskStatsTracker): Map[String, CadenceColumnStats] =
    t.getFinalStats(0L).asInstanceOf[CadenceWriteTaskStats].columns

  private val dataRow = new GenericInternalRow(Array[Any](1))

  test("partition columns: sorted writer, including the null partition") {
    val t = tracker()
    t.newPartition(part("aa", 1)); t.newFile("/t/p=aa/q=1/f0")
    (1 to 3).foreach(_ => t.newRow("/t/p=aa/q=1/f0", dataRow))
    t.closeFile("/t/p=aa/q=1/f0")
    t.newPartition(part("bbbb", 2)); t.newFile("/t/p=bbbb/q=2/f1")
    (1 to 2).foreach(_ => t.newRow("/t/p=bbbb/q=2/f1", dataRow))
    t.newPartition(part(null, null)); t.newFile("/t/p=__HIVE_DEFAULT_PARTITION__/q=x/f2")
    t.newRow("/t/p=__HIVE_DEFAULT_PARTITION__/q=x/f2", dataRow)
    val cols = finalColumns(t)
    val p = cols("p")
    assert(p.nullCount === 1 && p.nonNullCount === 5 && p.ndv === 2)
    assert(p.sumLen === 3 * 2 + 2 * 4 && p.maxLen === 4)
    val q = cols("q")
    assert(q.nullCount === 1 && q.nonNullCount === 5 && q.ndv === 2)
    assert(q.min.contains("1") && q.max.contains("2"))
  }

  test("partition columns: concurrent writer revisits partitions and rolls files over") {
    val t = tracker()
    // newPartition fires only on first sight; later rows for p=a arrive with no callback, and a
    // maxRecordsPerFile rollover opens a new file in p=a's directory, also with no newPartition.
    t.newPartition(part("a", 1)); t.newFile(new String("/t/p=a/q=1/f0"))
    t.newRow(new String("/t/p=a/q=1/f0"), dataRow)
    t.newPartition(part("b", 2)); t.newFile("/t/p=b/q=2/f1")
    t.newRow("/t/p=b/q=2/f1", dataRow)
    t.newRow("/t/p=a/q=1/f0", dataRow)
    t.newFile("/t/p=a/q=1/f2")
    (1 to 4).foreach(_ => t.newRow("/t/p=a/q=1/f2", dataRow))
    t.newRow("/t/p=b/q=2/f1", dataRow)
    val q = finalColumns(t)("q")
    assert(q.nonNullCount === 8 && q.nullCount === 0 && q.ndv === 2)
    assert(finalColumns(t)("p").sumLen === 8)
  }

  test("partition columns: rows that cannot be attributed drop them, not the data columns") {
    val t = tracker()
    t.newPartition(part("a", 1)); t.newFile("/t/p=a/q=1/f0")
    t.newRow("/t/p=a/q=1/f0", dataRow)
    t.newFile("/t/p=zz/q=9/f1") // a new directory with no newPartition: unknown partition
    t.newRow("/t/p=zz/q=9/f1", dataRow)
    val cols = finalColumns(t)
    assert(!cols.contains("p") && !cols.contains("q"))
    assert(cols("v").nonNullCount === 2)
  }

  test("partition columns: static values are weighted by every row of the write") {
    val staticSchema = new StructType().add("s", StringType)
    val t = tracker(
      (staticSchema, new GenericInternalRow(Array[Any](UTF8String.fromString("xyz")))))
    t.newPartition(part("a", 1)); t.newFile("/t/p=a/q=1/f0")
    (1 to 5).foreach(_ => t.newRow("/t/p=a/q=1/f0", dataRow))
    val s = finalColumns(t)("s")
    assert(s.nonNullCount === 5 && s.ndv === 1 && s.sumLen === 15 && s.maxLen === 3)
  }
}
