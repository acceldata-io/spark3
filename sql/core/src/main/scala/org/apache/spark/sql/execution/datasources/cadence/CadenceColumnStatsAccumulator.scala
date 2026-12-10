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

import java.nio.ByteBuffer
import java.util.Base64

import org.apache.datasketches.theta.{UpdateSketch, UpdateSketchBuilder}
import org.apache.datasketches.thetacommon.ThetaUtil

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.catalog.CatalogColumnStat
import org.apache.spark.sql.catalyst.expressions.{BoundReference, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.util.SQLOrderingUtil
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.Platform

/**
 * One pass, one accumulator, single column-stats implementation shared by every V1 write path
 * (design D1). Computes, per tracked column: null count, min/max (for orderable, non-string
 * types), running length sum/max (for string/binary types) and an NDV sketch.
 *
 * Cost discipline (design v2 section 7.3): the per-type work is resolved once, at construction,
 * into one [[CadenceColumnUpdater]] per column. The row loop does a null check and one virtual
 * call per column: no `dataType` match, no boxing through `row.get`, no `toString`.
 *
 * NDV sketches hash Iceberg's single-value binary serialization of each value (design v2 section
 * 6.6; see [[CadenceColumnUpdater]]), so they can be unioned with Iceberg/Trino Puffin theta
 * sketches.
 *
 * Not thread-safe; one instance per write task, matching [[CadenceWriteTaskStatsTracker]].
 */
final class CadenceColumnStatsAccumulator(
    schema: StructType,
    trackedOrdinals: Array[Int],
    lgK: Int) {

  private val n = trackedOrdinals.length
  private val updaters: Array[CadenceColumnUpdater] =
    trackedOrdinals.map(o => CadenceColumnUpdater(schema(o), lgK))

  private var rowCount = 0L

  def update(row: InternalRow): Unit = {
    rowCount += 1
    var i = 0
    while (i < n) {
      val ordinal = trackedOrdinals(i)
      if (row.isNullAt(ordinal)) {
        updaters(i).nullCount += 1
      } else {
        updaters(i).add(row, ordinal, 1L)
      }
      i += 1
    }
  }

  def rowsSeen: Long = rowCount

  def result(): Map[String, CadenceColumnStats] =
    updaters.iterator.map(u => u.field.name -> u.result()).toMap
}

object CadenceColumnStatsAccumulator {

  /**
   * Identifies how sketches are built: family, value serialization and hash seed. Stored with
   * the statistics; a stored base built with a different spec is never unioned with new
   * sketches (design v2 section 6.6), because the two hash the same value differently.
   * The POC's sketches (hash of `toString`) have no spec recorded, which reads back as "".
   */
  val SketchSpec: String = s"theta;iceberg-single-value;seed=${ThetaUtil.DEFAULT_UPDATE_SEED}"

  /**
   * Types the POC computes min/max for. Deliberately mirrors the fixed-length side of
   * `CommandUtils.statExprs`: string/binary min/max is skipped, same as Spark's own ANALYZE,
   * because `CatalogColumnStat.toExternalString` does not support them (see design 4.7).
   */
  def supportsMinMax(dataType: DataType): Boolean = dataType match {
    case BooleanType | _: IntegralType | FloatType | DoubleType | _: DecimalType |
         DateType | TimestampType | TimestampNTZType => true
    case _ => false
  }

  /** Types the POC tracks at all (null count + NDV sketch, plus min/max where supported). */
  def isSupported(dataType: DataType): Boolean = dataType match {
    // Strings are hashed as UTF-8 bytes, which counts distinct values only under a collation
    // where equal means byte-equal (UTF8_BINARY). Others, e.g. UTF8_LCASE, are not tracked.
    case st: StringType => st.supportsBinaryEquality
    case BinaryType => true
    case other => supportsMinMax(other)
  }
}

/**
 * Statistics for one column, specialized by type. `add` is called for non-null values only, with
 * a weight: 1 for a data column (one call per row), or the number of rows in a partition for a
 * partition column (one call per partition; see [[CadenceWriteTaskStatsTracker]]). Counts and
 * lengths are weighted; min/max and the sketch are idempotent, so weights do not apply to them.
 *
 * Sketch input is the value's Iceberg single-value serialization (Iceberg spec, appendix D), the
 * form Iceberg's and Trino's Puffin `apache-datasketches-theta-v1` NDV blobs hash:
 *  - boolean: one byte, 0 or 1;
 *  - int, date (and Spark's byte/short, which Iceberg stores as int): 4 bytes little-endian;
 *  - long, timestamp, timestamp_ntz (microseconds): 8 bytes little-endian;
 *  - float, double: IEEE 754 bits, 4 / 8 bytes little-endian;
 *  - decimal: the unscaled value, two's-complement big-endian, minimum number of bytes;
 *  - string: UTF-8 bytes; binary: the bytes.
 * DataSketches hashes `update(long)` and `update(int[])` exactly like the little-endian bytes of
 * the value (checked by `CadenceColumnStatsAccumulatorSuite`), so those paths need no buffer.
 * Like any `UpdateSketch`, empty strings and empty byte arrays are ignored by the sketch.
 */
private[cadence] abstract class CadenceColumnUpdater(val field: StructField, lgK: Int) {
  var nullCount = 0L
  var nonNullCount = 0L
  var sumLen = 0L
  var maxLen = 0L
  protected val sketch: UpdateSketch =
    new UpdateSketchBuilder().setLogNominalEntries(lgK).build()

  final def add(row: InternalRow, ordinal: Int, weight: Long): Unit = {
    nonNullCount += weight
    addValue(row, ordinal, weight)
  }

  protected def addValue(row: InternalRow, ordinal: Int, weight: Long): Unit

  /** Min and max as Catalyst values, or None if not tracked or no value was seen. */
  protected def minMax: Option[(Any, Any)]

  final def result(): CadenceColumnStats = {
    val dt = field.dataType
    val mm = minMax
    val sketchBytes = sketch.rebuild().compact().toByteArrayCompressed
    CadenceColumnStats(
      nullCount = nullCount,
      min = mm.map(v => CatalogColumnStat.toExternalString(v._1, field.name, dt)),
      max = mm.map(v => CatalogColumnStat.toExternalString(v._2, field.name, dt)),
      sumLen = sumLen,
      nonNullCount = nonNullCount,
      maxLen = maxLen,
      ndv = sketch.getEstimate.round,
      sketchBase64 = Base64.getEncoder.encodeToString(sketchBytes))
  }
}

private[cadence] object CadenceColumnUpdater {

  def apply(field: StructField, lgK: Int): CadenceColumnUpdater = field.dataType match {
    case BooleanType => new BooleanUpdater(field, lgK)
    case ByteType | ShortType | IntegerType | DateType => new IntUpdater(field, lgK)
    case LongType | TimestampType | TimestampNTZType => new LongUpdater(field, lgK)
    case FloatType => new FloatUpdater(field, lgK)
    case DoubleType => new DoubleUpdater(field, lgK)
    case d: DecimalType if d.precision <= Decimal.MAX_LONG_DIGITS =>
      new CompactDecimalUpdater(field, lgK, d)
    case d: DecimalType => new DecimalUpdater(field, lgK, d)
    case _: StringType => new StringUpdater(field, lgK)
    case BinaryType => new BinaryUpdater(field, lgK)
    case other =>
      throw new IllegalArgumentException(s"Cadence: unsupported column type $other")
  }

  /** Length of `BigInteger.valueOf(v).toByteArray`: the minimal two's-complement width. */
  def minimalBytes(v: Long): Int = {
    val bitLength = 64 - java.lang.Long.numberOfLeadingZeros(if (v < 0) ~v else v)
    bitLength / 8 + 1
  }
}

private final class BooleanUpdater(f: StructField, lgK: Int)
  extends CadenceColumnUpdater(f, lgK) {
  private val falseBytes = Array[Byte](0)
  private val trueBytes = Array[Byte](1)
  private var seenFalse = false
  private var seenTrue = false

  override protected def addValue(row: InternalRow, ordinal: Int, weight: Long): Unit = {
    if (row.getBoolean(ordinal)) {
      if (!seenTrue) { seenTrue = true; sketch.update(trueBytes) }
    } else {
      if (!seenFalse) { seenFalse = true; sketch.update(falseBytes) }
    }
  }

  override protected def minMax: Option[(Any, Any)] =
    if (!seenTrue && !seenFalse) None else Some((!seenFalse, seenTrue))
}

/**
 * byte, short, int and date: read as int, hashed as Iceberg's 4-byte int. The width is a field,
 * not a reader closure: a `(InternalRow, Int) => Int` is not specialized and would box.
 */
private final class IntUpdater(f: StructField, lgK: Int) extends CadenceColumnUpdater(f, lgK) {
  private val width = f.dataType.defaultSize // 1 byte, 2 short, 4 int and date
  private val buf = new Array[Int](1)
  private var min = Int.MaxValue
  private var max = Int.MinValue

  override protected def addValue(row: InternalRow, ordinal: Int, weight: Long): Unit = {
    val v = if (width == 4) row.getInt(ordinal)
      else if (width == 2) row.getShort(ordinal).toInt
      else row.getByte(ordinal).toInt
    if (v < min) min = v
    if (v > max) max = v
    buf(0) = v
    sketch.update(buf)
  }

  private def toCatalyst(v: Int): Any =
    if (width == 4) v else if (width == 2) v.toShort else v.toByte

  override protected def minMax: Option[(Any, Any)] =
    if (nonNullCount == 0) None else Some((toCatalyst(min), toCatalyst(max)))
}

/** long, timestamp and timestamp_ntz (microseconds). */
private final class LongUpdater(f: StructField, lgK: Int) extends CadenceColumnUpdater(f, lgK) {
  private var min = Long.MaxValue
  private var max = Long.MinValue

  override protected def addValue(row: InternalRow, ordinal: Int, weight: Long): Unit = {
    val v = row.getLong(ordinal)
    if (v < min) min = v
    if (v > max) max = v
    sketch.update(v)
  }

  override protected def minMax: Option[(Any, Any)] =
    if (nonNullCount == 0) None else Some((min, max))
}

private final class FloatUpdater(f: StructField, lgK: Int) extends CadenceColumnUpdater(f, lgK) {
  private val buf = new Array[Int](1)
  private var min = 0f
  private var max = 0f

  override protected def addValue(row: InternalRow, ordinal: Int, weight: Long): Unit = {
    val v = row.getFloat(ordinal)
    if (nonNullCount == weight) { // first value (nonNullCount is updated before addValue)
      min = v; max = v
    } else {
      if (SQLOrderingUtil.compareFloats(v, min) < 0) min = v
      if (SQLOrderingUtil.compareFloats(v, max) > 0) max = v
    }
    buf(0) = java.lang.Float.floatToIntBits(v)
    sketch.update(buf)
  }

  override protected def minMax: Option[(Any, Any)] =
    if (nonNullCount == 0) None else Some((min, max))
}

private final class DoubleUpdater(f: StructField, lgK: Int) extends CadenceColumnUpdater(f, lgK) {
  private var min = 0d
  private var max = 0d

  override protected def addValue(row: InternalRow, ordinal: Int, weight: Long): Unit = {
    val v = row.getDouble(ordinal)
    if (nonNullCount == weight) {
      min = v; max = v
    } else {
      if (SQLOrderingUtil.compareDoubles(v, min) < 0) min = v
      if (SQLOrderingUtil.compareDoubles(v, max) > 0) max = v
    }
    // Not sketch.update(double): DataSketches canonicalizes doubles its own way, which is not
    // Iceberg's serialization.
    sketch.update(java.lang.Double.doubleToLongBits(v))
  }

  override protected def minMax: Option[(Any, Any)] =
    if (nonNullCount == 0) None else Some((min, max))
}

/** Decimals that fit in a long: compared and serialized from the unscaled long. */
private final class CompactDecimalUpdater(f: StructField, lgK: Int, dt: DecimalType)
  extends CadenceColumnUpdater(f, lgK) {
  private val buf = ByteBuffer.allocate(8)
  private var min = Long.MaxValue
  private var max = Long.MinValue

  override protected def addValue(row: InternalRow, ordinal: Int, weight: Long): Unit = {
    val v = row match {
      // UnsafeRow stores a compact decimal as its unscaled long; read it without a Decimal.
      case u: UnsafeRow => u.getLong(ordinal)
      case _ => row.getDecimal(ordinal, dt.precision, dt.scale).toUnscaledLong
    }
    if (v < min) min = v
    if (v > max) max = v
    buf.clear()
    var i = CadenceColumnUpdater.minimalBytes(v) - 1
    while (i >= 0) {
      buf.put((v >> (8 * i)).toByte)
      i -= 1
    }
    buf.flip()
    sketch.update(buf)
  }

  override protected def minMax: Option[(Any, Any)] =
    if (nonNullCount == 0) None
    else Some((Decimal(min, dt.precision, dt.scale), Decimal(max, dt.precision, dt.scale)))
}

private final class DecimalUpdater(f: StructField, lgK: Int, dt: DecimalType)
  extends CadenceColumnUpdater(f, lgK) {
  private var min: Decimal = _
  private var max: Decimal = _

  override protected def addValue(row: InternalRow, ordinal: Int, weight: Long): Unit = {
    val v = row.getDecimal(ordinal, dt.precision, dt.scale)
    // Copied when kept: a row that is not an UnsafeRow may reuse its Decimal for the next value.
    if (min == null || v.compare(min) < 0) min = v.clone()
    if (max == null || v.compare(max) > 0) max = v.clone()
    sketch.update(v.toJavaBigDecimal.unscaledValue.toByteArray)
  }

  override protected def minMax: Option[(Any, Any)] =
    if (min == null) None else Some((min, max))
}

private final class StringUpdater(f: StructField, lgK: Int) extends CadenceColumnUpdater(f, lgK) {
  // Reused for every value: the UTF-8 bytes are copied in and hashed, never allocated per row.
  private var buf = ByteBuffer.allocate(64)

  override protected def addValue(row: InternalRow, ordinal: Int, weight: Long): Unit = {
    val s = row.getUTF8String(ordinal)
    val len = s.numBytes()
    sumLen += len.toLong * weight
    if (len > maxLen) maxLen = len
    if (len > buf.capacity()) buf = ByteBuffer.allocate(Integer.highestOneBit(len) << 1)
    buf.clear()
    s.writeTo(buf)
    buf.flip()
    sketch.update(buf)
  }

  override protected def minMax: Option[(Any, Any)] = None
}

private final class BinaryUpdater(f: StructField, lgK: Int) extends CadenceColumnUpdater(f, lgK) {
  override protected def addValue(row: InternalRow, ordinal: Int, weight: Long): Unit = {
    val b = row.getBinary(ordinal)
    sumLen += b.length.toLong * weight
    if (b.length > maxLen) maxLen = b.length
    sketch.update(b)
  }

  override protected def minMax: Option[(Any, Any)] = None
}

/**
 * Joint NDV sketch for one column group. Rows with a null in any of the group's columns are
 * skipped. The group's values are encoded as an `UnsafeRow`, whose bytes are deterministic for
 * equal values (fixed-width slots and string padding are zeroed), and that encoding is hashed.
 */
private[cadence] final class CadenceGroupUpdater(
    schema: StructType,
    group: CadenceColumnGroup,
    lgK: Int) {
  private val ordinals = group.ordinals
  private val projection = UnsafeProjection.create(
    ordinals.toSeq.map(o => BoundReference(o, schema(o).dataType, nullable = true)))
  private val sketch: UpdateSketch = new UpdateSketchBuilder().setLogNominalEntries(lgK).build()

  def update(row: InternalRow): Unit = {
    var i = 0
    while (i < ordinals.length) {
      if (row.isNullAt(ordinals(i))) return
      i += 1
    }
    val r = projection(row)
    val bytes = r.getBaseObject.asInstanceOf[Array[Byte]]
    val offset = (r.getBaseOffset - Platform.BYTE_ARRAY_OFFSET).toInt
    sketch.update(ByteBuffer.wrap(bytes, offset, r.getSizeInBytes).slice())
  }

  def result(): CadenceGroupStats = CadenceGroupStats(
    ndv = sketch.getEstimate.round,
    sketchBase64 = Base64.getEncoder.encodeToString(
      sketch.rebuild().compact().toByteArrayCompressed))
}
