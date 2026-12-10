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

import java.util.Base64

import org.apache.datasketches.theta.SetOperation

import org.apache.spark.sql.catalyst.catalog.CatalogColumnStat
import org.apache.spark.sql.catalyst.util.{ThetaSketchUtils, TypeUtils}
import org.apache.spark.sql.types.{DataType, StructType}

/**
 * Incremental merge logic (design section 7), collapsed to the two operations this POC's
 * table-level model can represent safely:
 *  - append: combine two trustworthy observations (sum counts, union sketches, widen min/max).
 *  - full overwrite: the new observation replaces the old one outright.
 *
 * A partition (or predicate) overwrite touches only some of a table's rows; without partition
 * granularity (design 4.1, deferred here) there is no safe way to merge or replace at table
 * level, so [[CadenceHooks]] never routes that case through this merger at all - see
 * [[CadenceWriteOp.OverwritePartial]].
 */
object CadenceStatsMerger {

  def merge(
      existing: Option[CadenceTableStats],
      delta: CadenceTableStats,
      op: CadenceWriteOp,
      tableSchema: StructType,
      lgK: Int): CadenceTableStats = op match {
    case CadenceWriteOp.OverwriteTable => delta
    case CadenceWriteOp.Append =>
      existing match {
        case None => delta
        case Some(base) => combineTables(base, delta, tableSchema, lgK)
      }
    case CadenceWriteOp.OverwritePartial =>
      // CadenceHooks resolves this case itself (by declining to commit) so that a partial
      // overwrite falls back to stock Spark's existing update-stats behavior; merge is never
      // actually called for it. Treat it as "start over" defensively rather than throw.
      delta
  }

  /**
   * Combines two additive observations of the same table: sums, unions and widens.
   *
   * Only columns present on both sides survive. A column one side lacks (the tracked column set
   * changed between writes, or a task could not attribute rows to partitions) would otherwise
   * describe only part of the rows, so it is dropped until a full overwrite or recompute.
   */
  def combineTables(
      a: CadenceTableStats,
      b: CadenceTableStats,
      tableSchema: StructType,
      lgK: Int): CadenceTableStats = {
    val columnNames = a.columns.keySet.intersect(b.columns.keySet)
    val columns = columnNames.map { name =>
      val dataType = tableSchema.find(_.name == name).map(_.dataType).getOrElse(
        throw new IllegalStateException(s"Cadence: unknown column '$name' in table schema"))
      name -> combineColumn(name, dataType, lgK, a.columns(name), b.columns(name))
    }.toMap
    CadenceTableStats(
      rowCount = a.rowCount + b.rowCount,
      columns = columns,
      updatedAtMillis = math.max(a.updatedAtMillis, b.updatedAtMillis),
      lastWriteOp = b.lastWriteOp,
      columnGroups = combineGroups(Seq(a, b), lgK))
  }

  /**
   * Unions column-group sketches. As with columns, only groups every observation has survive:
   * a group one side lacks would describe only part of the rows.
   */
  private def combineGroups(
      observations: Seq[CadenceTableStats],
      lgK: Int): Map[String, CadenceGroupStats] = {
    val keys = observations.map(_.columnGroups.keySet).reduce(_ intersect _)
    keys.iterator.map { key =>
      val union = SetOperation.builder.setLogNominalEntries(lgK).buildUnion
      observations.iterator.map(_.columnGroups(key).sketchBase64).filter(_.nonEmpty)
        .foreach { b64 =>
          union.union(ThetaSketchUtils.wrapCompactSketch(Base64.getDecoder.decode(b64), "cadence"))
        }
      val result = union.getResult
      key -> CadenceGroupStats(
        ndv = result.getEstimate.round,
        sketchBase64 = Base64.getEncoder.encodeToString(result.toByteArrayCompressed))
    }.toMap
  }

  /**
   * [[combineTables]] over many observations at once, with the same result as reducing them
   * pairwise. Used for the per-task statistics of one write: a pairwise reduce decodes, unions,
   * re-compresses and re-encodes every sketch once per task, on the driver, after the job has
   * finished. Here each task's sketch is decoded once into a single union per column, each
   * min/max string is parsed once, and the result is encoded once.
   */
  def combineAll(
      observations: Seq[CadenceTableStats],
      tableSchema: StructType,
      lgK: Int): CadenceTableStats = {
    require(observations.nonEmpty, "combineAll needs at least one observation")
    if (observations.size == 1) return observations.head
    val columnNames = observations.map(_.columns.keySet).reduce(_ intersect _)
    val columns = columnNames.map { name =>
      val dataType = tableSchema.find(_.name == name).map(_.dataType).getOrElse(
        throw new IllegalStateException(s"Cadence: unknown column '$name' in table schema"))
      val parts = observations.map(_.columns(name))
      val union = SetOperation.builder.setLogNominalEntries(lgK).buildUnion
      parts.iterator.map(_.sketchBase64).filter(_.nonEmpty).foreach { b64 =>
        union.union(ThetaSketchUtils.wrapCompactSketch(Base64.getDecoder.decode(b64), "cadence"))
      }
      val result = union.getResult
      name -> CadenceColumnStats(
        nullCount = parts.map(_.nullCount).sum,
        min = extreme(name, dataType, parts.flatMap(_.min), pickMin = true),
        max = extreme(name, dataType, parts.flatMap(_.max), pickMin = false),
        sumLen = parts.map(_.sumLen).sum,
        nonNullCount = parts.map(_.nonNullCount).sum,
        maxLen = parts.map(_.maxLen).max,
        ndv = result.getEstimate.round,
        sketchBase64 = Base64.getEncoder.encodeToString(result.toByteArrayCompressed))
    }.toMap
    CadenceTableStats(
      rowCount = observations.map(_.rowCount).sum,
      columns = columns,
      updatedAtMillis = observations.map(_.updatedAtMillis).max,
      lastWriteOp = observations.last.lastWriteOp,
      columnGroups = combineGroups(observations, lgK))
  }

  private def extreme(
      name: String,
      dataType: DataType,
      values: Seq[String],
      pickMin: Boolean): Option[String] = {
    if (values.isEmpty) return None
    val ordering = TypeUtils.getInterpretedOrdering(dataType)
    val parsed = values.distinct.map(v =>
      CatalogColumnStat.fromExternalString(v, name, dataType, CatalogColumnStat.VERSION))
    val best = parsed.reduce((x, y) =>
      if (pickMin) { if (ordering.lteq(x, y)) x else y } else { if (ordering.gteq(x, y)) x else y })
    Some(CatalogColumnStat.toExternalString(best, name, dataType))
  }

  private def combineColumn(
      name: String,
      dataType: DataType,
      lgK: Int,
      a: CadenceColumnStats,
      b: CadenceColumnStats): CadenceColumnStats = {
    val (sketchBytes, ndv) = unionSketches(a.sketchBase64, b.sketchBase64, lgK)
    CadenceColumnStats(
      nullCount = a.nullCount + b.nullCount,
      min = mergeMinMax(name, dataType, a.min, b.min, pickMin = true),
      max = mergeMinMax(name, dataType, a.max, b.max, pickMin = false),
      sumLen = a.sumLen + b.sumLen,
      nonNullCount = a.nonNullCount + b.nonNullCount,
      maxLen = math.max(a.maxLen, b.maxLen),
      ndv = ndv,
      sketchBase64 = Base64.getEncoder.encodeToString(sketchBytes))
  }

  /** Smallest sketch size [[fitSketchBudget]] goes down to (32 retained entries). */
  private val MinBudgetLgK = 5

  /**
   * Keeps one task's sketches within `maxBytes` (base64 characters), so that the statistics a
   * write task returns to the driver stay small whatever the number of tracked columns. Task
   * results count against `spark.driver.maxResultSize`, and exceeding it would fail the user's
   * write. Over budget, every sketch is re-encoded with half the retained entries until the task
   * fits or the sketches reach 2^5 entries. Unioning on the driver keeps working (a theta union
   * accepts sketches of any size); only the NDV accuracy of this write drops.
   */
  private[cadence] def fitSketchBudget(
      stats: CadenceWriteTaskStats,
      maxBytes: Long,
      lgK: Int): CadenceWriteTaskStats = {
    def size(s: CadenceWriteTaskStats): Long =
      s.columns.values.map(_.sketchBase64.length.toLong).sum +
        s.columnGroups.values.map(_.sketchBase64.length.toLong).sum
    var current = stats
    var k = lgK
    while (size(current) > maxBytes && k > MinBudgetLgK) {
      k -= 1
      current = current.copy(
        columns = current.columns.map { case (name, c) =>
          val (b64, ndv) = resize(c.sketchBase64, c.ndv, k)
          name -> c.copy(sketchBase64 = b64, ndv = ndv)
        },
        columnGroups = current.columnGroups.map { case (key, g) =>
          val (b64, ndv) = resize(g.sketchBase64, g.ndv, k)
          key -> g.copy(sketchBase64 = b64, ndv = ndv)
        })
    }
    current
  }

  private def resize(b64: String, ndv: Long, lgK: Int): (String, Long) = {
    if (b64.isEmpty) {
      (b64, ndv)
    } else {
      val union = SetOperation.builder.setLogNominalEntries(lgK).buildUnion
      union.union(ThetaSketchUtils.wrapCompactSketch(Base64.getDecoder.decode(b64), "cadence"))
      val result = union.getResult
      (Base64.getEncoder.encodeToString(result.toByteArrayCompressed), result.getEstimate.round)
    }
  }

  private def unionSketches(aB64: String, bB64: String, lgK: Int): (Array[Byte], Long) = {
    val union = SetOperation.builder.setLogNominalEntries(lgK).buildUnion
    Seq(aB64, bB64).filter(_.nonEmpty).foreach { b64 =>
      union.union(ThetaSketchUtils.wrapCompactSketch(Base64.getDecoder.decode(b64), "cadence"))
    }
    val result = union.getResult
    (result.toByteArrayCompressed, result.getEstimate.round)
  }

  private def mergeMinMax(
      name: String,
      dataType: DataType,
      a: Option[String],
      b: Option[String],
      pickMin: Boolean): Option[String] = (a, b) match {
    case (None, None) => None
    case (Some(x), None) => Some(x)
    case (None, Some(y)) => Some(y)
    case (Some(x), Some(y)) =>
      val ordering = TypeUtils.getInterpretedOrdering(dataType)
      val xi = CatalogColumnStat.fromExternalString(x, name, dataType, CatalogColumnStat.VERSION)
      val yi = CatalogColumnStat.fromExternalString(y, name, dataType, CatalogColumnStat.VERSION)
      val xIsWinner = if (pickMin) ordering.lteq(xi, yi) else ordering.gteq(xi, yi)
      Some(CatalogColumnStat.toExternalString(if (xIsWinner) xi else yi, name, dataType))
  }
}
