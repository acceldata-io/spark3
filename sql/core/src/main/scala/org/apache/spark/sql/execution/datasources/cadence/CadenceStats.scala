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

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTable

/**
 * Cadence write-time statistics: POC data model.
 *
 * This intentionally mirrors only the part of the design (see the Cadence design doc,
 * section 4) needed to get real benchmark numbers for the V1 insert path:
 *  - table-level statistics only, no partition granularity (design 4.1's partition map is
 *    collapsed to a single, implicit partition for this POC).
 *  - no confidence model (design 4.1/D3): every merge either combines two trustworthy
 *    observations (append) or replaces them outright (full overwrite). Anything that would
 *    require degrading a statistic without a confidence model to hide that fact instead drops
 *    the stored statistics entirely (see [[CadenceWriteOp.OverwritePartial]]).
 *  - no generations, manifests or rollback (design 8.2/8.3): the sidecar is a single current
 *    file per table, overwritten via a temp-file-plus-rename.
 *
 * These are deliberate simplifications to keep the POC small; see CADENCE_POC.md for what a
 * full implementation adds on top.
 */

/** Identifies a table for the purposes of the Cadence sidecar store. */
case class CadenceTableId(database: String, table: String) {
  def path: Seq[String] = Seq(database, table)
}

object CadenceTableId {
  def of(identifier: TableIdentifier): CadenceTableId =
    CadenceTableId(identifier.database.getOrElse("default"), identifier.table)

  def of(table: CatalogTable): CadenceTableId = of(table.identifier)
}

/**
 * The write operation a command is performing, coarsened down to the granularity that matters
 * for table-level (non-partitioned) incremental merge. See design section 7.1 for the full
 * per-operation matrix this is a POC-sized slice of.
 */
sealed trait CadenceWriteOp
object CadenceWriteOp {
  /** INSERT INTO / append: the new rows are additional content, merge with what is stored. */
  case object Append extends CadenceWriteOp

  /** INSERT OVERWRITE / CTAS touching the whole table: the new rows are the entire content. */
  case object OverwriteTable extends CadenceWriteOp

  /**
   * A static or dynamic partition overwrite. Only some of the table's rows changed, but Cadence
   * (in this POC) does not track statistics per partition, so it cannot merge or replace safely.
   * Per design D5 ("degrade, never guess") the safe move is to drop what is stored rather than
   * serve a number that silently double-counts or omits the untouched partitions.
   */
  case object OverwritePartial extends CadenceWriteOp
}

/**
 * The catalog table a V1 write targets and how it changes it, as the insert command knows it.
 *
 * @param staticPartitions partition columns fixed for the whole write whose values do not reach
 *                         the writer (Hive `INSERT ... PARTITION (p = 'v')`), as partition-spec
 *                         strings; null for the null partition. Datasource inserts put static
 *                         values into the rows, so they pass nothing here.
 */
case class CadenceWriteTarget(
    table: CatalogTable,
    writeOp: CadenceWriteOp,
    staticPartitions: Map[String, String] = Map.empty)

/** Column-level statistics for the POC's supported types
 * (see [[CadenceColumnStatsAccumulator]]). */
case class CadenceColumnStats(
    nullCount: Long,
    // min/max are stored in Spark's own CatalogColumnStat "external string" representation
    // (see CatalogColumnStat.toExternalString/fromExternalString) so they round-trip through
    // the same formatting Spark's own ANALYZE command uses, and are None for columns whose
    // type does not support min/max (string/binary), matching ANALYZE.
    min: Option[String],
    max: Option[String],
    // Sum of byte lengths and non-null count, so avgLen can be recomputed exactly on every
    // merge instead of accumulating rounding error across repeated weighted averages.
    sumLen: Long,
    nonNullCount: Long,
    maxLen: Long,
    ndv: Long,
    // Compact Theta sketch bytes (org.apache.datasketches.theta.CompactSketch), base64-encoded
    // for JSON storage. Empty string if the column type is not sketchable.
    sketchBase64: String) {

  def avgLen: Double = if (nonNullCount > 0) sumLen.toDouble / nonNullCount else 0.0
}

/**
 * Table-level rollup: sum/union of [[CadenceColumnStats]] across all tracked columns.
 *
 * `tableCreateTime`, `tableLocation` and `totalSizeAfter` form the change token that guards the
 * stored base against writes Cadence did not see (design v2 sections 6.4, 8.3 and 12.2):
 *  - `tableCreateTime` + `tableLocation` identify the physical table, so a dropped and recreated
 *    table (or a SET LOCATION) never inherits the old statistics. V1 tables have no UUID; the
 *    catalog's creation timestamp is the closest equivalent until M1 writes a UUID property.
 *  - `totalSizeAfter` is the table's on-storage size, in bytes, right after the write that
 *    produced these statistics. The next append checks that the table's size before that append
 *    still equals this value; anything else (TRUNCATE, DROP/ADD PARTITION, LOAD DATA, a write with
 *    Cadence disabled, another engine's write) shows up as a mismatch and discards the base.
 * They are only meaningful on the stored (merged) statistics, not on a per-write delta.
 */
case class CadenceTableStats(
    rowCount: Long,
    columns: Map[String, CadenceColumnStats],
    updatedAtMillis: Long,
    lastWriteOp: String,
    tableCreateTime: Long = 0L,
    tableLocation: String = "",
    totalSizeAfter: Long = -1L,
    // How the NDV sketches were built (CadenceColumnStatsAccumulator.SketchSpec). A base with a
    // different spec is never merged onto. "" for POC sidecars, which hashed `toString`.
    sketchSpec: String = "",
    // Joint NDV of column groups, keyed by CadenceColumnGroups.key (design rule A2).
    columnGroups: Map[String, CadenceGroupStats] = Map.empty)

/**
 * Joint NDV of a column group: a Theta sketch over the group's values taken together, for rows
 * where none of them is null (a null never matches an equi-join key). The sketch hashes the
 * values' `UnsafeRow` encoding, so it is only comparable with sketches of the same column types,
 * and is Spark-internal (not a Puffin blob).
 */
case class CadenceGroupStats(ndv: Long, sketchBase64: String)

/**
 * A column group resolved against a write's schema: its key (column names joined by '+', as
 * the table spells them) and the columns' ordinals in data columns ++ partition columns.
 */
case class CadenceColumnGroup(key: String, ordinals: Array[Int])

object CadenceColumnGroups {
  def key(columns: Seq[String]): String = columns.mkString("+")

  def columns(key: String): Seq[String] = key.split('+').toSeq

  /**
   * The configured groups that apply to a table: those whose columns all exist in `schema`
   * (data columns followed by partition columns), matched case-insensitively.
   */
  def resolve(groups: Seq[Seq[String]], schema: org.apache.spark.sql.types.StructType)
      : Seq[CadenceColumnGroup] = {
    val resolved = groups.flatMap { g =>
      val ordinals = g.map(n => schema.fields.indexWhere(_.name.equalsIgnoreCase(n)))
      // A group's joint NDV hashes the group's values as bytes, so every column must be one
      // whose equality is byte equality (no non-binary collations).
      if (ordinals.forall(_ >= 0) && ordinals.forall { o =>
          CadenceColumnStatsAccumulator.isSupported(schema(o).dataType)
        }) {
        Some(CadenceColumnGroup(key(ordinals.map(schema(_).name)), ordinals.toArray))
      } else {
        None
      }
    }
    resolved.groupBy(_.key).values.map(_.head).toSeq.sortBy(_.key)
  }
}
