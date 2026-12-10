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

import scala.util.control.NonFatal

import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.catalog.{CatalogColumnStat, CatalogStatistics, CatalogTable, ExternalCatalogUtils}
import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, GenericInternalRow, Literal}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.command.CommandUtils
import org.apache.spark.sql.execution.datasources.WriteJobStatsTracker
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{BinaryType, DataType, StringType, StructField, StructType}

/**
 * Wires the pieces above into the two places stock Spark actually calls: tracker construction at
 * write time (design P1, section 5.1) and the commit chokepoint in `CommandUtils.updateTableStats`
 * (design P3, section 5.5). Both entry points are no-ops unless `spark.sql.cadence.enabled` is
 * set, so an unconfigured cluster runs byte-for-byte identical to stock Spark.
 */
object CadenceHooks extends Logging {

  /**
   * Builds the Cadence write-job tracker for a V1 insert, or `None` if Cadence is disabled or the
   * write is one this POC cannot safely represent at table granularity.
   *
   * A partition overwrite ([[CadenceWriteOp.OverwritePartial]]) gets no tracker, since its
   * statistics would be thrown away at commit time. It does invalidate the stored statistics
   * here, before the write starts: the stored base is about to stop describing the table, and
   * dropping it early is safe whether or not the write then succeeds ("degrade, never guess").
   *
   * Data columns get NDV and the other column statistics if they pass the column selection
   * (`spark.sql.cadence.writeStats.columns`, then `maxColumns`). Partition columns always get
   * statistics: they cost one update per partition, not per row, and every fact-to-date join in
   * a date-partitioned schema is on one.
   *
   * A tracker is still built when no column is eligible (or `maxColumns` is 0): row count, size
   * and the change token are worth keeping on their own, and this is what the "scalars only"
   * arm of the overhead benchmark measures.
   *
   * @param dataColumns      the columns written to files, in the order the writer's rows have.
   * @param partitionColumns the dynamic partition columns, in the order `newPartition` gets them.
   */
  def buildWriteJobStatsTracker(
      sparkSession: SparkSession,
      target: CadenceWriteTarget,
      dataColumns: Seq[Attribute],
      partitionColumns: Seq[Attribute],
      bytesWrittenMetric: Option[SQLMetric]): Option[WriteJobStatsTracker] = {
    val conf = sparkSession.sessionState.conf
    val catalogTable = target.table
    if (!conf.cadenceStatsEnabled) {
      None
    } else if (target.writeOp == CadenceWriteOp.OverwritePartial) {
      invalidate(sparkSession, catalogTable, "partition overwrite")
      None
    } else {
      try {
        Some(newTracker(sparkSession, target, dataColumns, partitionColumns, bytesWrittenMetric))
      } catch {
        case NonFatal(e) =>
          // Never fail the write over statistics: write without them, and discard the stored
          // ones this write will make stale.
          logWarning(s"Cadence: cannot collect statistics for ${catalogTable.identifier}; " +
            "writing without them", e)
          invalidate(sparkSession, catalogTable, "statistics setup failure")
          None
      }
    }
  }

  private def newTracker(
      sparkSession: SparkSession,
      target: CadenceWriteTarget,
      dataColumns: Seq[Attribute],
      partitionColumns: Seq[Attribute],
      bytesWrittenMetric: Option[SQLMetric]): CadenceWriteJobStatsTracker = {
    val conf = sparkSession.sessionState.conf
    val catalogTable = target.table
    val dataSchema = toSchema(dataColumns)
    val selected = conf.cadenceStatsColumns
    val trackedOrdinals = dataSchema.fields.zipWithIndex
      .filter { case (f, _) => CadenceColumnStatsAccumulator.isSupported(f.dataType) }
      .filter { case (f, _) =>
        selected.isEmpty || selected.contains(f.name.toLowerCase(java.util.Locale.ROOT))
      }
      .take(math.max(conf.cadenceStatsMaxColumns, 0))
      .map(_._2)
    val partitions = partitionInfo(sparkSession, target, dataSchema, partitionColumns)
    new CadenceWriteJobStatsTracker(
      CadenceTableId.of(catalogTable),
      dataSchema,
      target.writeOp,
      trackedOrdinals,
      conf.cadenceStatsNdvLgK,
      partitions,
      bytesWrittenMetric.orNull,
      // Same column order as the task tracker's group input: data, then partition columns.
      CadenceColumnGroups.resolve(conf.cadenceStatsColumnGroups,
        StructType(dataSchema ++ partitions.schema)),
      conf.cadenceStatsMaxTaskSketchBytes)
  }

  private def toSchema(attrs: Seq[Attribute]): StructType =
    StructType(attrs.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))

  /**
   * Partition columns for exact partition-column statistics: the dynamic ones the writer reports
   * through `newPartition`, plus the table's remaining partition columns whose values are fixed
   * by the statement. Partition column names are taken from the table, so the statistics are
   * keyed the way the catalog spells them.
   */
  private def partitionInfo(
      sparkSession: SparkSession,
      target: CadenceWriteTarget,
      dataSchema: StructType,
      partitionColumns: Seq[Attribute]): CadencePartitionColumns = {
    val resolver = sparkSession.sessionState.conf.resolver
    val tablePartitionFields = target.table.partitionSchema.fields
    def tableField(name: String): Option[StructField] =
      tablePartitionFields.find(f => resolver(f.name, name))
    val dynamicSchema = StructType(partitionColumns.map { a =>
      tableField(a.name).map(_.copy(dataType = a.dataType))
        .getOrElse(StructField(a.name, a.dataType, a.nullable))
    })
    val known = (dynamicSchema.fieldNames ++ dataSchema.fieldNames).toSeq
    val staticFields = target.staticPartitions.toSeq.flatMap { case (name, value) =>
      tableField(name).filterNot(f => known.exists(resolver(_, f.name))).map(_ -> value)
    }
    val tz = Option(sparkSession.sessionState.conf.sessionLocalTimeZone)
    val staticValues = staticFields.map { case (field, value) =>
      if (value == null || value == ExternalCatalogUtils.DEFAULT_PARTITION_NAME) {
        null
      } else {
        Cast(Literal(value), field.dataType, tz).eval()
      }
    }
    CadencePartitionColumns(
      dynamicSchema,
      StructType(staticFields.map(_._1)),
      new GenericInternalRow(staticValues.toArray[Any]))
  }

  /**
   * Called from [[updateTableStatsAfterWrite]], right after the insert's data is durably in
   * place (design section 2.1/5.5). Returns `true` if
   * it fully handled the statistics update for this write (merged, persisted and mirrored), in
   * which case the caller should skip its own default behavior. Returns `false` to defer to that
   * default behavior: Cadence disabled, nothing staged for this execution, a write Cadence
   * declined to describe, or a failure. A statistics bug must never fail, or change the outcome
   * of, the user's write (design 8.3/13).
   */
  def tryCommitStagedStats(sparkSession: SparkSession, table: CatalogTable): Boolean = {
    val conf = sparkSession.sessionState.conf
    if (!conf.cadenceStatsEnabled) return false

    val executionId = Option(SparkContext.getOrCreate().getLocalProperty(
      SQLExecution.EXECUTION_ID_KEY))
    val staged = executionId.flatMap(CadenceWriteCoordinator.take)
    staged match {
      case None => false
      case Some(entry) if entry.tableId != CadenceTableId.of(table) =>
        // Defensive: should not happen, one execution id maps to one write command.
        logWarning(s"Cadence: staged stats table id ${entry.tableId} did not match " +
          s"${table.identifier}, dropping")
        false
      case Some(entry) =>
        commit(sparkSession, table, entry)
    }
  }

  /**
   * The statistics update a V1 insert command runs once its data is in place. Commits the
   * statistics Cadence staged for this write if it can, and otherwise does exactly what stock
   * Spark does (`CommandUtils.updateTableStats`).
   *
   * This must be called by the insert command itself, not hooked into
   * `CommandUtils.updateTableStats`: an insert into a partitioned table whose partitions are
   * tracked in the catalog runs `AlterTableAddPartitionCommand` / `AlterTableDropPartitionCommand`
   * in the same execution, and those call `updateTableStats` themselves. Hooking there let the
   * nested DDL consume the staged statistics, after which the insert's own call found nothing
   * staged and fell back to stock Spark, which dropped the statistics just mirrored.
   */
  def updateTableStatsAfterWrite(sparkSession: SparkSession, table: CatalogTable): Unit = {
    if (tryCommitStagedStats(sparkSession, table)) {
      val startNs = System.nanoTime()
      sparkSession.sessionState.catalog.refreshTable(table.identifier)
      logInfo(s"Cadence: refreshed ${table.identifier} in ${elapsedMs(startNs)} ms")
    } else {
      CommandUtils.updateTableStats(sparkSession, table)
    }
  }

  /** What the stored statistics should become after a write. */
  private sealed trait Decision
  private case class Keep(stats: CadenceTableStats, sizeAfter: Long) extends Decision
  private case class Decline(reason: String) extends Decision

  private def commit(
      sparkSession: SparkSession,
      staleTable: CatalogTable,
      entry: CadenceStagedStats): Boolean = {
    try {
      val t0 = System.nanoTime()
      val conf = sparkSession.sessionState.conf
      val store = new CadenceStatsStore(conf.cadenceStatsStoreRoot,
        sparkSession.sessionState.newHadoopConf())
      // `staleTable` is the metadata the command resolved before writing. Re-read it so that
      // schema, location and partitions reflect what the write just did.
      val table = sparkSession.sessionState.catalog.getTableMetadata(staleTable.identifier)
      val t1 = System.nanoTime()
      decide(sparkSession, table, entry, store) match {
        case Keep(stats, sizeAfter) =>
          val t2 = System.nanoTime()
          val stamped = stats.copy(
            tableCreateTime = table.createTime,
            tableLocation = locationOf(table),
            totalSizeAfter = sizeAfter,
            sketchSpec = CadenceColumnStatsAccumulator.SketchSpec)
          store.write(entry.tableId, stamped)
          val t3 = System.nanoTime()
          mirrorToCatalog(sparkSession, table, stamped)
          val t4 = System.nanoTime()
          logInfo(s"Cadence: committed ${table.identifier} after ${entry.writeOp}: " +
            s"metadata ${(t1 - t0) / 1000000} ms, decide ${(t2 - t1) / 1000000} ms, " +
            s"sidecar write ${(t3 - t2) / 1000000} ms " +
            s"(create+close/delete/rename ${store.lastWriteTimings}), " +
            s"catalog ${(t4 - t3) / 1000000} ms")
          true
        case Decline(reason) =>
          logInfo(s"Cadence: not maintaining statistics for ${table.identifier} after this " +
            s"${entry.writeOp} ($reason); falling back to Spark's default behavior. The table " +
            "needs a recompute to get Cadence statistics back.")
          store.delete(entry.tableId)
          false
      }
    } catch {
      case NonFatal(e) =>
        logWarning(s"Cadence: failed to commit statistics for ${staleTable.identifier}, " +
          "falling back to Spark's default behavior for this write", e)
        invalidate(sparkSession, staleTable, "failed commit")
        false
    }
  }

  /**
   * Decides what the table's statistics are after this write, enforcing the two rules the first
   * POC violated (design v2 section 8.3).
   *
   * First contact: an append to a table that already has data but no valid Cadence base does
   * not describe the table, because the staged delta covers only the new rows. Decline rather
   * than mirror the increment as the whole table.
   *
   * Untracked mutations invalidate: a stored base is reused only when it belongs to the same
   * physical table (creation time and location) and the table's size just before this append
   * equals the size recorded when the base was written. Any write Cadence did not see (TRUNCATE,
   * DROP/ADD PARTITION, LOAD DATA, a Cadence-disabled write, another engine) changes that size,
   * so the base is discarded instead of being resurrected.
   *
   * A full overwrite replaces the table, so it always sets an exact base without consulting the
   * old one.
   */
  private def decide(
      sparkSession: SparkSession,
      table: CatalogTable,
      entry: CadenceStagedStats,
      store: CadenceStatsStore): Decision = {
    val delta = entry.stats
    val bytesWritten = entry.bytesWritten
    if (entry.failure.isDefined) return Decline(entry.failure.get)
    entry.writeOp match {
      case CadenceWriteOp.OverwriteTable =>
        // The write replaced every file, so the table's size is exactly what it wrote. List the
        // table if the byte count is unavailable, or implausible (rows but no bytes: a committer
        // that does not report file sizes), since an understated size invites a broadcast.
        val trustBytes = bytesWritten > 0 || (bytesWritten == 0 && delta.rowCount == 0)
        val size = if (trustBytes) bytesWritten else currentTableSize(sparkSession, table)
        Keep(delta, size)

      case CadenceWriteOp.Append if bytesWritten < 0 =>
        Decline("bytes written by this write are unknown")

      case CadenceWriteOp.Append =>
        val sizeAfter = currentTableSize(sparkSession, table)
        val sizeBefore = sizeAfter - bytesWritten
        val readStartNs = System.nanoTime()
        val stored = store.read(entry.tableId)
        logInfo(s"Cadence: read stored base for ${table.identifier} in " +
          s"${elapsedMs(readStartNs)} ms")
        val base = stored.filter { b =>
          b.tableCreateTime == table.createTime && b.tableLocation == locationOf(table) &&
            b.totalSizeAfter == sizeBefore &&
            // Sketches built with another hash spec cannot be unioned with this write's.
            b.sketchSpec == CadenceColumnStatsAccumulator.SketchSpec
        }
        base match {
          case Some(b) =>
            val lgK = sparkSession.sessionState.conf.cadenceStatsNdvLgK
            val mergeStartNs = System.nanoTime()
            val merged = CadenceStatsMerger.merge(Some(b), delta, entry.writeOp, table.schema, lgK)
            logInfo(s"Cadence: merged onto base for ${table.identifier} in " +
              s"${elapsedMs(mergeStartNs)} ms")
            Keep(merged, sizeAfter)
          case None if sizeBefore == 0 =>
            // The table held no data before this append, so the delta is the whole table.
            Keep(delta, sizeAfter)
          case None =>
            Decline(s"first contact or untracked change: $sizeBefore bytes were already in " +
              "the table with no matching Cadence base")
        }

      case CadenceWriteOp.OverwritePartial =>
        // No tracker is built for this case (see buildWriteJobStatsTracker); defensive only.
        Decline("partition overwrite")
    }
  }

  private def locationOf(table: CatalogTable): String =
    table.storage.locationUri.map(_.toString).getOrElse("")

  /**
   * The table's current size on storage, in bytes, counting the same files `ANALYZE` would
   * (hidden and staging paths excluded).
   *
   * Partitioned tables whose partitions are not tracked in the catalog (datasource tables created
   * with `spark.sql.hive.manageFilesourcePartitions=false`) are measured from the table root,
   * because `listPartitions` returns nothing for them.
   *
   * This is a full listing of the table, the same one stock Spark runs when
   * `spark.sql.statistics.size.autoUpdate.enabled` is on, so its cost grows with the number of
   * partitions. M1 replaces it with per-partition tokens. The time is logged so the overhead
   * benchmark can attribute it.
   */
  private def currentTableSize(sparkSession: SparkSession, table: CatalogTable): Long = {
    val startNs = System.nanoTime()
    val size = if (table.partitionColumnNames.nonEmpty && !table.tracksPartitionsInCatalog) {
      CommandUtils.calculateSingleLocationSize(
        sparkSession.sessionState, table.identifier, table.storage.locationUri)
    } else {
      CommandUtils.calculateTotalSize(sparkSession, table)._1.toLong
    }
    logInfo(s"Cadence: measured ${table.identifier} at $size bytes in " +
      s"${(System.nanoTime() - startNs) / 1000000} ms")
    size
  }

  private def elapsedMs(startNs: Long): Long = (System.nanoTime() - startNs) / 1000000

  /**
   * Drops the stored statistics for a table, so that no later write merges onto a base that no
   * longer describes it. The catalog side is left to the caller's default behavior.
   */
  private def invalidate(sparkSession: SparkSession, table: CatalogTable, why: String): Unit = {
    try {
      val conf = sparkSession.sessionState.conf
      new CadenceStatsStore(conf.cadenceStatsStoreRoot, sparkSession.sessionState.newHadoopConf())
        .delete(CadenceTableId.of(table))
    } catch {
      case NonFatal(e) =>
        logWarning(s"Cadence: failed to invalidate stored stats for ${table.identifier} " +
          s"after a $why", e)
    }
  }

  /**
   * Mirrors scalar statistics into the catalog (design 8.5), which is what makes
   * `LogicalRelation.computeStats` / `HiveTableRelation.computeStats` serve them with no read-path
   * changes. NDV sketches never leave the sidecar; only the point estimate does.
   *
   * `sizeInBytes` is the table's measured size after this write, never a carried-forward value.
   *
   * Goes to the external catalog directly: `table` was just read from the catalog, so the
   * session catalog's database and table existence checks would only add metastore round trips
   * to every write. The relation cache is refreshed by [[updateTableStatsAfterWrite]].
   */
  private[cadence] def mirrorToCatalog(
      sparkSession: SparkSession,
      table: CatalogTable,
      stats: CadenceTableStats): Unit = {
    val colStats = stats.columns.flatMap { case (name, cs) =>
      table.schema.find(_.name == name).map(f => name -> toCatalogColumnStat(f.dataType, cs))
    }
    val columnGroupNdv = stats.columnGroups.map { case (key, g) =>
      CadenceColumnGroups.columns(key) -> BigInt(math.min(g.ndv, stats.rowCount))
    }
    val catalogStats = CatalogStatistics(
      sizeInBytes = BigInt(math.max(stats.totalSizeAfter, 0L)),
      rowCount = Some(BigInt(stats.rowCount)),
      colStats = colStats,
      columnGroupNdv = columnGroupNdv)
    val catalog = sparkSession.sessionState.catalog
    val db = table.identifier.database.getOrElse(catalog.getCurrentDatabase)
    // The table was just measured, so the metastore need not recompute its basic statistics.
    ExternalCatalogUtils.withoutMetastoreStatsUpdate {
      catalog.externalCatalog.alterTableStats(db, table.identifier.table, Some(catalogStats))
    }
  }

  /**
   * Converts Cadence column stats to what `ANALYZE TABLE ... FOR ALL COLUMNS` would have written
   * (`CommandUtils.statExprs`), because CBO sizes rows from `avgLen`:
   *  - fixed-width columns report `avgLen = maxLen = dataType.defaultSize`;
   *  - variable-width columns report the rounded-up average length, falling back to
   *    `defaultSize` when no non-null value was seen;
   *  - NDV is capped at the number of non-null values.
   */
  private[cadence] def toCatalogColumnStat(
      dataType: DataType,
      cs: CadenceColumnStats): CatalogColumnStat = {
    val (avgLen, maxLen) = dataType match {
      case _: StringType | BinaryType if cs.nonNullCount > 0 =>
        (math.ceil(cs.avgLen).toLong, cs.maxLen)
      case _ =>
        (dataType.defaultSize.toLong, dataType.defaultSize.toLong)
    }
    CatalogColumnStat(
      distinctCount = Some(BigInt(math.min(cs.ndv, cs.nonNullCount))),
      min = cs.min,
      max = cs.max,
      nullCount = Some(BigInt(cs.nullCount)),
      avgLen = Some(avgLen),
      maxLen = Some(maxLen))
  }
}
