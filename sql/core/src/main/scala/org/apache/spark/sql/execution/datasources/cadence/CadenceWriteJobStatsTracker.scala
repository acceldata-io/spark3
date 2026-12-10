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

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.JoinedRow
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.datasources.{WriteJobStatsTracker, WriteTaskStats, WriteTaskStatsTracker}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.StructType

/** Per-task result: the accumulator's output, made [[Serializable]]
 * for the executor -> driver hop. */
case class CadenceWriteTaskStats(
    rowCount: Long,
    columns: Map[String, CadenceColumnStats],
    columnGroups: Map[String, CadenceGroupStats] = Map.empty,
    // Set when the task's statistics collection failed; the task's write is unaffected.
    failure: Option[String] = None) extends WriteTaskStats

/**
 * What a write knows about the table's partition columns, for exact partition-column statistics
 * (design v2 section 7.1, POC defect 5).
 *
 * @param dynamicSchema the partition columns the writer splits rows by, in the order of the
 *                      values `newPartition` receives.
 * @param staticSchema  partition columns whose value is fixed for the whole write and never
 *                      reaches the writer (Hive `INSERT ... PARTITION (p = 'v')`).
 * @param staticValues  their values, as Catalyst values (null for the null partition).
 */
case class CadencePartitionColumns(
    dynamicSchema: StructType,
    staticSchema: StructType,
    staticValues: InternalRow) {
  def schema: StructType = StructType(dynamicSchema ++ staticSchema)
}

object CadencePartitionColumns {
  val None: CadencePartitionColumns =
    CadencePartitionColumns(new StructType(), new StructType(), InternalRow.empty)
}

/**
 * V1 adapter over [[CadenceColumnStatsAccumulator]] (design D1). Statistics are table-level:
 * every row seen by a task contributes to the same accumulator.
 *
 * Partition columns are not in the rows the tracker sees (the writer strips them, design 5.3),
 * but their statistics are exact and nearly free: count rows per partition, then fold each
 * partition's value in once, weighted by its row count, at the end of the task. Rows are
 * attributed to partitions by output file, not by "the last `newPartition`":
 * `DynamicPartitionDataConcurrentWriter` calls `newPartition` only the first time it sees a
 * partition and then interleaves rows across open files. Every new file is opened right after
 * `newPartition` for a new partition, or in the directory of a partition already seen (a
 * concurrent writer returning to it, or `maxRecordsPerFile` rolling over), so a file's directory
 * identifies its partition. If any row cannot be attributed, partition-column statistics are left
 * out for this task rather than guessed.
 */
class CadenceWriteTaskStatsTracker(
    dataSchema: StructType,
    trackedOrdinals: Array[Int],
    lgK: Int,
    partitionColumns: CadencePartitionColumns = CadencePartitionColumns.None,
    columnGroups: Seq[CadenceColumnGroup] = Nil,
    maxSketchBytes: Long = Long.MaxValue)
  extends WriteTaskStatsTracker {

  private val accumulator = new CadenceColumnStatsAccumulator(dataSchema, trackedOrdinals, lgK)

  // Column groups index data columns ++ dynamic ++ static partition columns. Groups that use a
  // partition column see the row joined with its partition's values.
  private val groupUpdaters = columnGroups.map(g =>
    new CadenceGroupUpdater(StructType(dataSchema ++ partitionColumns.schema), g, lgK)).toArray
  private val groupsNeedPartitionValues =
    columnGroups.exists(_.ordinals.exists(_ >= dataSchema.length))
  private val rowWithPartition = new JoinedRow()
  private val partitionValues = new JoinedRow()
  private var groupsLost = false

  private final class PartitionRows(val values: InternalRow) {
    var rows = 0L
  }

  private val dynamic = partitionColumns.dynamicSchema.nonEmpty
  private val partitions = mutable.ArrayBuffer[PartitionRows]()
  private val partitionByDir = mutable.HashMap[String, PartitionRows]()
  private val partitionByFile = mutable.HashMap[String, PartitionRows]()
  private var pending: PartitionRows = _
  private var lastFile: String = _
  private var lastPartition: PartitionRows = _
  private var attributionLost = false

  // Statistics must never fail the task's write: the first exception stops collection, and the
  // task reports the failure instead of statistics.
  private var failure: Throwable = _

  private def guarded(f: => Unit): Unit = if (failure == null) {
    try f catch { case NonFatal(e) => failure = e }
  }

  override def newPartition(partitionValues: InternalRow): Unit =
    guarded(onNewPartition(partitionValues))

  override def newFile(filePath: String): Unit = guarded(onNewFile(filePath))

  override def closeFile(filePath: String): Unit = guarded(onCloseFile(filePath))

  override def newRow(filePath: String, row: InternalRow): Unit = if (failure == null) {
    // Inlined rather than `guarded`: this runs for every row.
    try onNewRow(filePath, row) catch { case NonFatal(e) => failure = e }
  }

  private def onNewPartition(partitionValues: InternalRow): Unit = if (dynamic) {
    // The same partition can be reported again (the concurrent writer after it falls back to
    // sorting). A second entry for it is harmless: counts add up and sketches/min/max are
    // idempotent.
    pending = new PartitionRows(partitionValues.copy())
    partitions += pending
  }

  private def onNewFile(filePath: String): Unit = if (dynamic) {
    val dir = filePath.substring(0, math.max(filePath.lastIndexOf('/'), 0))
    if (pending != null) {
      partitionByDir(dir) = pending
      pending = null
    }
    partitionByDir.get(dir) match {
      case Some(p) => partitionByFile(filePath) = p
      case None => attributionLost = true
    }
  }

  private def onCloseFile(filePath: String): Unit = if (dynamic) {
    partitionByFile.remove(filePath)
    if (filePath == lastFile) {
      lastFile = null
      lastPartition = null
    }
  }

  private def onNewRow(filePath: String, row: InternalRow): Unit = {
    accumulator.update(row)
    if (dynamic) {
      // Writers pass the same path String for every row of a file, so this is a reference check.
      if (filePath ne lastFile) {
        lastFile = filePath
        lastPartition = partitionByFile.getOrElse(filePath, null)
      }
      if (lastPartition != null) lastPartition.rows += 1 else attributionLost = true
    }
    if (groupUpdaters.nonEmpty) updateGroups(row)
  }

  private def updateGroups(row: InternalRow): Unit = {
    val input = if (!groupsNeedPartitionValues) {
      row
    } else if (dynamic && lastPartition == null) {
      null
    } else {
      val dynamicValues = if (dynamic) lastPartition.values else InternalRow.empty
      rowWithPartition(row, partitionValues(dynamicValues, partitionColumns.staticValues))
    }
    if (input == null) {
      groupsLost = true
    } else {
      var i = 0
      while (i < groupUpdaters.length) {
        groupUpdaters(i).update(input)
        i += 1
      }
    }
  }

  override def getFinalStats(taskCommitTime: Long): WriteTaskStats = {
    if (failure == null) {
      try {
        return finalStats()
      } catch {
        case NonFatal(e) => failure = e
      }
    }
    CadenceWriteTaskStats(0L, Map.empty, Map.empty, Some(failure.toString))
  }

  private def finalStats(): CadenceWriteTaskStats = {
    val groups = if (groupsLost) {
      Map.empty[String, CadenceGroupStats]
    } else {
      columnGroups.map(_.key).zip(groupUpdaters.map(_.result())).toMap
    }
    CadenceStatsMerger.fitSketchBudget(CadenceWriteTaskStats(
      accumulator.rowsSeen, accumulator.result() ++ partitionColumnStats(), groups),
      maxSketchBytes, lgK)
  }

  private def partitionColumnStats(): Map[String, CadenceColumnStats] = {
    val rowsSeen = accumulator.rowsSeen
    if (attributionLost || (dynamic && partitions.iterator.map(_.rows).sum != rowsSeen)) {
      Map.empty
    } else {
      val dynamicStats = partitionColumns.dynamicSchema.fields.zipWithIndex.collect {
        case (field, j) if CadenceColumnStatsAccumulator.isSupported(field.dataType) =>
          val u = CadenceColumnUpdater(field, lgK)
          partitions.foreach { p =>
            if (p.rows > 0) {
              if (p.values.isNullAt(j)) u.nullCount += p.rows else u.add(p.values, j, p.rows)
            }
          }
          field.name -> u.result()
      }
      val staticStats = partitionColumns.staticSchema.fields.zipWithIndex.collect {
        case (field, k) if CadenceColumnStatsAccumulator.isSupported(field.dataType) =>
          val u = CadenceColumnUpdater(field, lgK)
          val values = partitionColumns.staticValues
          if (rowsSeen > 0) {
            if (values.isNullAt(k)) u.nullCount += rowsSeen else u.add(values, k, rowsSeen)
          }
          field.name -> u.result()
      }
      (dynamicStats ++ staticStats).toMap
    }
  }
}

/**
 * Driver-side counterpart. Combines every task's [[CadenceWriteTaskStats]] (index-keyed by the
 * framework, so retry/speculation never double-counts - design 5.6) into one delta for this
 * write, and stages it for [[CadenceHooks]] to pick up at the real commit point (the insert
 * command's statistics update, design 5.5) rather than persisting anything here.
 */
class CadenceWriteJobStatsTracker(
    tableId: CadenceTableId,
    dataSchema: StructType,
    writeOp: CadenceWriteOp,
    trackedOrdinals: Array[Int],
    lgK: Int,
    partitionColumns: CadencePartitionColumns,
    // Driver-only: the command's `numOutputBytes` metric, which `BasicWriteJobStatsTracker`
    // fills in during its own `processStats`. FileFormatWriter calls `processStats` in tracker
    // order and the basic tracker is always first (see `DataWritingCommand.writeJobStatsTrackers`),
    // so it is final by the time ours runs. Transient: this object is also shipped to executors,
    // which only need `newTaskInstance`.
    @transient private val bytesWrittenMetric: SQLMetric,
    columnGroups: Seq[CadenceColumnGroup] = Nil,
    maxTaskSketchBytes: Long = Long.MaxValue)
  extends WriteJobStatsTracker with Logging {

  override def newTaskInstance(): WriteTaskStatsTracker =
    new CadenceWriteTaskStatsTracker(
      dataSchema, trackedOrdinals, lgK, partitionColumns, columnGroups, maxTaskSketchBytes)

  /**
   * Combines the tasks' statistics and stages them for the command's commit point. Runs inside
   * `FileFormatWriter`'s job-commit block, after the data is committed: an exception here would
   * abort a job whose files are already in place and fail a write that succeeded. So nothing
   * escapes; on any failure the write is staged as failed, and the commit point discards the
   * stored statistics and falls back to Spark's default behavior.
   */
  override def processStats(stats: Seq[WriteTaskStats], jobCommitTime: Long): Unit = {
    val executionId =
      Option(SparkContext.getOrCreate().getLocalProperty(SQLExecution.EXECUTION_ID_KEY))
    try {
      val delta = combine(stats)
      val bytesWritten = Option(bytesWrittenMetric).map(_.value).getOrElse(-1L)
      executionId.foreach { id =>
        CadenceWriteCoordinator.stage(id, tableId, writeOp, delta, bytesWritten)
      }
    } catch {
      case NonFatal(e) =>
        logWarning(s"Cadence: failed to combine statistics for $tableId; the write is not " +
          "affected, but its statistics are discarded", e)
        executionId.foreach { id =>
          CadenceWriteCoordinator.stageFailure(id, tableId, writeOp, s"statistics failed: $e")
        }
    }
  }

  private def combine(stats: Seq[WriteTaskStats]): CadenceTableStats = {
    val startNs = System.nanoTime()
    val now = System.currentTimeMillis()
    val taskStats = stats.map(_.asInstanceOf[CadenceWriteTaskStats])
    taskStats.flatMap(_.failure).headOption.foreach { f =>
      throw new IllegalStateException(s"a write task failed to collect statistics: $f")
    }
    val perTask = taskStats.map { t =>
      CadenceTableStats(t.rowCount, t.columns, now, writeOp.toString,
        columnGroups = t.columnGroups)
    }
    // A write that produced no rows is still a write: an empty INSERT OVERWRITE leaves an empty
    // table, which is an exact (zero-row) baseline, so stage it rather than skip it.
    val delta = if (perTask.isEmpty) {
      CadenceTableStats(0L, Map.empty, now, writeOp.toString)
    } else {
      // combineTables keeps only columns every task produced, so a task that lost partition
      // attribution drops the partition columns for the whole write.
      val schema = StructType(dataSchema ++ partitionColumns.schema)
      CadenceStatsMerger.combineAll(perTask, schema, lgK)
    }
    logInfo(s"Cadence: combined ${taskStats.size} task stats for $tableId " +
      s"(${delta.columns.size} columns, ${delta.columnGroups.size} column groups, " +
      s"${taskStats.map(_.columns.values.map(_.sketchBase64.length.toLong).sum).sum} sketch " +
      s"chars received) in ${(System.nanoTime() - startNs) / 1000000} ms")
    delta
  }
}
