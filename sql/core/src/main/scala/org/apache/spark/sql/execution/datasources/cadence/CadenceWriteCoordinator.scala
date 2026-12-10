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

import java.util.concurrent.ConcurrentHashMap

/**
 * What one write staged, waiting for the real commit point to pick it up. `failure` is set when
 * the statistics could not be computed; the commit then discards the stored statistics instead
 * of keeping a base the write has made stale.
 */
case class CadenceStagedStats(
    tableId: CadenceTableId,
    writeOp: CadenceWriteOp,
    stats: CadenceTableStats,
    bytesWritten: Long,
    failure: Option[String] = None)

/**
 * Driver-side holder bridging `WriteJobStatsTracker.processStats` (called right after the job
 * commits, design 5.5) and `CommandUtils.updateTableStats` (the actual, safe commit point for
 * both Hive and datasource tables). Keyed by execution id so a staged entry can only ever be
 * picked up by the command that produced it.
 *
 * Entries are removed as soon as they are taken, whether or not the take succeeds in committing
 * anything durable. A command that fails between staging and its commit point never takes its
 * entry; such entries are dropped once they are older than [[MaxAgeMs]], checked whenever a new
 * entry is staged, so they cannot accumulate in a long-running driver.
 */
object CadenceWriteCoordinator {
  /** Staged entries older than this were left by failed commands. */
  private[cadence] val MaxAgeMs: Long = 60L * 60 * 1000

  private case class Entry(stats: CadenceStagedStats, stagedAtMs: Long)

  private val staged = new ConcurrentHashMap[String, Entry]()

  def stage(executionId: String, tableId: CadenceTableId, writeOp: CadenceWriteOp,
      stats: CadenceTableStats, bytesWritten: Long): Unit = {
    put(executionId, CadenceStagedStats(tableId, writeOp, stats, bytesWritten))
  }

  private def put(executionId: String, entry: CadenceStagedStats): Unit = {
    val now = System.currentTimeMillis()
    staged.values().removeIf(e => now - e.stagedAtMs > MaxAgeMs)
    staged.put(executionId, Entry(entry, now))
  }

  /** Records that this write's statistics could not be computed. */
  def stageFailure(executionId: String, tableId: CadenceTableId, writeOp: CadenceWriteOp,
      reason: String): Unit = {
    put(executionId, CadenceStagedStats(tableId, writeOp,
      CadenceTableStats(0L, Map.empty, System.currentTimeMillis(), writeOp.toString), -1L,
      Some(reason)))
  }

  def take(executionId: String): Option[CadenceStagedStats] =
    Option(staged.remove(executionId)).map(_.stats)
}
