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

package org.apache.spark.sql.catalyst.optimizer

import org.apache.spark.sql.catalyst.expressions.RowOrdering
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.LeftSingle
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.internal.SQLConf

/**
 * (POC) Critical-path check for broadcast hash joins.
 *
 * A broadcast's build side must be fully computed before the probe pipeline starts. When the
 * build side is itself expensive (an aggregate, window or join over large scans), the build's
 * scans and the probe's scans run one after the other. A shuffled join runs both sides' scans
 * concurrently, at the price of shuffling both join inputs. Spark's size-only broadcast rule
 * ignores this, so with CBO, which estimates aggregate outputs as small, it broadcasts
 * aggregates over fact tables and serializes two fact scans (TPC-DS q1, q2, q58, q83 at SF100).
 *
 * In row units, with B = scan rows under the build side and P = scan rows of the probe side
 * that wait for the broadcast:
 *   broadcast  ~ B + P
 *   shuffled   ~ max(B, P) + w * (rows(build) + rows(probe))
 * so the broadcast is rejected when min(B, P) > w * (rows(build) + rows(probe)).
 *
 * Which probe scans wait: without AQE, none of the probe side starts until the broadcast is
 * built (the probe stage's RDD is only created after the build completes), so all of it waits.
 * With AQE, probe work behind its own exchange (below an aggregate, window or shuffled join) is
 * a separate query stage that runs concurrently with the broadcast; only scans pipelined into
 * the join's stage wait.
 */
object BroadcastBuildCost extends JoinSelectionHelper {

  /**
   * True if broadcasting `join`'s left (`buildLeft`) or right side is estimated slower than a
   * shuffled join. Only rejects when the join can be planned as a sort-merge join instead;
   * otherwise the alternative to the broadcast hash join would be a nested-loop join.
   */
  def rejectBroadcast(join: Join, buildLeft: Boolean, conf: SQLConf): Boolean = {
    if (!conf.cboEnabled || !conf.cboBroadcastBuildCostEnabled) return false
    val canSortMerge = join match {
      case ExtractEquiJoinKeys(joinType, leftKeys, _, _, _, _, _, _) =>
        joinType != LeftSingle && RowOrdering.isOrderable(leftKeys)
      case _ => false
    }
    canSortMerge && (if (buildLeft) {
      rejectBroadcast(join.left, join.right, conf)
    } else {
      rejectBroadcast(join.right, join.left, conf)
    })
  }

  /** True if broadcasting `build` against `probe` is estimated slower than a shuffled join. */
  def rejectBroadcast(build: LogicalPlan, probe: LogicalPlan, conf: SQLConf): Boolean = {
    if (!conf.cboEnabled || !conf.cboBroadcastBuildCostEnabled || build.stats.isRuntime ||
        !hasShuffleBoundary(build)) {
      return false
    }
    val decision = for {
      b <- scanRows(build, pipelinedOnly = false, conf)
      p <- scanRows(probe, pipelinedOnly = conf.adaptiveExecutionEnabled, conf)
      buildRows <- build.stats.rowCount
      probeRows <- probe.stats.rowCount
    } yield {
      val serialized = b.min(p)
      serialized >= conf.cboBroadcastBuildCostMinRows &&
        BigDecimal(serialized) >
          BigDecimal(conf.cboBroadcastBuildCostShuffleWeight) * BigDecimal(buildRows + probeRows)
    }
    val reject = decision.getOrElse(false)
    if (reject) {
      logDebug(s"Broadcast rejected by build cost: build rows=${build.stats.rowCount}, " +
        s"probe rows=${probe.stats.rowCount}")
    }
    reject
  }

  private def hasShuffleBoundary(plan: LogicalPlan): Boolean = plan.exists {
    case _: Aggregate | _: Window | _: Join | _: Distinct => true
    case _ => false
  }

  private def isQueryStage(plan: LogicalPlan): Boolean = plan.nodeName == "LogicalQueryStage"

  /** Scan rows: rows produced by each scan after the filters and projections right above it. */
  private def scanRows(
      plan: LogicalPlan,
      pipelinedOnly: Boolean,
      conf: SQLConf): Option[BigInt] = plan match {
    // An AQE query stage is already running or done: it costs nothing more.
    case p if isQueryStage(p) || p.stats.isRuntime => Some(BigInt(0))
    case p if isScanChain(p) => p.stats.rowCount
    case _: Aggregate | _: Window | _: Distinct if pipelinedOnly => Some(BigInt(0))
    case j: Join if pipelinedOnly =>
      // The broadcast child of a join runs as its own stage; a shuffled join's inputs sit behind
      // exchanges. Only the streamed side of a broadcast join stays in the pipeline.
      val left = canBroadcastBySize(j.left, conf)
      val right = canBroadcastBySize(j.right, conf)
      if (right && (!left || j.right.stats.sizeInBytes <= j.left.stats.sizeInBytes)) {
        scanRows(j.left, pipelinedOnly, conf)
      } else if (left) {
        scanRows(j.right, pipelinedOnly, conf)
      } else {
        Some(BigInt(0))
      }
    case _: LeafNode => plan.stats.rowCount
    case other =>
      other.children.foldLeft(Option(BigInt(0))) { (acc, c) =>
        for (a <- acc; r <- scanRows(c, pipelinedOnly, conf)) yield a + r
      }
  }

  private def isScanChain(plan: LogicalPlan): Boolean = plan match {
    case _: LeafNode => !isQueryStage(plan)
    case f: Filter => isScanChain(f.child)
    case p: Project => isScanChain(p.child)
    case _ => false
  }
}
