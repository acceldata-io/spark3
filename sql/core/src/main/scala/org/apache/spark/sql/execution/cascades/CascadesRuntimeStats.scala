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

package org.apache.spark.sql.execution.cascades

import java.util.concurrent.ConcurrentHashMap

import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, Literal, PredicateHelper}
import org.apache.spark.sql.catalyst.optimizer.cascades.CascadesObservedStats
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.TreePattern
import org.apache.spark.sql.connector.read.SupportsReportStatistics
import org.apache.spark.sql.execution.adaptive.QueryStageExec
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.internal.SQLConf

/**
 * Driver-local history of AQE stage output (row count and bytes), keyed by a logical shape.
 *
 * The shape names tables, filters, and join keys, and ignores expression ids. A scan key also
 * includes a data version: Parquet file size, Hive stats plus partition spec, or the Iceberg
 * table version and snapshot. A new version does not reuse the old count. Plans that contain
 * LIMIT are not stored, so a one-row probe cannot overwrite the card for the real query.
 *
 * Cascades reads the values through [[CascadesObservedStats]] on the next compile.
 */
object CascadesRuntimeStats extends PredicateHelper with Logging {

  private val MaxSamples = 8

  private val store = new ConcurrentHashMap[String, Samples]()

  /** Registers the applier with Catalyst. Idempotent. */
  def ensureInstalled(): Unit = {
    CascadesObservedStats.install(applyObserved)
  }

  ensureInstalled()

  /**
   * Records the output of a materialized AQE stage. Failures are ignored so a stats bookkeeping
   * error cannot fail the query.
   */
  def recordStage(stage: QueryStageExec): Unit = {
    try {
      if (!enabled) {
        return
      }
      stage.logicalLink.foreach { logical =>
        record(logical, stage.getRuntimeStatistics)
      }
    } catch {
      case NonFatal(e) =>
        logDebug(s"Cascades skipped runtime stats: ${e.getMessage}")
    }
  }

  /** Stores `stats` for `plan` when the shape is eligible. Visible to tests. */
  private[sql] def record(plan: LogicalPlan, stats: Statistics): Unit = {
    if (!enabled || plan.containsPattern(TreePattern.LIMIT)) {
      return
    }
    val rows = stats.rowCount match {
      case Some(rowCount) if rowCount >= 0 && rowCount.isValidLong => rowCount.toLong
      case _ => return
    }
    if (!stats.sizeInBytes.isValidLong || stats.sizeInBytes < 0) {
      return
    }
    val bytes = stats.sizeInBytes.toLong
    // Statistics.DUMMY uses Long.MaxValue and must not become a real size.
    if (bytes == Long.MaxValue) {
      return
    }
    val key = signature(plan)
    store.computeIfAbsent(key, _ => new Samples()).add(rows, math.max(1L, bytes))
    logDebug(s"Cascades recorded runtime stats $key rows=$rows bytes=$bytes")
  }

  /** Tags operators in `plan` whose shape was observed on an earlier query. */
  private[sql] def applyObserved(plan: LogicalPlan): Unit = {
    if (!enabled) {
      return
    }
    var tagged = false
    plan.foreach { node =>
      if (!node.containsPattern(TreePattern.LIMIT)) {
        val samples = store.get(signature(node))
        if (samples != null) {
          node.setTagValue(CascadesObservedStats.TAG, samples.toStats)
          tagged = true
        }
      }
    }
    if (tagged) {
      plan.invalidateStatsCache()
    }
  }

  private[sql] def clear(): Unit = store.clear()

  private[sql] def numEntries: Int = store.size()

  private[sql] def signatureOf(plan: LogicalPlan): String = signature(plan)

  private def enabled: Boolean = {
    val conf = SQLConf.get
    conf.cascadesOptimizerEnabled && conf.cascadesRuntimeStatsEnabled
  }

  /**
   * Cardinality-preserving wrappers share the child's key, so a project or sort is recorded
   * as the filter or join that actually produced the rows.
   */
  private def signature(plan: LogicalPlan): String = plan match {
    case s: SubqueryAlias => signature(s.child)
    case p: Project => signature(p.child)
    case s: Sort => signature(s.child)
    case r: RepartitionOperation => signature(r.child)
    case stage: LogicalQueryStage => signature(stage.logicalPlan)
    case f: Filter =>
      s"Filter(${predSig(f.condition)})[${signature(f.child)}]"
    case j: Join =>
      val cond = j.condition.map(predSig).getOrElse("")
      s"Join(${j.joinType.sql},$cond)[${signature(j.left)}|${signature(j.right)}]"
    case a: Aggregate =>
      val groups = a.groupingExpressions.map(exprSig).sorted.mkString(",")
      s"Agg($groups)[${signature(a.child)}]"
    case other => leafSignature(other)
  }

  private def leafSignature(plan: LogicalPlan): String = plan match {
    case relation: LogicalRelation =>
      val name = relation.catalogTable.map(_.identifier.unquotedString).getOrElse {
        relation.relation match {
          case hadoop: HadoopFsRelation =>
            hadoop.location.rootPaths.map(_.toString).sorted.mkString(",")
          case other => other.toString
        }
      }
      s"scan:$name#${relation.relation.sizeInBytes}"

    case hive: HiveTableRelation =>
      val name = hive.tableMeta.identifier.unquotedString
      val parts = hive.prunedPartitions.map { partitions =>
        partitions.map { part =>
          part.spec.toSeq.sortBy(_._1).map { case (k, v) => s"$k=$v" }.mkString(",")
        }.sorted.mkString(";")
      }.getOrElse("*")
      val version = hive.tableMeta.stats.map { stats =>
        s"${stats.sizeInBytes}:${stats.rowCount.getOrElse(-1)}"
      }.orElse(hive.tableStats.map(stats => s"${stats.sizeInBytes}")).getOrElse("0")
      s"hive:$name#$parts#$version"

    case v2: DataSourceV2ScanRelation =>
      val name = v2.relation.name
      val travel = v2.relation.timeTravelSpec.map(_.toString).getOrElse("")
      val version = Option(v2.relation.table.version()).getOrElse("")
      val reported = v2.scan match {
        case reporter: SupportsReportStatistics =>
          val stats = reporter.estimateStatistics()
          val size = if (stats.sizeInBytes().isPresent) stats.sizeInBytes().getAsLong else -1L
          val rows = if (stats.numRows().isPresent) stats.numRows().getAsLong else -1L
          s"$size:$rows"
        case _ =>
          "na"
      }
      s"v2:$name#$travel#$version#$reported"

    case leaf: LeafNode =>
      val cols = leaf.output.map(attrName).mkString(",")
      s"leaf:${leaf.nodeName}:$cols"

    case other =>
      val children = other.children.map(signature).mkString("|")
      s"${other.nodeName}($children)"
  }

  private def predSig(expression: Expression): String = {
    splitConjunctivePredicates(expression).map(exprSig).sorted.mkString(" AND ")
  }

  private def exprSig(expression: Expression): String = expression match {
    case attribute: Attribute => attrName(attribute)
    case literal: Literal => "lit:" + String.valueOf(literal.value)
    case other =>
      other.nodeName + other.children.map(exprSig).mkString("(", ",", ")")
  }

  private def attrName(attribute: Attribute): String = {
    val qualifier = attribute.qualifier.map(_.toLowerCase(java.util.Locale.ROOT)).mkString(".")
    val name = attribute.name.toLowerCase(java.util.Locale.ROOT)
    if (qualifier.isEmpty) name else s"$qualifier.$name"
  }

  private def median(values: Seq[Long]): Long = {
    val sorted = values.sorted
    sorted(sorted.length / 2)
  }

  private final class Samples {
    private val rows = new ArrayBuffer[Long]
    private val bytes = new ArrayBuffer[Long]

    def add(rowCount: Long, sizeInBytes: Long): Unit = synchronized {
      if (rows.size == MaxSamples) {
        rows.remove(0)
        bytes.remove(0)
      }
      rows += rowCount
      bytes += sizeInBytes
    }

    def toStats: Statistics = synchronized {
      Statistics(
        sizeInBytes = median(bytes.toSeq),
        rowCount = Some(median(rows.toSeq)),
        isRuntime = true)
    }
  }
}
