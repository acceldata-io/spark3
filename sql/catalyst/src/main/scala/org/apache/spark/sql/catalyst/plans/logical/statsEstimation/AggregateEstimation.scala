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

package org.apache.spark.sql.catalyst.plans.logical.statsEstimation

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap, AttributeSet}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Statistics}
import org.apache.spark.sql.internal.SQLConf


object AggregateEstimation {
  import EstimationUtils._

  /**
   * (POC) Output rows from a column group: a base relation under the aggregate has a column
   * group whose attributes are all grouping columns. The group's joint NDV, measured on the
   * whole relation, is scaled to the aggregate input's row count with sampling scaling, then
   * multiplied by the NDVs of the other grouping columns. With several matching groups the
   * largest wins. The caller takes the minimum with the per-column product, so this never
   * raises the estimate.
   */
  private def columnGroupRows(agg: Aggregate, childStats: Statistics): Option[BigInt] = {
    val grouping = agg.groupingExpressions.map(_.asInstanceOf[Attribute])
    val groupingSet = AttributeSet(grouping)
    val candidates: Seq[(AttributeSet, BigInt, Option[BigInt])] =
      agg.child.collectLeaves().flatMap { leaf =>
        val leafRows = leaf.stats.rowCount
        leaf.stats.columnGroupNdv.collect {
          case (g, ndv) if g.size >= 2 && g.subsetOf(groupingSet) => (g, ndv, leafRows)
        }
      }
    if (candidates.isEmpty) {
      None
    } else {
      val (group, ndv, leafRows) = candidates.maxBy(_._1.size)
      val inputRows = childStats.rowCount.get
      val scaled = leafRows.map(n => scaleNdvBySampling(n, inputRows, ndv)).getOrElse(ndv)
      // Column groups skip rows with a null in the group; nulls add at most one group.
      val groupHasNull = grouping.filter(group.contains).exists { a =>
        childStats.attributeStats(a).nullCount.exists(_ > 0)
      }
      val withNull = if (groupHasNull) scaled + 1 else scaled
      val extra = grouping.filterNot(group.contains).map { a =>
        val s = childStats.attributeStats(a)
        s.distinctCount.get + (if (s.nullCount.get > 0) 1 else 0)
      }.foldLeft(BigInt(1))(_ * _)
      Some(withNull * extra)
    }
  }

  /**
   * Estimate the number of output rows based on column stats of group-by columns, and propagate
   * column stats for aggregate expressions.
   */
  def estimate(agg: Aggregate): Option[Statistics] = {
    val childStats = agg.child.stats
    // Check if we have column stats for all group-by columns.
    val colStatsExist = agg.groupingExpressions.forall { e =>
      e.isInstanceOf[Attribute] &&
        childStats.attributeStats.get(e.asInstanceOf[Attribute]).exists(_.hasCountStats)
    }
    if (rowCountsExist(agg.child) && colStatsExist) {
      // Multiply distinct counts of group-by columns. This is an upper bound, which assumes
      // the data contains all combinations of distinct values of group-by columns.
      var outputRows: BigInt = agg.groupingExpressions.foldLeft(BigInt(1))(
        (res, expr) => {
          val columnStat = childStats.attributeStats(expr.asInstanceOf[Attribute])
          val distinctCount = columnStat.distinctCount.get
          val distinctValue: BigInt = if (columnStat.nullCount.get > 0) {
            distinctCount + 1
          } else {
            distinctCount
          }
          res * distinctValue
        })
      if (agg.groupingExpressions.size >= 2 && SQLConf.get.cboAggColumnGroupNdvEnabled) {
        columnGroupRows(agg, childStats).foreach(r => outputRows = outputRows.min(r))
      }

      outputRows = if (agg.groupingExpressions.isEmpty) {
        // If there's no group-by columns, the output is a single row containing values of aggregate
        // functions: aggregated results for non-empty input or initial values for empty input.
        1
      } else {
        // Here we set another upper bound for the number of output rows: it must not be larger than
        // child's number of rows.
        outputRows.min(childStats.rowCount.get)
      }

      val aliasStats = EstimationUtils.getAliasStats(
        agg.expressions, childStats.attributeStats, outputRows)

      val outputAttrStats = getOutputMap(
        AttributeMap(childStats.attributeStats.toSeq ++ aliasStats), agg.output)
      Some(Statistics(
        sizeInBytes = getOutputSize(agg.output, outputRows, outputAttrStats),
        rowCount = Some(outputRows),
        attributeStats = outputAttrStats))
    } else {
      None
    }
  }
}
