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

package org.apache.spark.sql.catalyst.optimizer.cascades

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, EqualTo, Expression}
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, JoinHint, LeafNode, LogicalPlan, Project}
import org.apache.spark.sql.internal.SQLConf

/**
 * Cost-based selective-dimension-key pushdown below an Aggregate, adapted from LakeSail's
 * `early_filter.propagate`.
 *
 * Consider:
 * {{{
 *   SELECT d.region, SUM(f.amount)
 *   FROM fact f JOIN dim d ON f.dim_id = d.id
 *   WHERE d.state = 'CA'
 *   GROUP BY d.region
 * }}}
 *
 * Rows of `f` whose `dim_id` is not among the filtered dimension's surviving keys contribute
 * nothing to the aggregate (they are dropped by the top Inner join with `d` anyway). So we may
 * semi-join `f` against the DEDUPLICATED surviving `d.id` set *before* the aggregate:
 * {{{
 *   SELECT d.region, SUM(f.amount)
 *   FROM (
 *     SELECT f.* FROM fact f
 *     LEFT SEMI JOIN (SELECT DISTINCT id FROM dim WHERE state='CA') k ON f.dim_id = k.id
 *   ) f
 *   JOIN dim d ON f.dim_id = d.id
 *   WHERE d.state = 'CA'
 *   GROUP BY d.region
 * }}}
 *
 * This is always semantically sound for an Inner/key-equality join: the semi-filtered fact
 * retains exactly the fact rows that can match the filtered dimension, and multiplicity of the
 * original join is untouched (the top Inner join is kept as-is). It is only APPLIED when the
 * reduction is cost-beneficial (a selective filtered dimension and a large fact), mirroring
 * Sail's `benefit` gate. This rule never decomposes the aggregates — it only pre-filters the fact.
 *
 * Default OFF (`spark.sql.cbo.cascades.earlyDimensionKeyPushdown`); experimental, not yet
 * regression-tested.
 */
object EarlyDimensionKeyPushdownRule extends Logging {

  /**
   * Attempts to push a deduplicated key semi-join of `dim` into the `fact` side of the Inner
   * equi-join feeding `agg`. Returns `Some(rewritten)` only when the pattern is exact and the
   * reduction is cost-beneficial; `None` otherwise (so callers keep the original plan).
   */
  def tryPushDown(agg: Aggregate, conf: SQLConf): Option[LogicalPlan] = {
    if (!conf.cascadesEarlyDimensionKeyPushdown) return None
    if (agg.groupingExpressions.isEmpty) return None

    // Unwrap a trivial pass-through Project above the join.
    val child = agg.child
    val joinOpt = child match {
      case j: Join => Some(j)
      case Project(list, j: Join) if list.forall(_.isInstanceOf[Attribute]) => Some(j)
      case _ => None
    }

    joinOpt match {
      case Some(j @ ExtractEquiJoinKeys(
            Inner, leftKeys, rightKeys, None, _, left, right, JoinHint.NONE))
          if leftKeys.nonEmpty && rightKeys.length == leftKeys.length &&
            leftKeys.forall(_.isInstanceOf[Attribute]) &&
            rightKeys.forall(_.isInstanceOf[Attribute]) =>
        val dimSide = if (isSingleFilteredLeaf(right)) {
          right
        } else if (isSingleFilteredLeaf(left)) {
          left
        } else {
          return None
        }
        val factSide = if (dimSide eq right) left else right
        // Composite keys supported: the dedup set is over ALL dimension keys so multi-column
        // fact keys (e.g. q23a `(cs_item_sk, cs_order_number)`) reduce correctly.
        val (factKeys, dimKeys) =
          if (dimSide eq right) (leftKeys, rightKeys) else (rightKeys, leftKeys)
        val factKeyAttrs = factKeys.map(_.asInstanceOf[Attribute])
        val dimKeyAttrs = dimKeys.map(_.asInstanceOf[Attribute])

        // Strip Project/Filter to find the underlying leaf for size checks (rewrite keeps them).
        val filteredDim = dimSide
        if (!isBeneficial(factSide, filteredDim, dimKeyAttrs.head, conf)) return None

        // dedupDim = SELECT DISTINCT dimKeys FROM filteredDim.
        val dedupDim = Aggregate(
          groupingExpressions = dimKeyAttrs.toSeq,
          aggregateExpressions = dimKeyAttrs.toSeq,
          child = filteredDim)

        // factSemi = fact LEFT SEMI JOIN dedupDim ON factKeys = dimKeys (AND of the equalities).
        val semiCond = Some(
          factKeyAttrs.zip(dimKeyAttrs)
            .map { case (f, d) => EqualTo(f, d): Expression }
            .reduce(And))
        val factSemi =
          Join(factSide, dedupDim, org.apache.spark.sql.catalyst.plans.LeftSemi,
            semiCond, JoinHint.NONE)

        // Rebuild the top Inner join with the reduced fact, preserving the original condition.
        val newJoin = if (dimSide eq right) {
          j.copy(left = factSemi, right = right)
        } else {
          j.copy(left = left, right = factSemi)
        }
        val newChild = child match {
          case p: Project => p.copy(child = newJoin)
          case _ => newJoin
        }
        Some(agg.copy(child = newChild))

      case _ => None
    }
  }

  /**
   * True when `plan` is a single leaf, or a single leaf under one level of Filter/Project, i.e. a
   * self-contained dimension that DPHyp would treat as one relation. This is what makes the
   * deduped-key set cheaply derivable and semantically atomic.
   */
  private def isSingleFilteredLeaf(plan: LogicalPlan): Boolean = plan match {
    case _: LeafNode => true
    case Filter(_, child: LeafNode) => true
    case Project(_, child: LeafNode) => true
    case _ => false
  }

  /**
   * Sail's benefit gate: the dedup semi-join is only worth inserting when (a) the filtered
   * dimension is actually selective (its surviving row count — an upper bound on distinct keys —
   * is below half its base) and (b) the fact is much larger than the key set it would be reduced
   * to. When either side lacks row-count stats the rule declines rather than speculate.
   */
  private def isBeneficial(
      fact: LogicalPlan,
      filteredDim: LogicalPlan,
      dimKey: Attribute,
      conf: SQLConf): Boolean = {
    val factRows = fact.stats.rowCount
    val dimRows = filteredDim.stats.rowCount
    val baseDimRows = dimBaseRows(filteredDim)
    if (factRows.isEmpty || dimRows.isEmpty || baseDimRows.isEmpty) return false
    val f = math.max(1.0, factRows.get.toDouble)
    val d = math.max(1.0, dimRows.get.toDouble)
    val base = math.max(1.0, baseDimRows.get.toDouble)
    // The surviving-key set is at most `d`. Reduction is real when the dim filter keeps < half
    // of the dimension and the fact is >= 4x the surviving keys.
    d <= base * 0.5 && f >= 4.0 * d && f >= 100_000L.toDouble
  }

  /** Row count of the base leaf beneath any single Filter/Project on the filtered dimension. */
  private def dimBaseRows(plan: LogicalPlan): Option[BigInt] = plan match {
    case _: LeafNode => plan.stats.rowCount
    case Filter(_, child: LeafNode) => child.stats.rowCount
    case Project(_, child: LeafNode) => child.stats.rowCount
    case _ => None
  }
}