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

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, JoinHint, LogicalPlan, Project}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/**
 * Cost-based Eager Aggregation (Partial Aggregation Pushdown below Join), inspired by
 * Apache Doris Nereids' `EagerCount` / `EagerSplit` rules and Yan & Larson (1995).
 *
 * Example transformation:
 * {{{
 *   SELECT d.region, SUM(f.amount), COUNT(f.id)
 *   FROM fact f JOIN dim d ON f.dim_id = d.id
 *   GROUP BY d.region
 * }}}
 * is transformed to:
 * {{{
 *   SELECT d.region, SUM(partial_sum), COALESCE(SUM(partial_cnt), 0L)
 *   FROM (
 *     SELECT f.dim_id, SUM(f.amount) AS partial_sum, COUNT(f.id) AS partial_cnt
 *     FROM fact f
 *     GROUP BY f.dim_id
 *   ) f_agg
 *   JOIN dim d ON f_agg.dim_id = d.id
 *   GROUP BY d.region
 * }}}
 *
 * Crucially, this rewrite is **cost-based**: unlike an unconditional RBO rewrite (which can hurt
 * performance when `fact.dim_id` is unique or high-cardinality), it evaluates BOTH the original
 * plan and the pushed-down plan with [[CascadesCostModel]] and only selects eager aggregation
 * when partial aggregation significantly shrinks join/shuffle volume and lowers total cost!
 */
object EagerAggregateRule extends Logging {

  /**
   * Attempts cost-based eager aggregation pushdown on an `Aggregate` over an `Inner` equi-join.
   * Returns `Some(rewrittenPlan)` only when the rewrite is 100% semantically sound AND strictly
   * lower cost under [[CascadesCostModel]].
   */
  def tryPushDown(agg: Aggregate, conf: SQLConf): Option[LogicalPlan] = {
    if (!conf.cascadesEagerAggregateEnabled) return None

    val joinOpt = agg.child match {
      case j: Join => Some(j)
      case Project(projectList, j: Join) if projectList.forall(_.isInstanceOf[Attribute]) =>
        Some(j)
      case _ => None
    }

    joinOpt match {
      case Some(j @ ExtractEquiJoinKeys(
            Inner, leftKeys, rightKeys, None, _, left, right, JoinHint.NONE))
          if leftKeys.forall(_.isInstanceOf[Attribute]) &&
             rightKeys.forall(_.isInstanceOf[Attribute]) =>
        // Try pushing partial aggregation to the left side and/or right side; pick the best
        // candidate that beats the original plan cost.
        val weights = CascadesCostWeights.fromConf(conf)
        val originalCost = estimateAggOverJoinCost(agg, j, conf, weights)
        if (originalCost.isInfinite) return None

        val leftCandidate = buildCandidate(agg, j, pushToLeft = true, leftKeys, rightKeys)
        val rightCandidate = buildCandidate(agg, j, pushToLeft = false, leftKeys, rightKeys)

        var bestPlan: Option[LogicalPlan] = None
        var bestCost = originalCost

        Seq(leftCandidate, rightCandidate).flatten.foreach { cand =>
          val candCost = estimateRewrittenCost(cand, conf, weights)
          if (!candCost.isInfinite && candCost.betterThan(bestCost, weights)) {
            bestCost = candCost
            bestPlan = Some(cand)
          }
        }
        bestPlan

      case _ => None
    }
  }

  /**
   * Builds a semantically equivalent eager-aggregation candidate pushing partial aggregates into
   * either `left` or `right` of `join`, or returns `None` if any expression is not safely
   * decomposable.
   */
  private def buildCandidate(
      agg: Aggregate,
      join: Join,
      pushToLeft: Boolean,
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression]): Option[Aggregate] = {
    val targetSide = if (pushToLeft) join.left else join.right
    val otherSide = if (pushToLeft) join.right else join.left
    val targetJoinKeys = (if (pushToLeft) leftKeys else rightKeys).map(_.asInstanceOf[Attribute])

    // Require target side to have rowCount stats so we can verify actual reduction
    val targetStats = targetSide.stats
    if (targetStats.rowCount.isEmpty) return None

    // Collect all AggregateExpressions in agg.aggregateExpressions
    val allAggExprs = agg.aggregateExpressions.flatMap(_.collect {
      case ae: AggregateExpression => ae
    })
    if (allAggExprs.isEmpty) return None

    // Ensure every AggregateExpression is decomposable, non-distinct, unfiltered, and references
    // ONLY the target side (never the other side).
    val targetOutputSet = targetSide.outputSet
    val otherOutputSet = otherSide.outputSet

    val allDecomposable = allAggExprs.forall { ae =>
      !ae.isDistinct &&
        ae.filter.isEmpty &&
        ae.mode == Complete &&
        ae.references.subsetOf(targetOutputSet) &&
        ae.references.intersect(otherOutputSet).isEmpty &&
        isSupportedDecomposableAgg(ae.aggregateFunction)
    }
    if (!allDecomposable) return None

    // Grouping expressions referencing targetSide must be simple attributes so we can pass them
    // cleanly through the partial aggregate.
    val targetGroupAttrs = agg.groupingExpressions.flatMap { e =>
      if (e.references.intersect(targetOutputSet).nonEmpty) {
        e match {
          case a: Attribute => Some(a)
          case _ => return None
        }
      } else {
        None
      }
    }

    // Build partial grouping keys = (targetJoinKeys ++ targetGroupAttrs).distinct by ExprId
    val seenIds = scala.collection.mutable.HashSet.empty[ExprId]
    val partialGroupAttrs = ArrayBuffer.empty[Attribute]
    (targetJoinKeys ++ targetGroupAttrs).foreach { attr =>
      if (seenIds.add(attr.exprId)) {
        partialGroupAttrs += attr
      }
    }

    // Require that partialGroupAttrs have column stats so AggregateEstimation can predict
    // row reduction accurately (avoid blind speculation!).
    val hasColStats = partialGroupAttrs.forall { a =>
      targetStats.attributeStats.get(a).exists(_.hasCountStats)
    }
    if (!hasColStats) return None

    // Build partial aggregate expressions and map original AggregateExpression -> final expr
    val partialAggOutputs = ArrayBuffer.empty[NamedExpression]
    partialAggOutputs ++= partialGroupAttrs
    val replacementMap = scala.collection.mutable.HashMap.empty[AggregateExpression, Expression]

    allAggExprs.foreach { ae =>
      if (!replacementMap.contains(ae)) {
        val partialAlias = Alias(ae, s"__cascades_partial_${partialAggOutputs.size}")()
        partialAggOutputs += partialAlias
        val partialRef = partialAlias.toAttribute

        val finalExpr: Expression = ae.aggregateFunction match {
          case _: Count =>
            // Partial COUNT produces non-null Long; sum across matching join rows, and
            // COALESCE to 0L for empty global aggregates.
            val sumExpr = AggregateExpression(
              Sum(partialRef),
              Complete,
              isDistinct = false)
            if (agg.groupingExpressions.isEmpty) {
              Coalesce(Seq(sumExpr, Literal(0L)))
            } else {
              sumExpr
            }
          case s: Sum =>
            AggregateExpression(
              Sum(partialRef, s.evalContext),
              Complete,
              isDistinct = false)
          case _: Min =>
            AggregateExpression(
              Min(partialRef),
              Complete,
              isDistinct = false)
          case _: Max =>
            AggregateExpression(
              Max(partialRef),
              Complete,
              isDistinct = false)
          case _ =>
            return None
        }
        replacementMap.put(ae, finalExpr)
      }
    }

    val partialAgg = Aggregate(partialGroupAttrs.toSeq, partialAggOutputs.toSeq, targetSide)

    // Verify partialAgg actually reduces row count meaningfully (at least 20% reduction)
    val origRows = targetStats.rowCount.get
    val partialRowsOpt = partialAgg.stats.rowCount
    if (partialRowsOpt.isEmpty || partialRowsOpt.get * 5 >= origRows * 4) {
      return None
    }

    val newJoin = if (pushToLeft) {
      join.copy(left = partialAgg)
    } else {
      join.copy(right = partialAgg)
    }

    val newAggExprs = agg.aggregateExpressions.map { ne =>
      ne.transformDown {
        case ae: AggregateExpression if replacementMap.contains(ae) =>
          replacementMap(ae)
      }.asInstanceOf[NamedExpression]
    }

    Some(agg.copy(aggregateExpressions = newAggExprs, child = newJoin))
  }

  /**
   * Checks whether `fn` is safely decomposable for eager aggregation pushdown without altering
   * Spark SQL result types or overflow/null semantics.
   */
  private def isSupportedDecomposableAgg(fn: AggregateFunction): Boolean = fn match {
    case _: Count => true
    case _: Min => true
    case _: Max => true
    case s: Sum =>
      // Avoid DecimalType precision widening on double-Sum (Decimal(p, s) -> Decimal(p+10, s))
      // and avoid TRY eval mode where intermediate overflow returns NULL.
      s.evalContext.evalMode != EvalMode.TRY && (s.child.dataType match {
        case _: IntegralType | FloatType | DoubleType => true
        case _ => false
      })
    case _ => false
  }

  private def estimateAggOverJoinCost(
      agg: Aggregate,
      join: Join,
      conf: SQLConf,
      weights: CascadesCostWeights): CascadesCost = {
    val leftDP = DPHypPlan(
      1L, join.left, 0L, CascadesCostModel.scanCost(join.left.stats),
      AnyDistribution, AnyOrdering)
    val rightDP = DPHypPlan(
      2L, join.right, 0L, CascadesCostModel.scanCost(join.right.stats),
      AnyDistribution, AnyOrdering)
    val (joinCost, joinDist, _) =
      DPHypJoinReorder.estimatePhysicalJoinCost(join, leftDP, rightDP, conf, weights)
    val aggReqDist = if (agg.groupingExpressions.isEmpty) {
      PhysicalPropertySet.Single
    } else {
      PhysicalPropertySet.hash(agg.groupingExpressions, exactOrder = false)
    }
    val aggShuffle = PropertyEnforcer.enforceCost(
      PhysicalPropertySet(joinDist, AnyOrdering),
      aggReqDist,
      join.stats,
      conf)
    val aggLocal = CascadesCostModel.hashAggregateLocalCost(join.stats, agg.stats, conf)
    leftDP.cost + rightDP.cost + joinCost + aggShuffle + aggLocal
  }

  private def estimateRewrittenCost(
      rewrittenAgg: Aggregate,
      conf: SQLConf,
      weights: CascadesCostWeights): CascadesCost = {
    val newJoin = rewrittenAgg.child.asInstanceOf[Join]

    def sidePlanAndCost(side: LogicalPlan): DPHypPlan = side match {
      case partialAgg: Aggregate =>
        val baseCost = CascadesCostModel.scanCost(partialAgg.child.stats)
        val reqDist = PhysicalPropertySet.hash(partialAgg.groupingExpressions, exactOrder = false)
        val partialShuffle = PropertyEnforcer.enforceCost(
          PhysicalPropertySet.Any,
          reqDist,
          partialAgg.stats, // Shuffle happens on post-local-partial-agg reduced volume!
          conf)
        val partialLocal = CascadesCostModel.hashAggregateLocalCost(
          partialAgg.child.stats, partialAgg.stats, conf)
        DPHypPlan(
          1L,
          partialAgg,
          0L,
          baseCost + partialLocal + partialShuffle,
          reqDist.distribution,
          AnyOrdering)
      case other =>
        DPHypPlan(
          2L,
          other,
          0L,
          CascadesCostModel.scanCost(other.stats),
          AnyDistribution,
          AnyOrdering)
    }

    val leftDP = sidePlanAndCost(newJoin.left)
    val rightDP = sidePlanAndCost(newJoin.right)
    val (joinCost, joinDist, _) =
      DPHypJoinReorder.estimatePhysicalJoinCost(newJoin, leftDP, rightDP, conf, weights)
    val finalReqDist = if (rewrittenAgg.groupingExpressions.isEmpty) {
      PhysicalPropertySet.Single
    } else {
      PhysicalPropertySet.hash(rewrittenAgg.groupingExpressions, exactOrder = false)
    }
    val finalShuffle = PropertyEnforcer.enforceCost(
      PhysicalPropertySet(joinDist, AnyOrdering),
      finalReqDist,
      newJoin.stats,
      conf)
    val finalLocal = CascadesCostModel.hashAggregateLocalCost(
      newJoin.stats, rewrittenAgg.stats, conf)
    leftDP.cost + rightDP.cost + joinCost + finalShuffle + finalLocal
  }
}
