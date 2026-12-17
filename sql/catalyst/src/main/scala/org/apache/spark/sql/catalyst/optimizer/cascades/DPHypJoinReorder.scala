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

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{
  And,
  Attribute,
  AttributeMap,
  AttributeSet,
  EqualNullSafe,
  EqualTo,
  ExprId,
  Expression,
  GreaterThan,
  GreaterThanOrEqual,
  In,
  InSet,
  IsNotNull,
  LessThan,
  LessThanOrEqual,
  Or,
  PredicateHelper
}
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical.{
  Filter,
  Join,
  JoinHint,
  LogicalPlan,
  Project,
  Statistics,
  SubqueryAlias
}
import org.apache.spark.sql.internal.SQLConf

/**
 * Hyperedge in the join hypergraph representing a join operator and its eligibility sets
 * (following Moerkotte & Neumann 2008 "Dynamic Programming Strikes Back" / Moerkotte & Neumann
 * 2013 CD-C conflict detection / Apache Doris Nereids DPHyp).
 *
 * @param leftNodes Bitmask of base relations required on the left (left Total Eligibility Set)
 * @param rightNodes Bitmask of base relations required on the right (right Total Eligibility Set)
 * @param joinType Join semantics (Inner, Cross, LeftOuter, RightOuter, LeftSemi, LeftAnti)
 * @param conditions Conjunctive predicates associated with this edge
 * @param isCommutative Whether `left JOIN right` is semantically equivalent to `right JOIN left`
 */
case class HyperEdge(
    leftNodes: Long,
    rightNodes: Long,
    joinType: JoinType,
    conditions: Seq[Expression],
    isCommutative: Boolean) {
  def allNodes: Long = leftNodes | rightNodes
}

/**
 * Physical-aware plan entry stored in the DPHyp DP table for each connected subgraph bitmask.
 *
 * Unlike Spark's legacy `JoinReorderDP` (which only tracks intermediate `(card, size)` and forces
 * left-deep trees), DPHyp tracks:
 * - Multi-dimensional [[CascadesCost]] (CPU + Memory + Network + I/O)
 * - Resulting output [[DistributionSpec]] and [[OrderingSpec]] (so consecutive joins on the same
 *   key or a downstream aggregate can REUSE an existing shuffle/sort with zero enforcer cost!)
 * - Supports **bushy trees** AND **non-inner joins** (LeftOuter, RightOuter, LeftSemi, LeftAnti)!
 */
case class DPHypPlan(
    nodeSet: Long,
    plan: LogicalPlan,
    usedEdgeMask: Long,
    cost: CascadesCost,
    outputDist: DistributionSpec,
    outputOrder: OrderingSpec,
    effectiveStats: Option[Statistics] = None,
    filterSelectivity: Double = 1.0)

/**
 * Hypergraph-based Join Enumerator implementing:
 * 1. **DPHyp** (Dynamic Programming over Hypergraphs - Moerkotte & Neumann 2008 / Doris Nereids)
 *    for join graphs up to `spark.sql.cbo.cascades.joinReorder.dphypThreshold` (default 20).
 * 2. **Physical-Cost Greedy Fallback** for very large join graphs (> threshold or on timeout),
 *    so Spark never abandons join reordering on large BI queries (> 12 tables).
 * 3. **Conflict-Aware Non-Inner Join Reordering** (CD-C rules): safely reorders inner joins
 *    around LeftOuter / RightOuter / LeftSemi / LeftAnti joins by expanding Total Eligibility
 *    Sets (TES) whenever a join pair does not commute or associate freely!
 */
object DPHypJoinReorder extends PredicateHelper with Logging {

  /**
   * Checks whether a Join node can be absorbed into a reorderable hypergraph.
   */
  def isSupportedJoinType(jt: JoinType): Boolean = jt match {
    case Inner | Cross | LeftOuter | RightOuter | LeftSemi | LeftAnti => true
    case _ => false
  }

  /**
   * Builds a join hypergraph from a tree of supported joins (without explicit join hints).
   * Returns `(leafNodes, hyperEdges)` where each leaf has a 0-based bit index.
   */
  def buildHyperGraph(
      plan: LogicalPlan): Option[(Seq[LogicalPlan], Seq[HyperEdge])] = {
    val leaves = ArrayBuffer.empty[LogicalPlan]
    val edges = ArrayBuffer.empty[HyperEdge]
    val nodeMasks = mutable.HashMap.empty[LogicalPlan, Long]

    // Returns (bitmask of all leaves in subtree, hasNonInnerBelow)
    def collect(p: LogicalPlan): (Long, Boolean) = p match {
      case j @ Join(left, right, jt, condOpt, JoinHint.NONE)
          if isSupportedJoinType(jt) && condOpt.isDefined =>
        val (leftMask, leftHasNonInner) = collect(left)
        val (rightMask, rightHasNonInner) = collect(right)
        val conds = splitConjunctivePredicates(condOpt.get)

        if (jt.isInstanceOf[InnerLike] && !leftHasNonInner && !rightHasNonInner) {
          // Pure inner join subtree: each conjunctive predicate referencing both sides becomes
          // its own simple/hyper edge so inner joins can be freely reordered (bushy + commutative).
          var addedEdge = false
          conds.foreach { pred =>
            val refMask = computeRefMask(pred, leaves)
            val lRef = refMask & leftMask
            val rRef = refMask & rightMask
            if (lRef != 0L && rRef != 0L) {
              edges += HyperEdge(lRef, rRef, Inner, Seq(pred), isCommutative = true)
              addedEdge = true
            }
          }
          if (!addedEdge) {
            // Fallback: keep as a single inner edge between leftMask and rightMask
            edges += HyperEdge(leftMask, rightMask, jt, conds, isCommutative = true)
          }
          (leftMask | rightMask, false)
        } else {
          // Conflict Detection (CD-C) for non-inner joins (or inner join above a non-inner join):
          // Compute Total Eligibility Set (TES) to guarantee 100% SQL semantic equivalence!
          // - LeftOuter / LeftSemi / LeftAnti:
          //     * Inner joins inside LEFT can be reordered freely before this edge, OR if a
          //       predicate only touches a subset of left tables (and no non-inner below
          //       conflicts), this edge's left TES is at least the referenced left tables
          //       (or entire leftMask if left contains another non-inner join).
          //     * Right subtree cannot be pulled across a LeftOuter/LeftSemi/LeftAnti edge
          //       without violating null-supply / filtering semantics (right TES = rightMask).
          // - RightOuter: symmetric to LeftOuter (left TES = entire leftMask).
          // - Inner above non-inner:
          //     * If an inner join sits above a LeftOuter/RightOuter/Semi/Anti join, it cannot
          //       push below the null-supplying side of an outer join unless predicates reject
          //       nulls (already converted to Inner by Spark's EliminateOuterJoin RBO). To be
          //       strictly sound, include the non-inner subtree in the TES.
          val refMask = conds.foldLeft(0L)((acc, c) => acc | computeRefMask(c, leaves))
          val (tesLeft, tesRight, commutative) = jt match {
            case LeftOuter | LeftSemi | LeftAnti =>
              val lTes = if (leftHasNonInner) {
                leftMask
              } else {
                val r = refMask & leftMask
                if (r != 0L) r else leftMask
              }
              (lTes, rightMask, false)

            case RightOuter =>
              val rTes = if (rightHasNonInner) {
                rightMask
              } else {
                val r = refMask & rightMask
                if (r != 0L) r else rightMask
              }
              (leftMask, rTes, false)

            case _: InnerLike =>
              // Inner join above a non-inner join: lock any side that contains a non-inner join
              val lTes = if (leftHasNonInner) leftMask else {
                val r = refMask & leftMask
                if (r != 0L) r else leftMask
              }
              val rTes = if (rightHasNonInner) rightMask else {
                val r = refMask & rightMask
                if (r != 0L) r else rightMask
              }
              (lTes, rTes, true)

            case _ =>
              (leftMask, rightMask, false)
          }
          edges += HyperEdge(tesLeft, tesRight, jt, conds, isCommutative = commutative)
          (leftMask | rightMask, true)
        }

      case Project(projectList, j @ Join(_, _, jt, Some(_), JoinHint.NONE))
          if projectList.forall(_.isInstanceOf[Attribute]) && isSupportedJoinType(jt) =>
        collect(j)

      case leaf =>
        val idx = leaves.size
        leaves += leaf
        val mask = 1L << idx
        nodeMasks.put(leaf, mask)
        (mask, false)
    }

    // Quick guard: ensure we don't overflow 62-bit bitmask during extraction
    val (allMask, _) = collect(plan)
    if (leaves.size <= 2 || leaves.size > 62 || edges.isEmpty || edges.size > 62) {
      None
    } else if (java.lang.Long.bitCount(allMask) != leaves.size) {
      None
    } else {
      Some((leaves.toSeq, edges.toSeq))
    }
  }

  private def computeRefMask(
      expr: Expression,
      leaves: scala.collection.IndexedSeq[LogicalPlan]): Long = {
    val refs = expr.references
    var mask = 0L
    var i = 0
    while (i < leaves.size) {
      if (refs.intersect(leaves(i).outputSet).nonEmpty) {
        mask |= (1L << i)
      }
      i += 1
    }
    mask
  }

  /**
   * True when every leaf has a row count and every equi-join key has a distinct count.
   * Row count alone is not enough: Spark's join estimator then multiplies the two sides.
   */
  private[cascades] def hasExactJoinStats(
      leaves: Seq[LogicalPlan],
      edges: Seq[HyperEdge]): Boolean = {
    if (!leaves.forall(_.stats.rowCount.exists(_ > 0))) {
      return false
    }
    edges.forall { edge =>
      edge.conditions.forall {
        case EqualTo(left: Attribute, right: Attribute) =>
          distinctCount(left, leaves).isDefined && distinctCount(right, leaves).isDefined
        case EqualNullSafe(left: Attribute, right: Attribute) =>
          distinctCount(left, leaves).isDefined && distinctCount(right, leaves).isDefined
        case _: EqualTo | _: EqualNullSafe =>
          false
        case _ =>
          true
      }
    }
  }

  private def distinctCount(attr: Attribute, leaves: Seq[LogicalPlan]): Option[BigInt] = {
    leaves.iterator.flatMap { leaf =>
      leaf.stats.attributeStats.iterator.collect {
        case (a, stat) if a.semanticEquals(attr) => stat.distinctCount
      }.flatten
    }.nextOption()
  }

  /**
   * Runs DPHyp (or Greedy fallback if `leaves.size > dphypThreshold`) and returns the
   * lowest-cost LogicalPlan preserving `expectedOutput`.
   * `writtenPlan` is the join tree from the query. When stats are size-only or lack
   * distinct counts, that tree is kept unless the new order is cheaper by
   * [[SQLConf.cascadesSizeOnlyReorderMargin]].
   */
  def reorder(
      leaves: Seq[LogicalPlan],
      edges: Seq[HyperEdge],
      expectedOutput: Seq[Attribute],
      conf: SQLConf,
      writtenPlan: LogicalPlan): Option[LogicalPlan] = {
    val n = leaves.size
    if (n <= 2 || n > 62 || edges.isEmpty) {
      return None
    }

    val weights = CascadesCostWeights.fromConf(conf)
    val deadlineNanos = System.nanoTime() + conf.cascadesTimeoutMs * 1000000L

    // Sail-adapted features (gated; default OFF preserves current behavior).
    val equiDomains: Map[ExprId, Double] =
      if (conf.cascadesEquiDomainNdvMerge) buildEquiDomains(leaves, edges) else Map.empty
    val anchorMask: Long =
      if (conf.cascadesUnanchoredJoinPenaltyFactor > 0.0) deriveAnchorLeafMask(leaves) else 0L

    val bestPlanOpt = if (n <= conf.cascadesJoinReorderDPHypThreshold) {
      runDPHyp(leaves, edges, expectedOutput, conf, weights, deadlineNanos, equiDomains, anchorMask)
        .orElse(runGreedyFallback(leaves, edges, expectedOutput, conf, weights,
          equiDomains, anchorMask))
    } else {
      runGreedyFallback(leaves, edges, expectedOutput, conf, weights, equiDomains, anchorMask)
    }

    val accepted = bestPlanOpt.filter { cand =>
      acceptReorder(leaves, edges, writtenPlan, cand, conf, weights)
    }

    accepted.map { dpPlan =>
      val finalPlan = dpPlan.plan
      if (sameOutput(finalPlan, expectedOutput)) {
        finalPlan
      } else {
        Project(expectedOutput, finalPlan)
      }
    }
  }

  private def sameOutput(plan: LogicalPlan, expectedOutput: Seq[Attribute]): Boolean = {
    val out = plan.output
    out.length == expectedOutput.length && out.zip(expectedOutput).forall {
      case (a, b) => a.semanticEquals(b)
    }
  }

  /**
   * Core DPHyp algorithm (Moerkotte & Neumann 2008):
   * Enumerates connected subgraph pairs (csg, cmp) via `emitCsg` / `enumerateCsgRec` /
   * `enumerateCmpRec` without ever exploring disconnected Cartesian subgraphs.
   */
  private def runDPHyp(
      leaves: Seq[LogicalPlan],
      edges: Seq[HyperEdge],
      expectedOutput: Seq[Attribute],
      conf: SQLConf,
      weights: CascadesCostWeights,
      deadlineNanos: Long,
      equiDomains: Map[ExprId, Double],
      anchorMask: Long): Option[DPHypPlan] = {
    val n = leaves.size
    val allNodesMask = (1L << n) - 1L
    val dpTable = mutable.HashMap.empty[Long, DPHypPlan]
    val topOutputSet = AttributeSet(expectedOutput)
    var timedOut = false

    // Heuristic stats when any leaf lacks a row count, or equi-join keys lack distinct counts.
    // Row count alone must not disable the heuristics: Spark would then estimate the join
    // as a cartesian product.
    val useSizeOnlyStats = !hasExactJoinStats(leaves, edges)
    val leafSelectivity = Array.fill(n)(1.0)
    var i = 0
    while (i < n) {
      val mask = 1L << i
      val leaf = leaves(i)
      val (effStatsOpt, leafSel) = if (useSizeOnlyStats) {
        val sel = estimateLeafFilterSelectivity(leaf)
        val eff = estimateSizeOnlyLeafStats(leaf, sel)
        (Some(eff), sel)
      } else {
        (None, 1.0)
      }
      leafSelectivity(i) = leafSel
      val scanCost = CascadesCostModel.scanCost(effStatsOpt.getOrElse(leaf.stats))
      dpTable.put(
        mask,
        DPHypPlan(mask, leaf, 0L, scanCost, AnyDistribution, AnyOrdering, effStatsOpt, leafSel))
      i += 1
    }

    // Collect edges that connect S1 and S2 (every hyperedge must have one endpoint subsetOf S1
    // and the other subsetOf S2, and must not already be consumed by S1 or S2).
    def findConnectingEdges(s1: Long, s2: Long, usedMask: Long): Seq[(Int, HyperEdge, Boolean)] = {
      val result = ArrayBuffer.empty[(Int, HyperEdge, Boolean)]
      var ei = 0
      while (ei < edges.size) {
        if ((usedMask & (1L << ei)) == 0L) {
          val e = edges(ei)
          if ((e.leftNodes & s1) == e.leftNodes && (e.rightNodes & s2) == e.rightNodes) {
            result += ((ei, e, false)) // natural orientation: s1 is left, s2 is right
          } else if ((e.rightNodes & s1) == e.rightNodes && (e.leftNodes & s2) == e.leftNodes) {
            result += ((ei, e, true)) // flipped orientation: s2 is left, s1 is right
          }
        }
        ei += 1
      }
      result.toSeq
    }

    // Neighborhood N(S, X): set of nodes outside (S | X) reachable via some hyperedge whose one
    // endpoint is a subset of S and whose other endpoint is disjoint from (S | X).
    def neighborhood(s: Long, forbidden: Long): Long = {
      var nb = 0L
      val excluded = s | forbidden
      var ei = 0
      while (ei < edges.size) {
        val e = edges(ei)
        if ((e.leftNodes & s) == e.leftNodes && (e.rightNodes & excluded) == 0L) {
          // For hyperedge, pick lowest bit of rightNodes as representative (Moerkotte-Neumann)
          nb |= java.lang.Long.lowestOneBit(e.rightNodes)
        }
        if ((e.rightNodes & s) == e.rightNodes && (e.leftNodes & excluded) == 0L) {
          nb |= java.lang.Long.lowestOneBit(e.leftNodes)
        }
        ei += 1
      }
      nb
    }

    def emitCsgCmp(s1: Long, s2: Long): Unit = {
      if (timedOut) return
      if (System.nanoTime() > deadlineNanos) {
        timedOut = true
        return
      }
      val p1Opt = dpTable.get(s1)
      val p2Opt = dpTable.get(s2)
      if (p1Opt.isEmpty || p2Opt.isEmpty) return

      val p1 = p1Opt.get
      val p2 = p2Opt.get
      val usedMask = p1.usedEdgeMask | p2.usedEdgeMask
      val connecting = findConnectingEdges(s1, s2, usedMask)
      if (connecting.isEmpty) return

      // Evaluate valid join combinations between p1 and p2
      val candidateOpt = buildBestPhysicalAwareJoin(
        p1, p2, connecting, edges, leaves, topOutputSet, conf, weights, leafSelectivity,
        anchorMask, equiDomains)
      candidateOpt.foreach { cand =>
        val unionMask = s1 | s2
        dpTable.get(unionMask) match {
          case Some(existing) if !cand.cost.betterThan(existing.cost, weights) =>
          case _ =>
            dpTable.put(unionMask, cand)
        }
      }
    }

    def enumerateCmpRec(s1: Long, s2: Long, x: Long): Unit = {
      if (timedOut) return
      val nb = neighborhood(s2, x)
      if (nb == 0L) return

      // Iterate over all non-empty subsets of nb in strictly ascending bitmask order
      // (Moerkotte & Neumann 2008): every proper subset is visited before its supersets.
      var sub = nb & -nb
      while (sub != 0L && !timedOut) {
        val nextS2 = s2 | sub
        if (dpTable.contains(nextS2)) {
          emitCsgCmp(s1, nextS2)
        }
        sub = (sub - nb) & nb
      }

      val nextX = x | nb
      sub = nb & -nb
      while (sub != 0L && !timedOut) {
        enumerateCmpRec(s1, s2 | sub, nextX)
        sub = (sub - nb) & nb
      }
    }

    def emitCsg(s1: Long): Unit = {
      if (timedOut) return
      val minBit = java.lang.Long.lowestOneBit(s1)
      val bMin = (minBit - 1L) | minBit // all nodes <= min(s1)
      val x = s1 | bMin
      val nb = neighborhood(s1, x)
      if (nb == 0L) return

      // Iterate over bits in nb in descending order (classic DPHyp order)
      var remaining = nb
      while (remaining != 0L && !timedOut) {
        val highestBit = java.lang.Long.highestOneBit(remaining)
        remaining ^= highestBit
        if (dpTable.contains(highestBit)) {
          emitCsgCmp(s1, highestBit)
        }
        val bV = (highestBit - 1L) | highestBit
        enumerateCmpRec(s1, highestBit, x | (nb & bV))
      }
    }

    def enumerateCsgRec(s1: Long, x: Long): Unit = {
      if (timedOut) return
      val nb = neighborhood(s1, x)
      if (nb == 0L) return

      // Iterate over all non-empty subsets of nb in strictly ascending bitmask order so that
      // smaller subplans (e.g. s1 U {a}) are emitted and populate dpTable BEFORE larger
      // subplans (e.g. s1 U {a, b}) are checked!
      var sub = nb & -nb
      while (sub != 0L && !timedOut) {
        val nextS1 = s1 | sub
        if (dpTable.contains(nextS1)) {
          emitCsg(nextS1)
        }
        sub = (sub - nb) & nb
      }

      val nextX = x | nb
      sub = nb & -nb
      while (sub != 0L && !timedOut) {
        enumerateCsgRec(s1 | sub, nextX)
        sub = (sub - nb) & nb
      }
    }

    // Main DPHyp loop: iterate i from n - 1 down to 0
    var idx = n - 1
    while (idx >= 0 && !timedOut) {
      val s = 1L << idx
      emitCsg(s)
      val bI = (s - 1L) | s
      enumerateCsgRec(s, bI)
      idx -= 1
    }

    if (timedOut) {
      logDebug(s"DPHyp hit timeout (${conf.cascadesTimeoutMs} ms) for $n tables; using fallback.")
      None
    } else {
      dpTable.get(allNodesMask)
    }
  }

  /**
   * Physical-cost greedy fallback when the join graph has more than `dphypThreshold` tables
   * (or if DPHyp timed out). Repeatedly selects the lowest physical-cost legal join pair until
   * all tables are connected.
   */
  private def runGreedyFallback(
      leaves: Seq[LogicalPlan],
      edges: Seq[HyperEdge],
      expectedOutput: Seq[Attribute],
      conf: SQLConf,
      weights: CascadesCostWeights,
      equiDomains: Map[ExprId, Double],
      anchorMask: Long): Option[DPHypPlan] = {
    val topOutputSet = AttributeSet(expectedOutput)
    val useSizeOnlyStats = !hasExactJoinStats(leaves, edges)
    val leafSelectivity = Array.fill(leaves.size)(1.0)
    val active = ArrayBuffer.tabulate(leaves.size) { i =>
      val mask = 1L << i
      val leaf = leaves(i)
      val (effStatsOpt, leafSel) = if (useSizeOnlyStats) {
        val sel = estimateLeafFilterSelectivity(leaf)
        (Some(estimateSizeOnlyLeafStats(leaf, sel)), sel)
      } else {
        (None, 1.0)
      }
      leafSelectivity(i) = leafSel
      DPHypPlan(
        mask,
        leaf,
        0L,
        CascadesCostModel.scanCost(effStatsOpt.getOrElse(leaf.stats)),
        AnyDistribution,
        AnyOrdering,
        effStatsOpt,
        leafSel)
    }

    while (active.size > 1) {
      var bestPair: Option[(Int, Int, DPHypPlan)] = None

      for (i <- active.indices; j <- (i + 1) until active.size) {
        val p1 = active(i)
        val p2 = active(j)
        val usedMask = p1.usedEdgeMask | p2.usedEdgeMask
        val connecting = edges.zipWithIndex.flatMap { case (e, ei) =>
          if ((usedMask & (1L << ei)) == 0L) {
            if ((e.leftNodes & p1.nodeSet) == e.leftNodes &&
                (e.rightNodes & p2.nodeSet) == e.rightNodes) {
              Some((ei, e, false))
            } else if ((e.rightNodes & p1.nodeSet) == e.rightNodes &&
                (e.leftNodes & p2.nodeSet) == e.leftNodes) {
              Some((ei, e, true))
            } else {
              None
            }
          } else {
            None
          }
        }
        if (connecting.nonEmpty) {
          buildBestPhysicalAwareJoin(
            p1, p2, connecting, edges, leaves, topOutputSet, conf, weights, leafSelectivity,
            anchorMask, equiDomains)
            .foreach { cand =>
              if (bestPair.isEmpty || cand.cost.betterThan(bestPair.get._3.cost, weights)) {
                bestPair = Some((i, j, cand))
              }
            }
        }
      }

      bestPair match {
        case Some((i, j, merged)) =>
          active.remove(j)
          active.remove(i)
          active += merged
        case None =>
          return None
      }
    }

    active.headOption
  }

  /**
   * Given two disjoint subplans `p1` and `p2` connected by `connectingEdges`, validates that
   * the join types are compatible, explores legal orientations (both `(p1, p2)` and `(p2, p1)`
   * when commutative), and selects the minimum-cost join under [[CascadesCostModel]] (scoring
   * BHJ, SHJ, and SMJ including shuffle & sort enforcer reuse!).
   */
  private def buildBestPhysicalAwareJoin(
      p1: DPHypPlan,
      p2: DPHypPlan,
      connectingEdges: Seq[(Int, HyperEdge, Boolean)],
      allEdges: Seq[HyperEdge],
      leaves: Seq[LogicalPlan],
      topOutputSet: AttributeSet,
      conf: SQLConf,
      weights: CascadesCostWeights,
      leafSelectivity: Array[Double],
      anchorMask: Long,
      equiDomains: Map[ExprId, Double]): Option[DPHypPlan] = {
    val nonInnerEdges = connectingEdges.filterNot(_._2.joinType.isInstanceOf[InnerLike])
    if (nonInnerEdges.size > 1 || (nonInnerEdges.nonEmpty && connectingEdges.size > 1)) {
      // Never merge two distinct non-inner edges or mix an inner predicate into an outer/semi/anti
      // join condition in a single Join operator.
      return None
    }

    val newUsedMask = connectingEdges.foldLeft(p1.usedEdgeMask | p2.usedEdgeMask) {
      case (acc, (ei, _, _)) => acc | (1L << ei)
    }
    val allConds = connectingEdges.flatMap(_._2.conditions)
    if (allConds.isEmpty) return None

    // Guard against premature non-equi cross-product joins (e.g., TPC-DS q72 joining d3 and d1
    // via `d3.d_date > d1.d_date + 5` via BroadcastNestedLoopJoin before d3 joins catalog_sales
    // via its equi-join key `cs_ship_date_sk = d3.d_date_sk`). Only allow a pure non-equi join
    // when neither side has an unconsumed equi-join edge elsewhere in the hypergraph!
    val p1Out = p1.plan.outputSet
    val p2Out = p2.plan.outputSet
    val hasEquiBetween = allConds.exists {
      case EqualTo(l, r) =>
        (l.references.nonEmpty && r.references.nonEmpty) &&
          ((l.references.subsetOf(p1Out) && r.references.subsetOf(p2Out)) ||
           (l.references.subsetOf(p2Out) && r.references.subsetOf(p1Out)))
      case _ => false
    }
    if (!hasEquiBetween && nonInnerEdges.isEmpty) {
      val unionNodes = p1.nodeSet | p2.nodeSet
      val hasExternalEqui = allEdges.zipWithIndex.exists { case (e, ei) =>
        (newUsedMask & (1L << ei)) == 0L &&
          ((e.allNodes & unionNodes) != 0L) &&
          ((e.allNodes & ~unionNodes) != 0L) &&
          e.conditions.exists(_.isInstanceOf[EqualTo])
      }
      if (hasExternalEqui) {
        return None
      }
    }

    // Determine valid (leftPlan, rightPlan, joinType) orientations
    val orientations: Seq[(DPHypPlan, DPHypPlan, JoinType)] = nonInnerEdges.headOption match {
      case Some((_, edge, flipped)) =>
        // Respect non-inner join direction strictly!
        if (!flipped) {
          Seq((p1, p2, edge.joinType))
        } else {
          Seq((p2, p1, edge.joinType))
        }
      case None =>
        // Pure inner join: evaluate BOTH (p1, p2) and (p2, p1) so Cascades picks the optimal
        // probe/build orientation and distribution preservation!
        Seq((p1, p2, Inner), (p2, p1, Inner))
    }

    // Determine attributes still needed by remaining edges or top output (for intermediate pruning)
    val remainingCondRefs = allEdges.zipWithIndex.foldLeft(AttributeSet.empty) {
      case (acc, (e, ei)) if (newUsedMask & (1L << ei)) == 0L =>
        acc ++ AttributeSet(e.conditions.flatMap(_.references))
      case (acc, _) => acc
    }
    val neededAttrs = remainingCondRefs ++ topOutputSet

    var best: Option[DPHypPlan] = None
    orientations.foreach { case (leftDP, rightDP, jt) =>
      val cond = allConds.reduceOption(And)
      val rawJoin = Join(leftDP.plan, rightDP.plan, jt, cond, JoinHint.NONE)
      val neededFromJoin = rawJoin.output.filter(neededAttrs.contains)
      val projectedAttrs = if (neededFromJoin.nonEmpty) neededFromJoin else rawJoin.output
      val estimatedJoinStats = (leftDP.effectiveStats, rightDP.effectiveStats) match {
        case (Some(lEff), Some(rEff)) =>
          Some(estimateSizeOnlyJoinStats(
            rawJoin,
            projectedAttrs,
            lEff,
            rEff,
            leftDP.filterSelectivity,
            rightDP.filterSelectivity,
            java.lang.Long.bitCount(leftDP.nodeSet),
            java.lang.Long.bitCount(rightDP.nodeSet),
            conf,
            equiDomains))
        case _ =>
          // Exact-stats path: Spark's own join output statistics carry the real NDV-based
          // estimate. Return them here so the Sail-adapted patches below apply uniformly on
          // BOTH branches — Sail applies its machinery regardless of stats quality.
          Some(rawJoin.stats)
      }
      var joinEffStatsOpt = preferObservedJoinStats(rawJoin, estimatedJoinStats)
      // Sail-adapted cycle-consistent cardinality (gated): re-derive the subgraph cardinality
      // from a spanning-forest reduction basis so a cyclic join's estimate is order-independent.
      // Now fires on the exact-stats branch too (joinEffStatsOpt is always defined).
      if (conf.cascadesCycleConsistentCardinality && joinEffStatsOpt.isDefined) {
        val factor = cycleReductionFactor(leaves, allEdges, p1.nodeSet | p2.nodeSet)
        if (factor < 1.0) {
          joinEffStatsOpt = joinEffStatsOpt.map { s =>
            val updated = s.rowCount.map(rc => BigInt(math.max(1L, (rc.toDouble * factor).toLong)))
            s.copy(rowCount = updated)
          }
        }
      }
      // Sail-adapted equivalence-domain NDV fill: when an equi key has no distinct count on
      // either side but a same-domain peer does, re-estimate the join with the domain NDV.
      // Applies on either branch so unanalysed/varchar keys degrade like Sail (has_domain_bound)
      // instead of being skipped whenever the rest of the query has stats.
      if (conf.cascadesEquiDomainNdvMerge && equiDomains.nonEmpty && joinEffStatsOpt.isDefined) {
        joinEffStatsOpt = joinEffStatsOpt.map(patchMissingKeyNdv(rawJoin, _, leftDP, rightDP, equiDomains))
      }
      val (joinCost, outDist, outOrder) = estimatePhysicalJoinCost(
        rawJoin, leftDP, rightDP, conf, weights, joinEffStatsOpt)
      // An unfiltered non-broadcast dimension (q18 `item`, selectivity 1.0) must not be
      // joined while a selective dimension (`customer` birth-month, `customer_address`
      // state) is still a legal next hop. SHJ of the smaller unfiltered side otherwise
      // wins on operator cost and the selective filters run only after the fact shuffle
      // has already exploded (69 GiB vs ~2.7 GiB on 1 TB q18).
      val deferred = deferUnfilteredDimension(
        leftDP, rightDP, newUsedMask, allEdges, leafSelectivity, conf) ||
        deferUnfilteredDimension(
          rightDP, leftDP, newUsedMask, allEdges, leafSelectivity, conf)
      val anchorPenalty = unanchoredJoinPenalty(
        leftDP, rightDP, anchorMask, leaves, connectingEdges, conf)
      val adjustedJoinCost =
        if (deferred) CascadesCost.Infinite else (joinCost + anchorPenalty)

      if (!adjustedJoinCost.isInfinite) {
        val totalCost = leftDP.cost + rightDP.cost + adjustedJoinCost
        val finalNode = if (neededFromJoin.nonEmpty &&
            (rawJoin.outputSet -- neededFromJoin).nonEmpty) {
          Project(neededFromJoin, rawJoin)
        } else {
          rawJoin
        }
        val cand = DPHypPlan(
          nodeSet = leftDP.nodeSet | rightDP.nodeSet,
          plan = finalNode,
          usedEdgeMask = newUsedMask,
          cost = totalCost,
          outputDist = outDist,
          outputOrder = outOrder,
          effectiveStats = joinEffStatsOpt,
          filterSelectivity = 1.0)
        if (best.isEmpty || cand.cost.betterThan(best.get.cost, weights)) {
          best = Some(cand)
        }
      }
    }
    best
  }

  /**
   * True when `dim` is an unfiltered non-broadcast single leaf and `fact` still has a
   * strictly more selective single-leaf neighbor that can be joined first.
   * Selectivity below 0.85 is every recognized predicate (equality 0.15, IN capped at 0.5,
   * range 0.33). IsNotNull-only leaves stay at 1.0.
   */
  private def deferUnfilteredDimension(
      dim: DPHypPlan,
      fact: DPHypPlan,
      usedEdgeMask: Long,
      edges: Seq[HyperEdge],
      leafSelectivity: Array[Double],
      conf: SQLConf): Boolean = {
    if (java.lang.Long.bitCount(dim.nodeSet) != 1) return false
    val dimSel = dim.filterSelectivity
    if (dimSel < 0.85) return false
    val dimBytes = containedScanBytes(dim.plan)
    val factBytes = containedScanBytes(fact.plan)
    if (factBytes <= dimBytes) return false
    if (rawScanIsBroadcastable(dimBytes, conf)) return false
    selectiveNeighborStillOpen(fact.nodeSet, dimSel, usedEdgeMask, edges, leafSelectivity)
  }

  /** Sum of base-scan sizes under `plan`, ignoring projection shrink. */
  private def containedScanBytes(plan: LogicalPlan): Double = {
    val stats = plan.stats
    // An earlier stage already measured this subtree. Do not replace it with raw file size.
    if (stats.isRuntime && stats.sizeInBytes > 0) {
      return stats.sizeInBytes.toDouble
    }
    val leaves = plan.collect { case leaf: org.apache.spark.sql.catalyst.plans.logical.LeafNode =>
      leaf.stats.sizeInBytes.toDouble
    }
    if (leaves.isEmpty) stats.sizeInBytes.toDouble else leaves.sum
  }

  private def rawScanIsBroadcastable(bytes: Double, conf: SQLConf): Boolean = {
    if (conf.autoBroadcastJoinThreshold < 0) return false
    val maxBroadcastBytes = math.max(0L, conf.autoBroadcastJoinThreshold).toDouble
    bytes > 0 && bytes <= maxBroadcastBytes
  }

  /**
   * A single-node edge from `factNodes` to a leaf whose filter selectivity is meaningfully
   * lower than `dimSel` (a birth-month or state filter still waiting on the fact).
   */
  private def selectiveNeighborStillOpen(
      factNodes: Long,
      dimSel: Double,
      usedEdgeMask: Long,
      edges: Seq[HyperEdge],
      leafSelectivity: Array[Double]): Boolean = {
    var ei = 0
    while (ei < edges.size) {
      if ((usedEdgeMask & (1L << ei)) == 0L) {
        val e = edges(ei)
        val pending =
          if (java.lang.Long.bitCount(e.rightNodes) == 1 &&
              (e.rightNodes & factNodes) == 0L &&
              e.leftNodes != 0L &&
              (e.leftNodes & factNodes) == e.leftNodes) {
            e.rightNodes
          } else if (java.lang.Long.bitCount(e.leftNodes) == 1 &&
              (e.leftNodes & factNodes) == 0L &&
              e.rightNodes != 0L &&
              (e.rightNodes & factNodes) == e.rightNodes) {
            e.leftNodes
          } else {
            0L
          }
        if (pending != 0L) {
          val idx = java.lang.Long.numberOfTrailingZeros(pending)
          if (idx >= 0 && idx < leafSelectivity.length) {
            val otherSel = leafSelectivity(idx)
            if (otherSel < 0.85 && otherSel < dimSel) return true
          }
        }
      }
      ei += 1
    }
    false
  }

  /**
   * Physical-aware cost estimation for a candidate Join node during DPHyp enumeration:
   * evaluates BroadcastHashJoin (BuildRight / BuildLeft), ShuffledHashJoin (BuildRight /
   * BuildLeft), SortMergeJoin, and BroadcastNestedLoopJoin, accurately accounting for
   * ShuffleExchange and Sort enforcer reuse from `leftDP.outputDist`/`rightDP.outputDist`!
   */
  private[cascades] def estimatePhysicalJoinCost(
      join: Join,
      leftDP: DPHypPlan,
      rightDP: DPHypPlan,
      conf: SQLConf,
      weights: CascadesCostWeights,
      overrideOutStats: Option[Statistics] = None)
      : (CascadesCost, DistributionSpec, OrderingSpec) = {
    val leftStats = leftDP.effectiveStats.getOrElse(join.left.stats)
    val rightStats = rightDP.effectiveStats.getOrElse(join.right.stats)
    val outStats = applyConfigurableSelectivity(
      join, overrideOutStats.getOrElse(join.stats), leftStats, rightStats, conf)

    join match {
      case ExtractEquiJoinKeys(jt, leftKeys, rightKeys, _, _, _, _, _) =>
        var bestCost = CascadesCost.Infinite
        var bestDist: DistributionSpec = AnyDistribution
        var bestOrder: OrderingSpec = AnyOrdering

        def consider(cost: CascadesCost, dist: DistributionSpec, order: OrderingSpec): Unit = {
          if (!cost.isInfinite && cost.betterThan(bestCost, weights)) {
            bestCost = cost
            bestDist = dist
            bestOrder = order
          }
        }

        // 1. BroadcastHashJoin (BuildRight)
        // Gate broadcast eligibility against raw Spark stats (matching JoinSelection and
        // CascadesPhysicalPlanner) so size-only heuristic shrinkage cannot trick DPHyp into
        // pricing a >autoBroadcastJoinThreshold dimension as a zero-shuffle BHJ.
        if (canBuildBroadcastRight(jt) && canPhysicallyBroadcast(join.right.stats, conf)) {
          val local = CascadesCostModel.broadcastHashJoinLocalCost(
            rightStats, leftStats, outStats, conf)
          if (!local.isInfinite) {
            val enforce = PropertyEnforcer.enforceCost(
              PhysicalPropertySet(rightDP.outputDist, rightDP.outputOrder),
              PhysicalPropertySet.Broadcast,
              rightStats,
              conf)
            // Output inherits probe (left) distribution & ordering
            consider(local + enforce, leftDP.outputDist, leftDP.outputOrder)
          }
        }

        // 2. BroadcastHashJoin (BuildLeft)
        if (canBuildBroadcastLeft(jt) && canPhysicallyBroadcast(join.left.stats, conf)) {
          val local = CascadesCostModel.broadcastHashJoinLocalCost(
            leftStats, rightStats, outStats, conf)
          if (!local.isInfinite) {
            val enforce = PropertyEnforcer.enforceCost(
              PhysicalPropertySet(leftDP.outputDist, leftDP.outputOrder),
              PhysicalPropertySet.Broadcast,
              leftStats,
              conf)
            // Output inherits probe (right) distribution & ordering
            consider(local + enforce, rightDP.outputDist, rightDP.outputOrder)
          }
        }

        // 3. ShuffledHashJoin (BuildRight & BuildLeft)
        val leftHashProp = PhysicalPropertySet.hash(leftKeys, exactOrder = true)
        val rightHashProp = PhysicalPropertySet.hash(rightKeys, exactOrder = true)
        val leftShuffleEnforce = PropertyEnforcer.enforceCost(
          PhysicalPropertySet(leftDP.outputDist, leftDP.outputOrder),
          leftHashProp,
          leftStats,
          conf)
        val rightShuffleEnforce = PropertyEnforcer.enforceCost(
          PhysicalPropertySet(rightDP.outputDist, rightDP.outputOrder),
          rightHashProp,
          rightStats,
          conf)
        val outHashDist = jt match {
          case RightOuter => HashDistribution(rightKeys, exactOrder = true)
          case _ => HashDistribution(leftKeys, exactOrder = true)
        }

        if (canBuildShuffledHashRight(jt)) {
          val local = CascadesCostModel.shuffledHashJoinLocalCost(
            rightStats, leftStats, outStats, conf)
          consider(
            local + leftShuffleEnforce + rightShuffleEnforce,
            outHashDist,
            AnyOrdering)
        }
        if (canBuildShuffledHashLeft(jt)) {
          val local = CascadesCostModel.shuffledHashJoinLocalCost(
            leftStats, rightStats, outStats, conf)
          consider(
            local + leftShuffleEnforce + rightShuffleEnforce,
            outHashDist,
            AnyOrdering)
        }

        // 4. SortMergeJoin
        val leftSortOrder = leftKeys.map(k =>
          org.apache.spark.sql.catalyst.expressions.SortOrder(
            k, org.apache.spark.sql.catalyst.expressions.Ascending))
        val rightSortOrder = rightKeys.map(k =>
          org.apache.spark.sql.catalyst.expressions.SortOrder(
            k, org.apache.spark.sql.catalyst.expressions.Ascending))
        val leftSmjProp =
          PhysicalPropertySet.hashAndOrder(leftKeys, leftSortOrder, exactOrder = true)
        val rightSmjProp =
          PhysicalPropertySet.hashAndOrder(rightKeys, rightSortOrder, exactOrder = true)
        val leftSmjEnforce = PropertyEnforcer.enforceCost(
          PhysicalPropertySet(leftDP.outputDist, leftDP.outputOrder),
          leftSmjProp,
          leftStats,
          conf)
        val rightSmjEnforce = PropertyEnforcer.enforceCost(
          PhysicalPropertySet(rightDP.outputDist, rightDP.outputOrder),
          rightSmjProp,
          rightStats,
          conf)
        val smjLocal = CascadesCostModel.sortMergeJoinLocalCost(leftStats, rightStats, outStats)
        val outSmjOrder = jt match {
          case RightOuter => RequiredOrderingSpec(rightSortOrder)
          case FullOuter => AnyOrdering
          case _ => RequiredOrderingSpec(leftSortOrder)
        }
        consider(smjLocal + leftSmjEnforce + rightSmjEnforce, outHashDist, outSmjOrder)

        (bestCost, bestDist, bestOrder)

      case _ =>
        // Non-equi join: BroadcastNestedLoopJoin or CartesianProduct
        val (buildStats, probeStats, outDist) =
          if (rightStats.sizeInBytes <= leftStats.sizeInBytes) {
            (rightStats, leftStats, leftDP.outputDist)
          } else {
            (leftStats, rightStats, rightDP.outputDist)
          }
        val bnlj = CascadesCostModel.broadcastNestedLoopJoinLocalCost(
          buildStats, probeStats, outStats) +
          CascadesCostModel.broadcastExchangeCost(buildStats, conf)
        (bnlj, outDist, AnyOrdering)
    }
  }

  private def canBuildBroadcastLeft(jt: JoinType): Boolean = jt match {
    case _: InnerLike | RightOuter => true
    case _ => false
  }

  private def canBuildBroadcastRight(jt: JoinType): Boolean = jt match {
    case _: InnerLike | LeftOuter | LeftSemi | LeftAnti => true
    case _ => false
  }

  /**
   * Checks whether Spark's physical planner (JoinSelection / CascadesPhysicalPlanner) can
   * physically broadcast a side based on its raw Spark Statistics rather than DPHyp's
   * heuristically-shrunk size-only effectiveStats.
   */
  private def canPhysicallyBroadcast(rawStats: Statistics, conf: SQLConf): Boolean = {
    val maxBroadcastBytes = CascadesCostModel.broadcastCutoffBytes(rawStats, conf)
    maxBroadcastBytes > 0 && rawStats.sizeInBytes.toDouble <= maxBroadcastBytes
  }

  private def canBuildShuffledHashLeft(jt: JoinType): Boolean = jt match {
    case _: InnerLike | LeftOuter | FullOuter | RightOuter => true
    case _ => false
  }

  private def canBuildShuffledHashRight(jt: JoinType): Boolean = jt match {
    case _: InnerLike | LeftOuter | FullOuter | RightOuter | LeftSemi | LeftAnti => true
    case _ => false
  }

  /**
   * Keep `writtenPlan` when its cost is competitive. A written order that the unfiltered
   * dimension rule rejects (infinite cost) is still replaced.
   */
  private def acceptReorder(
      leaves: Seq[LogicalPlan],
      edges: Seq[HyperEdge],
      writtenPlan: LogicalPlan,
      candidate: DPHypPlan,
      conf: SQLConf,
      weights: CascadesCostWeights): Boolean = {
    if (hasExactJoinStats(leaves, edges) || candidate.cost.isInfinite) {
      return !candidate.cost.isInfinite
    }
    val margin = conf.cascadesSizeOnlyReorderMargin
    if (margin <= 1.0) {
      return true
    }
    scoreWrittenOrder(writtenPlan, leaves, edges, conf, weights) match {
      case Some(writtenCost) if writtenCost.isInfinite =>
        true
      case Some(writtenCost) =>
        // Scan I/O is identical for both trees and dominates a 100 GB fact. Compare the
        // join and shuffle cost above that scan, which is where a bad order shows up.
        val scanCost = leaves.map { leaf =>
          CascadesCostModel.scanCost(
            estimateSizeOnlyLeafStats(leaf, estimateLeafFilterSelectivity(leaf)))
        }.foldLeft(CascadesCost.Zero)(_ + _)
        val candidateJoin = costAboveScan(candidate.cost, scanCost)
        val writtenJoin = costAboveScan(writtenCost, scanCost)
        val writtenTotal = writtenJoin.totalCost(weights)
        val candidateTotal = candidateJoin.totalCost(weights)
        val cheaper = writtenTotal > 0 && candidateTotal * margin < writtenTotal
        // Pulling a trailing broadcast dimension (q48 date_dim) below a non-broadcast
        // join is a structural win. The scan-adjusted cost gap can be small because the
        // dimension itself is tiny, so the margin does not apply to that move.
        val pullsBroadcastEarlier = writtenTotal > 0 &&
          candidateTotal < writtenTotal &&
          outermostIsBroadcastLeaf(writtenPlan, conf)
        if (!cheaper && !pullsBroadcastEarlier) {
          logDebug("Cascades kept the written join order; the estimated saving was inside " +
            s"the size-only margin ($margin).")
        }
        cheaper || pullsBroadcastEarlier
      case None =>
        true
    }
  }

  /** True when the written tree joins a raw-broadcastable leaf last. */
  private def outermostIsBroadcastLeaf(plan: LogicalPlan, conf: SQLConf): Boolean = {
    plan match {
      case Project(_, child) => outermostIsBroadcastLeaf(child, conf)
      case SubqueryAlias(_, child) => outermostIsBroadcastLeaf(child, conf)
      case Join(left, right, _, _, _) =>
        broadcastLeaf(left, conf) || broadcastLeaf(right, conf)
      case _ => false
    }
  }

  private def broadcastLeaf(plan: LogicalPlan, conf: SQLConf): Boolean = {
    !plan.exists(_.isInstanceOf[Join]) &&
      rawScanIsBroadcastable(containedScanBytes(plan), conf)
  }

  private def costAboveScan(total: CascadesCost, scan: CascadesCost): CascadesCost = {
    if (total.isInfinite) {
      CascadesCost.Infinite
    } else {
      CascadesCost(
        cpu = math.max(0.0, total.cpu - scan.cpu),
        memory = math.max(0.0, total.memory - scan.memory),
        network = math.max(0.0, total.network - scan.network),
        io = math.max(0.0, total.io - scan.io))
    }
  }

  /** Cost of the query's own join tree under the same physical model and deferral rule. */
  private def scoreWrittenOrder(
      plan: LogicalPlan,
      leaves: Seq[LogicalPlan],
      edges: Seq[HyperEdge],
      conf: SQLConf,
      weights: CascadesCostWeights): Option[CascadesCost] = {
    val leafSel = leaves.map(estimateLeafFilterSelectivity).toArray
    val leafPlans = leaves.zipWithIndex.map { case (leaf, i) =>
      val eff = estimateSizeOnlyLeafStats(leaf, leafSel(i))
      DPHypPlan(
        nodeSet = 1L << i,
        plan = leaf,
        usedEdgeMask = 0L,
        cost = CascadesCostModel.scanCost(eff),
        outputDist = AnyDistribution,
        outputOrder = AnyOrdering,
        effectiveStats = Some(eff),
        filterSelectivity = leafSel(i))
    }.toArray

    def consumedEdges(nodeSet: Long): Long = {
      var mask = 0L
      var i = 0
      while (i < edges.size) {
        val edge = edges(i)
        if (edge.allNodes != 0L && (edge.allNodes & nodeSet) == edge.allNodes) {
          mask |= (1L << i)
        }
        i += 1
      }
      mask
    }

    def walk(node: LogicalPlan): Option[DPHypPlan] = {
      val idx = leaves.indexWhere(_ eq node)
      if (idx >= 0) {
        Some(leafPlans(idx))
      } else {
        node match {
          case Project(list, child) if list.forall(_.isInstanceOf[Attribute]) =>
            walk(child)
          case SubqueryAlias(_, child) =>
            walk(child)
          case Join(left, right, jt, Some(cond), JoinHint.NONE) =>
            for {
              leftDp <- walk(left)
              rightDp <- walk(right)
            } yield {
              val raw = Join(leftDp.plan, rightDp.plan, jt, Some(cond), JoinHint.NONE)
              val estimated = (leftDp.effectiveStats, rightDp.effectiveStats) match {
                case (Some(leftStats), Some(rightStats)) =>
                  Some(estimateSizeOnlyJoinStats(
                    raw,
                    raw.output,
                    leftStats,
                    rightStats,
                    leftDp.filterSelectivity,
                    rightDp.filterSelectivity,
                    java.lang.Long.bitCount(leftDp.nodeSet),
                    java.lang.Long.bitCount(rightDp.nodeSet),
                    conf))
                case _ => None
              }
              val eff = preferObservedJoinStats(raw, estimated)
              val (joinCost, dist, order) =
                estimatePhysicalJoinCost(raw, leftDp, rightDp, conf, weights, eff)
              val nodeSet = leftDp.nodeSet | rightDp.nodeSet
              val deferred = deferUnfilteredDimension(
                leftDp, rightDp, consumedEdges(nodeSet), edges, leafSel, conf) ||
                deferUnfilteredDimension(
                  rightDp, leftDp, consumedEdges(nodeSet), edges, leafSel, conf)
              val cost = if (deferred || joinCost.isInfinite) {
                CascadesCost.Infinite
              } else {
                leftDp.cost + rightDp.cost + joinCost
              }
              DPHypPlan(
                nodeSet,
                raw,
                consumedEdges(nodeSet),
                cost,
                dist,
                order,
                eff,
                filterSelectivity = 1.0)
            }
          case other if other.children.size == 1 =>
            walk(other.children.head)
          case _ =>
            None
        }
      }
    }

    walk(plan).map(_.cost)
  }

  /**
   * Estimates heuristic filter selectivity for a leaf relation when column/rowCount statistics
   * are absent (e.g., Parquet/ORC/Iceberg tables without ANALYZE TABLE). Recognizes equality,
   * IN-list, and range predicates while ignoring pure IsNotNull checks.
   */
  private def estimateLeafFilterSelectivity(plan: LogicalPlan): Double = {
    def collectPreds(p: LogicalPlan): Seq[Expression] = p match {
      case Filter(cond, child) => splitConjunctivePredicates(cond) ++ collectPreds(child)
      case Project(_, child) => collectPreds(child)
      case SubqueryAlias(_, child) => collectPreds(child)
      case _ => Nil
    }
    val preds = collectPreds(plan)
    var sel = 1.0
    preds.foreach {
      case _: IsNotNull => // do not penalize standard join-key null filters
      case _: EqualTo | _: EqualNullSafe => sel *= 0.15
      case In(_, list) if list.nonEmpty => sel *= math.min(0.5, list.size * 0.1)
      case InSet(_, hset) if hset.nonEmpty => sel *= math.min(0.5, hset.size * 0.1)
      case _: LessThan | _: LessThanOrEqual | _: GreaterThan | _: GreaterThanOrEqual =>
        sel *= 0.33
      case _: Or => sel *= 0.5
      case _ => sel *= 0.5
    }
    math.max(0.01, sel)
  }

  private def avgRowWidth(attrs: Seq[Attribute]): Double = {
    val w = attrs.map(_.dataType.defaultSize.toLong).sum
    math.max(8.0, w.toDouble)
  }

  /**
   * A stage recorded for this exact join shape replaces the size-only guess. Other shapes keep
   * the heuristic so an unseen order can still be costed.
   */
  private def preferObservedJoinStats(
      join: Join,
      estimated: Option[Statistics]): Option[Statistics] = {
    val observed = join.stats
    if (observed.isRuntime && observed.rowCount.isDefined) Some(observed) else estimated
  }

  private def estimateSizeOnlyLeafStats(leaf: LogicalPlan, sel: Double): Statistics = {
    val base = leaf.stats
    // Runtime stats are already the stage output. Scaling them by filter selectivity again
    // would throw away the measurement the next compile is supposed to use.
    if (base.isRuntime && base.rowCount.isDefined) {
      return base
    }
    val (effBytes, effRows) = base.rowCount match {
      case Some(rows) if rows > 0 =>
        val rawRows = rows.toDouble
        val filteredRows = math.max(1.0, rawRows * sel)
        val width = math.max(1.0, base.sizeInBytes.toDouble / rawRows)
        (filteredRows * width, filteredRows)
      case _ =>
        val rawBytes = math.max(1.0, base.sizeInBytes.toDouble)
        val filteredBytes = math.max(1.0, rawBytes * sel)
        val width = avgRowWidth(leaf.output)
        (filteredBytes, math.max(1.0, filteredBytes / width))
    }
    Statistics(
      sizeInBytes = BigInt(effBytes.toLong),
      rowCount = Some(BigInt(effRows.toLong)),
      attributeStats = base.attributeStats)
  }

  /**
   * Largest equi-join distinct count present on both sides. Matches Spark's rule of using
   * one key's NDV as the denominator rather than multiplying every key's NDV.
   */
  private[cascades] def maxEquiNdv(
      join: Join,
      left: Statistics,
      right: Statistics,
      equiDomains: Map[ExprId, Double] = Map.empty): Option[Double] = {
    def ndv(stats: Statistics, attr: Attribute): Option[BigInt] = {
      stats.attributeStats.get(attr).flatMap(_.distinctCount).orElse {
        stats.attributeStats.collectFirst {
          case (a, stat) if a.semanticEquals(attr) => stat.distinctCount
        }.flatten
      }
    }
    join match {
      case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) =>
        val domains = leftKeys.zip(rightKeys).flatMap {
          case (l: Attribute, r: Attribute) =>
            val fromStats = for {
              ln <- ndv(left, l)
              rn <- ndv(right, r)
              if ln > 0 && rn > 0
            } yield math.max(ln.toDouble, rn.toDouble)
            fromStats.orElse {
              if (equiDomains.nonEmpty &&
                  (equiDomains.contains(l.exprId) || equiDomains.contains(r.exprId))) {
                Some(math.max(1.0, math.max(
                  equiDomains.getOrElse(l.exprId, 1.0),
                  equiDomains.getOrElse(r.exprId, 1.0))))
              } else {
                None
              }
            }
          case _ => None
        }
        if (domains.isEmpty) None else Some(domains.max)
      case _ => None
    }
  }

  /**
   * System R / Nereids-style heuristic join cardinality estimator used ONLY when catalog rowCount
   * statistics are absent. Prevents Spark's SizeInBytesOnlyStatsPlanVisitor from assuming full
   * Cartesian explosion (`A * B`) for every join, enabling DPHyp to push selective dimension
   * joins early and prefer composite-key bushy joins over single-key fact-to-fact fanouts!
   */
  private def estimateSizeOnlyJoinStats(
      join: Join,
      projectedAttrs: Seq[Attribute],
      leftEff: Statistics,
      rightEff: Statistics,
      leftSel: Double,
      rightSel: Double,
      leftNodeCount: Int,
      rightNodeCount: Int,
      conf: SQLConf,
      equiDomains: Map[ExprId, Double] = Map.empty): Statistics = {
    val lRows = math.max(1.0, leftEff.rowCount.get.toDouble)
    val rRows = math.max(1.0, rightEff.rowCount.get.toDouble)
    val lBytes = math.max(1.0, leftEff.sizeInBytes.toDouble)
    val rBytes = math.max(1.0, rightEff.sizeInBytes.toDouble)
    val bcastLimit = math.max(
      10.0 * 1024 * 1024,
      conf.autoBroadcastJoinThreshold.toDouble * conf.cascadesMaxBroadcastFactor)
    // Absolute floor for a single-leaf FK dimension. 512 MiB misclassified 1 TB TPC-DS
    // `customer` (~1.8 GiB raw, ~0.9 GiB after a birth-month filter) as a fact-to-fact
    // fanout, so DPHyp joined unfiltered `item` first and exploded the intermediate (q18).
    // 4 GiB covers `customer` at 1 TB without pulling in real facts such as `inventory`
    // (~11.6 GiB). The relative term scales the same rule to larger datasets.
    val mediumDimLimit = math.max(4.0 * 1024 * 1024 * 1024, bcastLimit * 16.0)

    val (numEqui, numNonEqui) = join match {
      case ExtractEquiJoinKeys(_, lKeys, _, nonEquiOpt, _, _, _, _) =>
        val nonEquiCnt = nonEquiOpt.map(splitConjunctivePredicates(_).size).getOrElse(0)
        (lKeys.size, nonEquiCnt)
      case _ =>
        val nonEquiCnt = join.condition.map(splitConjunctivePredicates(_).size).getOrElse(0)
        (0, nonEquiCnt)
    }

    val nonEquiFactor = math.pow(conf.cascadesResidualNonEquiSelectivity, numNonEqui)
    val ndvOpt = if (numEqui > 0) maxEquiNdv(join, leftEff, rightEff, equiDomains) else None
    val outRows: Double = if (numEqui == 0) {
      if (conf.cascadesThetaJoinNonSelective) {
        // Sail prices purely non-equi (theta) joins as NON-selective (1.0) so DPHyp does not
        // pull a near cross-product early on an optimistic 0.33 shrink.
        lRows * rRows
      } else {
        lRows * rRows * math.pow(0.33, math.max(1, numNonEqui))
      }
    } else if (ndvOpt.isDefined) {
      val ndv = ndvOpt.get
      val innerCard = (lRows * rRows) / ndv * nonEquiFactor
      join.joinType match {
        case LeftSemi =>
          math.max(1.0, math.min(lRows, lRows * math.min(1.0, rRows / ndv) * nonEquiFactor))
        case LeftAnti =>
          val matched = math.min(1.0, rRows / ndv)
          math.max(1.0, math.min(lRows, lRows * (1.0 - matched)))
        case LeftOuter => math.max(lRows, innerCard)
        case RightOuter => math.max(rRows, innerCard)
        case _ => math.max(1.0, innerCard)
      }
    } else {
      join.joinType match {
        // EXISTS / NOT EXISTS never multiply rows. Without a distinct count, do not
        // pretend an unfiltered probe deletes half of the left fact (q50 / q93).
        case LeftSemi =>
          val keep = if (rightSel >= 0.85) 0.95 else math.min(0.8, math.max(0.15, rightSel))
          lRows * keep * nonEquiFactor
        case LeftAnti =>
          val keep = if (rightSel >= 0.85) 0.15 else math.min(0.9, math.max(0.5, 1.0 - rightSel))
          lRows * keep
        case LeftOuter => math.max(lRows, lRows * nonEquiFactor)
        case RightOuter => math.max(rRows, rRows * nonEquiFactor)
        case _ =>
          val (smallRows, bigRows, smallBytes, bigBytes, smallSel, smallNodes) =
            if (lBytes <= rBytes) (lRows, rRows, lBytes, rBytes, leftSel, leftNodeCount)
            else (rRows, lRows, rBytes, lBytes, rightSel, rightNodeCount)
          val extraKeyFactor = math.pow(0.2, math.max(0, numEqui - 1))
          // A single-leaf relation is an FK dimension when it is within the absolute cap, or
          // when it is at most 2% of the other side (so a 10 TB `customer` is still a dimension
          // of `catalog_sales`, while `inventory` vs `store_sales` stays a fact-to-fact join).
          def isSingleLeafDimension(
              nodeCount: Int,
              bytes: Double,
              otherBytes: Double): Boolean = {
            nodeCount == 1 && bytes <= math.max(mediumDimLimit, otherBytes * 0.02)
          }
          val leftIsSingleMediumDim = isSingleLeafDimension(leftNodeCount, lBytes, rBytes)
          val rightIsSingleMediumDim = isSingleLeafDimension(rightNodeCount, rBytes, lBytes)

          if (leftNodeCount == 1 && rightNodeCount == 1 &&
            smallBytes <= bcastLimit && bigBytes <= bcastLimit) {
            // Dimension-to-dimension join (e.g., d1.d_week_seq = d2.d_week_seq):
            // typically non-unique attribute join with multi-row fanout!
            val dom = math.max(10.0, math.max(lRows, rRows) * 0.05)
            val est = (lRows * rRows) / math.pow(dom, numEqui.toDouble)
            math.max(math.min(lRows, rRows), est * nonEquiFactor)
          } else if (smallNodes == 1 && (smallBytes <= bcastLimit || smallRows <= 500000.0)) {
            // Single-leaf small dimension joining a fact table or filtered fact subtree:
            // guaranteed 1:1 FK->PK lookup.
            math.max(1.0, bigRows * smallSel * extraKeyFactor * nonEquiFactor)
          } else if (leftIsSingleMediumDim != rightIsSingleMediumDim) {
            // Single-leaf small/medium dimension (e.g. customer ~140 MiB, promotion ~18 KiB)
            // joining a fact table or multi-table filtered fact subtree (even if the filtered
            // fact subtree shrunk below bcastLimit or below the dimension's size, as in q61):
            // always model as FK->PK lookup rather than treating the fact subtree as a composite
            // dimension probing the dimension table!
            val (factRows, dimSel) =
              if (leftIsSingleMediumDim) (rRows, leftSel) else (lRows, rightSel)
            math.max(1.0, factRows * dimSel * extraKeyFactor * nonEquiFactor)
          } else if (smallBytes <= bcastLimit || smallRows <= 500000.0) {
            // Pre-joined multi-table composite dimension (smallNodes > 1, e.g. d1 JOIN d2)
            // joining a large fact table on 1 key: amplifies the fact table by the composite
            // dimension's duplicate-key fanout!
            val compositeFanout = if (smallNodes > 1 && numEqui == 1) {
              math.max(2.0, math.min(20.0, smallRows / 500.0))
            } else {
              1.0
            }
            math.max(1.0, bigRows * smallSel * extraKeyFactor * compositeFanout * nonEquiFactor)
          } else if (leftIsSingleMediumDim && rightIsSingleMediumDim) {
            // Two single-leaf medium dimensions (e.g. customer JOIN customer_demographics)
            math.max(1.0, bigRows * smallSel * extraKeyFactor * nonEquiFactor)
          } else {
            // Large-to-large / fact-to-fact join (or multi-table bushy join): single-key joins
            // risk many-to-many fanout, while composite-key joins (numEqui >= 2) constrain fanout!
            val keyDomain = math.max(100.0, math.max(lRows, rRows) * 0.005)
            val rawFanout = (lRows * rRows) / math.pow(keyDomain, numEqui.toDouble)
            val floor = math.min(lRows, rRows) * 0.1
            math.max(floor, rawFanout * nonEquiFactor)
          }
      }
    }

    val cappedRows = math.max(1.0, math.min(outRows, 1e15))
    val outBytes = math.max(1.0, math.min(cappedRows * avgRowWidth(projectedAttrs), 1e17))
    val carried = projectedAttrs.flatMap { attr =>
      val stat = Seq(leftEff, rightEff).view.flatMap { stats =>
        stats.attributeStats.get(attr).orElse {
          stats.attributeStats.collectFirst {
            case (a, columnStat) if a.semanticEquals(attr) => columnStat
          }
        }
      }.headOption
      stat.map(attr -> _)
    }
    Statistics(
      sizeInBytes = BigInt(outBytes.toLong),
      rowCount = Some(BigInt(cappedRows.toLong)),
      attributeStats = AttributeMap(carried))
  }

  // =====================================================================================
  // Features adapted from LakeSail (lakehq/sail) — gated by SQLConf (see SQLConf.scala),
  // default OFF unless noted, so the branch stays behavior-identical until enabled.
  // =====================================================================================

  /** A distinct count is "present" for an attribute when a ColumnStat carries one. */
  private def knownNdv(stats: Statistics, attr: Attribute): Option[BigInt] = {
    stats.attributeStats.get(attr).flatMap(_.distinctCount).orElse {
      stats.attributeStats.collectFirst {
        case (a, stat) if a.semanticEquals(attr) => stat.distinctCount
      }.flatten
    }
  }

  /**
   * Builds equivalence domains over the join-key columns: columns made equal (directly, or
   * transitively through a chain of equi-predicates) share one domain. For each domain the
   * representative NDV is the max distinct count found across its members (falling back to the
   * min-max span, i.e. Sail's `has_domain_bound`, when no explicit count exists). With
   * `cascadesEquiDomainNdvMerge` enabled, a join key that lacks its own NDV borrows the domain
   * value, weakening the exact-stats prerequisite on star/cyclic schemas.
   */
  private def buildEquiDomains(
      leaves: Seq[LogicalPlan],
      edges: Seq[HyperEdge]): Map[ExprId, Double] = {
    // Union-find over attribute ExprIds via equi predicates.
    val parent = scala.collection.mutable.HashMap.empty[ExprId, ExprId]
    def find(a: ExprId): ExprId = {
      val p = parent.getOrElse(a, a)
      if (p == a) a else {
        val root = find(p)
        parent(a) = root
        root
      }
    }
    def union(a: ExprId, b: ExprId): Unit = {
      val ra = find(a); val rb = find(b)
      if (ra != rb) parent(ra) = rb
    }

    // Register every leaf attribute, then union join-key pairs.
    leaves.foreach { leaf =>
      leaf.output.foreach(a => parent.getOrElseUpdate(a.exprId, a.exprId))
    }
    edges.foreach { e =>
      e.conditions.foreach {
        case EqualTo(l: Attribute, r: Attribute) => union(l.exprId, r.exprId)
        case EqualNullSafe(l: Attribute, r: Attribute) => union(l.exprId, r.exprId)
        case _ =>
      }
    }

    // Group members per root and take the max NDV (falling back to range span).
    val groups = scala.collection.mutable.HashMap.empty[ExprId, ArrayBuffer[Attribute]]
    leaves.foreach { leaf =>
      leaf.output.foreach { a =>
        val root = find(a.exprId)
        groups.getOrElseUpdate(root, ArrayBuffer.empty) += a
      }
    }

    val result = scala.collection.mutable.HashMap.empty[ExprId, Double]
    groups.values.foreach { members =>
      var best: Option[Double] = None
      members.foreach { a =>
        val fromStats = leaves.iterator.flatMap(leaf => knownNdv(leaf.stats, a)).nextOption()
          .map(_.toDouble)
        best = fromStats.orElse(best).map(max => fromStats.map(math.max(max, _)).getOrElse(max))
      }
      if (best.isEmpty) {
        // Range-width proxy: max(min-max+1) over integer/date members.
        var span = 0.0
        members.foreach { a =>
          leaves.iterator.flatMap(leaf => leaf.stats.attributeStats.get(a)).nextOption()
            .foreach { cs =>
              (cs.min, cs.max) match {
                case (Some(mn: Int), Some(mx: Int)) =>
                  span = math.max(span, mx.toDouble - mn.toDouble + 1.0)
                case (Some(mn: Long), Some(mx: Long)) =>
                  span = math.max(span, mx.toDouble - mn.toDouble + 1.0)
                case (Some(mn: java.sql.Date), Some(mx: java.sql.Date)) =>
                  span = math.max(span, mx.getTime.toDouble / 86400000.0 - mn.getTime.toDouble / 86400000.0 + 1.0)
                case _ =>
              }
            }
        }
        best = Some(math.max(1.0, span))
      }
      val domainNdv = math.max(1.0, best.getOrElse(1.0))
      members.foreach(a => result.put(a.exprId, domainNdv))
    }
    result.toMap
  }

  /** Whether an attribute carries a distinct count somewhere in the join region's leaf stats. */
  private def attrKnownNdv(leaves: Seq[LogicalPlan], attr: Attribute): Option[BigInt] = {
    leaves.iterator.flatMap(leaf => knownNdv(leaf.stats, attr)).nextOption()
  }

  /** Sail's `edge_is_low_confidence`: an equi pair lacks NDV on BOTH sides. */
  private def edgeIsLowConfidence(leaves: Seq[LogicalPlan], edge: HyperEdge): Boolean = {
    edge.conditions.exists {
      case EqualTo(l: Attribute, r: Attribute) =>
        attrKnownNdv(leaves, l).isEmpty && attrKnownNdv(leaves, r).isEmpty
      case EqualNullSafe(l: Attribute, r: Attribute) =>
        attrKnownNdv(leaves, l).isEmpty && attrKnownNdv(leaves, r).isEmpty
      case _ => false
    }
  }

  /**
   * Sail's `derive_anchor_relations`: large "fact" leaves are anchors; the guard only applies to
   * joins whose whole relation set is disjoint from them. Relies only on base size, so it works
   * without any ANALYZE stats.
   */
  private def deriveAnchorLeafMask(leaves: Seq[LogicalPlan]): Long = {
    val n = leaves.size
    if (n == 0) return 0L
    val sizes = leaves.map(leaf => math.max(0.0, leaf.stats.sizeInBytes.toDouble)).toArray
    val maxSize = sizes.max
    if (maxSize <= 0.0) return 0L
    val threshold = maxSize * 0.25
    var bits = 0L
    var total = 0.0
    var anchorTotal = 0.0
    var i = 0
    while (i < n) {
      total += sizes(i)
      if (sizes(i) >= threshold) {
        bits |= (1L << i)
        anchorTotal += sizes(i)
      }
      i += 1
    }
    if (bits == 0L) {
      val maxIdx = sizes.indices.maxBy(sizes(_))
      bits = 1L << maxIdx
      anchorTotal = sizes(maxIdx)
    }
    val share = if (total > 0.0) anchorTotal / total else 0.0
    if (share >= 0.55) bits else 0L
  }

  /**
   * Sail's graph-level unanchored-join guard (generalizes the narrow `deferUnfilteredDimension`):
   * a join that is disjoint from the fact anchors is inflated so DPHyp does not pull a
   * speculative many-to-many intermediate before the anchor join filters it. The guard is
   * STRUCTURAL (Sail applies it to any unanchored join): it no longer requires missing NDV, so
   * it fires on the exact-stats branch too. Missing NDV only UPGRADES the penalty via the
   * many-to-many chord exposure term. Scaled by the smaller input row count.
   */
  private[cascades] def unanchoredJoinPenalty(
      left: DPHypPlan,
      right: DPHypPlan,
      anchorMask: Long,
      leaves: Seq[LogicalPlan],
      connectingEdges: Seq[(Int, HyperEdge, Boolean)],
      conf: SQLConf): CascadesCost = {
    val factor = conf.cascadesUnanchoredJoinPenaltyFactor
    if (factor <= 0.0 || anchorMask == 0L) return CascadesCost.Zero
    val union = left.nodeSet | right.nodeSet
    if ((union & anchorMask) != 0L) return CascadesCost.Zero
    if (java.lang.Long.bitCount(union) < conf.cascadesUnanchoredJoinMinRelations) {
      return CascadesCost.Zero
    }
    val lRows = statsOf(left).rowCount.map(_.toDouble).getOrElse(1000.0)
    val rRows = statsOf(right).rowCount.map(_.toDouble).getOrElse(1000.0)
    val base = math.max(1.0, math.min(lRows, rRows) * factor)
    val lowConf = connectingEdges.exists { case (_, e, _) => edgeIsLowConfidence(leaves, e) }
    val chordBoost = if (lowConf) math.max(1.0, math.min(lRows, rRows) * 0.1 * factor) else 0.0
    CascadesCost(cpu = base + chordBoost, memory = 0.0, network = 0.0, io = 0.0)
  }

  /** Effective row count of a subplan: heuristic effectiveStats if present, else its own stats. */
  private def statsOf(dp: DPHypPlan): Statistics = dp.effectiveStats.getOrElse(dp.plan.stats)

  /**
   * Sail-adapted conservative selectivity constants, applied to EVERY physical join candidate so
   * the exact-stats branch costs identical to the size-only branch (Sail uses one estimator):
   * <ul>
   *   <li>`cascadesThetaJoinNonSelective`: a purely non-equi (theta) join is priced as
   *       NON-selective (output = l * r) instead of an optimistic shrink.</li>
   *   <li>`cascadesResidualNonEquiSelectivity`: each residual non-equi predicate on an equi join
   *       shrinks the output by this factor; only applied when set away from the 0.33 default so
   *       base behavior is unchanged.</li>
   * </ul>
   */
  private[cascades] def applyConfigurableSelectivity(
      join: Join,
      outStats: Statistics,
      leftStats: Statistics,
      rightStats: Statistics,
      conf: SQLConf): Statistics = {
    var rowsOut = outStats.rowCount.map(_.toDouble)
    join match {
      case ExtractEquiJoinKeys(_, lKeys, _, nonEquiOpt, _, _, _, _) =>
        val nonEquiCnt = nonEquiOpt.map(splitConjunctivePredicates(_).size).getOrElse(0)
        val resid = conf.cascadesResidualNonEquiSelectivity
        if (math.abs(resid - 0.33) > 1e-9 && nonEquiCnt > 0 && rowsOut.isDefined) {
          rowsOut = rowsOut.map(_ * math.pow(resid, nonEquiCnt.toDouble))
        }
      case _ =>
        if (conf.cascadesThetaJoinNonSelective && rowsOut.isDefined) {
          val l = leftStats.rowCount.map(_.toDouble).getOrElse(1000.0)
          val r = rightStats.rowCount.map(_.toDouble).getOrElse(1000.0)
          rowsOut = Some(l * r)
        }
    }
    val original = outStats.rowCount.map(_.toDouble).getOrElse(0.0)
    rowsOut match {
      case Some(ro) if math.abs(ro - original) > 1e-9 =>
        outStats.copy(rowCount = Some(BigInt(math.max(1L, ro.toLong))))
      case _ => outStats
    }
  }

  /** NDV present for an attribute on a subplan (heuristic effectiveStats preferred). */
  private def ndvIn(dp: DPHypPlan, attr: Attribute): Option[BigInt] = knownNdv(statsOf(dp), attr)

  /**
   * Sail-adapted equivalence-domain NDV fill: when an equi key lacks a distinct count on BOTH
   * sides but the equivalence domain has a member (Sail's `has_domain_bound`), re-estimate the
   * join output with the domain NDV. Fires only when the plain per-key lookup is empty, so
   * fully-analysed joins are untouched.
   */
  private[cascades] def patchMissingKeyNdv(
      join: Join,
      outStats: Statistics,
      left: DPHypPlan,
      right: DPHypPlan,
      equiDomains: Map[ExprId, Double]): Statistics = {
    join match {
      case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) =>
        val anyMissing = leftKeys.zip(rightKeys).exists {
          case (l: Attribute, r: Attribute) =>
            ndvIn(left, l).isEmpty && ndvIn(right, r).isEmpty && equiDomains.contains(l.exprId)
          case _ => false
        }
        if (!anyMissing) return outStats
        maxEquiNdv(join, statsOf(left), statsOf(right), equiDomains) match {
          case Some(ndv) if ndv > 1.0 && outStats.rowCount.isDefined =>
            val l = statsOf(left).rowCount.map(_.toDouble).getOrElse(1000.0)
            val r = statsOf(right).rowCount.map(_.toDouble).getOrElse(1000.0)
            val est = math.max(1.0, (l * r) / ndv)
            outStats.copy(rowCount = Some(BigInt(math.min(est.toLong, Long.MaxValue))))
          case _ => outStats
        }
      case _ => outStats
    }
  }

  /**
   * Sail's spanning-forest / cycle-basis reduction. For the connected subgraph `returnableMask` we
   * take the equi edges fully inside it, build a union-find over key columns, and compute the
   * product of independent domain reductions exactly once — so a cyclic subplan's estimated size
   * does not depend on which edge closed a cycle first. Returns a multiplier in (0, 1].
   */
  private[cascades] def cycleReductionFactor(
      leaves: Seq[LogicalPlan],
      edges: Seq[HyperEdge],
      returnableMask: Long): Double = {
    val domains = buildEquiDomains(leaves, edges)
    if (domains.isEmpty) return 1.0
    val parent = scala.collection.mutable.HashMap.empty[ExprId, ExprId]
    def find(a: ExprId): ExprId = {
      val p = parent.getOrElse(a, a)
      if (p == a) a else { val r = find(p); parent(a) = r; r }
    }
    def union(a: ExprId, b: ExprId): Boolean = {
      val ra = find(a); val rb = find(b)
      if (ra != rb) { parent(ra) = rb; true } else false
    }
    var denom = 1.0
    edges.foreach { e =>
      val inSub = (e.allNodes & returnableMask) == e.allNodes
      if (inSub && e.allNodes != 0L) {
        e.conditions.foreach {
          case EqualTo(l: Attribute, r: Attribute) =>
            if (union(l.exprId, r.exprId)) {
              denom *= math.max(1.0, domains.getOrElse(l.exprId, domains.getOrElse(r.exprId, 1.0)))
            }
          case EqualNullSafe(l: Attribute, r: Attribute) =>
            if (union(l.exprId, r.exprId)) {
              denom *= math.max(1.0, domains.getOrElse(l.exprId, domains.getOrElse(r.exprId, 1.0)))
            }
          case _ =>
        }
      }
    }
    if (denom <= 1.0) 1.0 else 1.0 / denom
  }

  }
