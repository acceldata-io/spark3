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
import org.apache.spark.sql.catalyst.expressions.{And, Ascending, Attribute, AttributeSet, Expression, PredicateHelper, SortOrder}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide, PushDownPredicates}
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.{Inner, InnerLike, JoinType}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, JoinHint, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, JOIN}
import org.apache.spark.sql.internal.SQLConf

// ============================================================================
// Logical & Physical Memo Operators for Cascades Join Space Exploration
// ============================================================================

private[cascades] case class MemoLogicalLeaf(plan: LogicalPlan, leafId: Int)
    extends CascadesOperator {
  override def isLogical: Boolean = true
  override def operatorKey: Any = ("MemoLogicalLeaf", leafId)
}

private[cascades] case class MemoPhysicalLeaf(plan: LogicalPlan, leafId: Int)
    extends CascadesOperator {
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("MemoPhysicalLeaf", leafId)
}

private[cascades] case class MemoLogicalInnerJoin(conditions: Seq[Expression])
    extends CascadesOperator {
  private val canonicalConds: Set[Expression] = conditions.map(_.canonicalized).toSet
  override def isLogical: Boolean = true
  override def operatorKey: Any = ("MemoLogicalInnerJoin", canonicalConds)
}

private[cascades] case class MemoPhysicalBHJ(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    conditions: Seq[Expression],
    buildSide: BuildSide) extends CascadesOperator {
  private val canonicalConds: Set[Expression] = conditions.map(_.canonicalized).toSet
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("MemoPhysicalBHJ", buildSide, canonicalConds)
}

private[cascades] case class MemoPhysicalSHJ(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    conditions: Seq[Expression],
    buildSide: BuildSide) extends CascadesOperator {
  private val canonicalConds: Set[Expression] = conditions.map(_.canonicalized).toSet
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("MemoPhysicalSHJ", buildSide, canonicalConds)
}

private[cascades] case class MemoPhysicalSMJ(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    conditions: Seq[Expression]) extends CascadesOperator {
  private val canonicalConds: Set[Expression] = conditions.map(_.canonicalized).toSet
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("MemoPhysicalSMJ", canonicalConds)
}

private[cascades] case class MemoPhysicalNLJ(conditions: Seq[Expression])
    extends CascadesOperator {
  private val canonicalConds: Set[Expression] = conditions.map(_.canonicalized).toSet
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("MemoPhysicalNLJ", canonicalConds)
}

/**
 * Exhaustive Cascades Memo join optimizer for small-to-medium inner join graphs
 * (`<= spark.sql.cbo.cascades.joinReorder.exhaustiveThreshold`, default 6).
 *
 * Uses the full Cascades architecture (Memo + Groups + GroupExpressions + LIFO TaskScheduler +
 * Columbia Branch-and-Bound + Physical Property Enforcement):
 * - Transformation rules:
 *   1. `JoinCommutativityRule`: `A JOIN B -> B JOIN A`
 *   2. `JoinAssociativityRule`: `(A JOIN B) JOIN C -> A JOIN (B JOIN C)` (splitting predicates)
 *   3. `JoinRightAssociativityRule`: `A JOIN (B JOIN C) -> (A JOIN B) JOIN C`
 * - Implementation rules:
 *   1. `LeafImplementationRule`: `MemoLogicalLeaf -> MemoPhysicalLeaf`
 *   2. `JoinImplementationRule`: `MemoLogicalInnerJoin -> BHJ(Left/Right), SHJ(Left/Right), SMJ`
 *      (or `NLJ` for non-equi joins)
 * - Physical properties (`HashDistribution` + `RequiredOrderingSpec` + `BroadcastDistributionSpec`)
 *   pushed top-down and derived bottom-up so shuffle & sort reuse across consecutive joins is
 *   accurately reflected in the join order chosen!
 */
object CascadesMemoJoinReorder extends PredicateHelper with Logging {

  /**
   * Runs full Cascades Memo exploration & optimization on an inner join tree.
   */
  def optimize(
      leaves: Seq[LogicalPlan],
      allConditions: Seq[Expression],
      initialPlan: LogicalPlan,
      expectedOutput: Seq[Attribute],
      conf: SQLConf): Option[LogicalPlan] = {
    val memo = new Memo(conf.cascadesMaxGroups)
    val leafIdMap = leaves.zipWithIndex.toMap

    // Build initial CascadesPlanTree from the existing inner join tree
    def buildTree(plan: LogicalPlan): Option[CascadesPlanTree] = plan match {
      case j @ Join(left, right, _: InnerLike, Some(cond), JoinHint.NONE) =>
        for {
          lTree <- buildTree(left)
          rTree <- buildTree(right)
        } yield {
          val conds = splitConjunctivePredicates(cond)
          val lProps = LogicalProperties(j.output, j.outputSet, j.stats)
          CascadesPlanTree(MemoLogicalInnerJoin(conds), Seq(lTree, rTree), Some(lProps))
        }
      case Project(projectList, j @ Join(_, _, _: InnerLike, Some(_), JoinHint.NONE))
          if projectList.forall(_.isInstanceOf[Attribute]) =>
        buildTree(j)
      case other =>
        leafIdMap.get(other).map { id =>
          val lProps = LogicalProperties(other.output, other.outputSet, other.stats)
          CascadesPlanTree(MemoLogicalLeaf(other, id), Nil, Some(lProps))
        }
    }

    val initialTree = buildTree(initialPlan).getOrElse(return None)
    val rootGroup = memo.init(initialTree)

    val transformationRules: Seq[CascadesRule] = Seq(
      JoinCommutativityRule,
      JoinLeftAssociativityRule,
      JoinRightAssociativityRule
    )
    val implementationRules: Seq[CascadesRule] = Seq(
      LeafImplementationRule,
      InnerJoinImplementationRule
    )

    val ctx = new CascadesContext(
      conf = conf,
      memo = memo,
      transformationRules = transformationRules,
      implementationRules = implementationRules,
      propertyHandler = LogicalMemoPropertyHandler)

    val scheduler = new CascadesTaskScheduler()
    scheduler.run(OptimizeGroupTask(rootGroup, TaskContext(PhysicalPropertySet.Any)), ctx)

    memo.extractBestPlan(rootGroup, PhysicalPropertySet.Any).map { extracted =>
      val logicalResult = reconstructLogicalPlan(extracted)
      val out = logicalResult.output
      val matchesOutput = out.length == expectedOutput.length &&
        out.zip(expectedOutput).forall { case (a, b) => a.semanticEquals(b) }
      if (matchesOutput) logicalResult else Project(expectedOutput, logicalResult)
    }
  }

  private def reconstructLogicalPlan(node: ExtractedPhysicalPlan): LogicalPlan = {
    node.operator match {
      case MemoPhysicalLeaf(plan, _) => plan
      case MemoPhysicalBHJ(_, _, conds, _) =>
        Join(
          reconstructLogicalPlan(node.children(0)),
          reconstructLogicalPlan(node.children(1)),
          Inner,
          conds.reduceOption(And),
          JoinHint.NONE)
      case MemoPhysicalSHJ(_, _, conds, _) =>
        Join(
          reconstructLogicalPlan(node.children(0)),
          reconstructLogicalPlan(node.children(1)),
          Inner,
          conds.reduceOption(And),
          JoinHint.NONE)
      case MemoPhysicalSMJ(_, _, conds) =>
        Join(
          reconstructLogicalPlan(node.children(0)),
          reconstructLogicalPlan(node.children(1)),
          Inner,
          conds.reduceOption(And),
          JoinHint.NONE)
      case MemoPhysicalNLJ(conds) =>
        Join(
          reconstructLogicalPlan(node.children(0)),
          reconstructLogicalPlan(node.children(1)),
          Inner,
          conds.reduceOption(And),
          JoinHint.NONE)
      case other =>
        throw new IllegalStateException(s"Unexpected Cascades Memo operator: $other")
    }
  }

  /** Helper to compute LogicalProperties for a join between two existing Groups. */
  private def computeJoinLogicalProps(
      leftGroup: Group,
      rightGroup: Group,
      conds: Seq[Expression]): LogicalProperties = {
    // Build lightweight proxy leaf plans carrying each group's exact stats & output attributes
    // so Spark's own JoinEstimation computes accurate join cardinality & column stats!
    val lProxy = StatsProxyPlan(leftGroup.logicalProperties)
    val rProxy = StatsProxyPlan(rightGroup.logicalProperties)
    val proxyJoin = Join(lProxy, rProxy, Inner, conds.reduceOption(And), JoinHint.NONE)
    val stats = proxyJoin.stats
    val out = leftGroup.logicalProperties.output ++ rightGroup.logicalProperties.output
    LogicalProperties(out, AttributeSet(out), stats)
  }

  /**
   * Rule 1: Join Commutativity (`A JOIN B -> B JOIN A`).
   */
  private object JoinCommutativityRule extends CascadesRule {
    override val id: Int = 1
    override val name: String = "JoinCommutativity"
    override val ruleType: CascadesRuleType = TransformationRuleType

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[MemoLogicalInnerJoin]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val op = expr.operator.asInstanceOf[MemoLogicalInnerJoin]
      val leftG = expr.children(0).canonicalGroup
      val rightG = expr.children(1).canonicalGroup
      val leftRef = CascadesPlanTree(GroupRefOperator(leftG.id), Nil, existingGroup = Some(leftG))
      val rightRef =
        CascadesPlanTree(GroupRefOperator(rightG.id), Nil, existingGroup = Some(rightG))
      Seq(CascadesPlanTree(
        MemoLogicalInnerJoin(op.conditions),
        Seq(rightRef, leftRef),
        Some(expr.group.canonicalGroup.logicalProperties)))
    }
  }

  /**
   * Rule 2: Join Left-to-Right Associativity (`(A JOIN B) JOIN C -> A JOIN (B JOIN C)`).
   * Rejects Cartesian products (only produces `B JOIN C` when a predicate connects B and C).
   */
  private object JoinLeftAssociativityRule extends CascadesRule {
    override val id: Int = 2
    override val name: String = "JoinLeftAssociativity"
    override val ruleType: CascadesRuleType = TransformationRuleType
    override val needsChildExploration: Boolean = true

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[MemoLogicalInnerJoin]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val topOp = expr.operator.asInstanceOf[MemoLogicalInnerJoin]
      val leftGroup = expr.children(0).canonicalGroup
      val cGroup = expr.children(1).canonicalGroup
      val results = ArrayBuffer.empty[CascadesPlanTree]

      leftGroup.logicalExpressions.toSeq.foreach {
        case leftJoinExpr if leftJoinExpr.operator.isInstanceOf[MemoLogicalInnerJoin] =>
          val bottomOp = leftJoinExpr.operator.asInstanceOf[MemoLogicalInnerJoin]
          val aGroup = leftJoinExpr.children(0).canonicalGroup
          val bGroup = leftJoinExpr.children(1).canonicalGroup

          val allConds = topOp.conditions ++ bottomOp.conditions
          val bOut = bGroup.logicalProperties.outputSet
          val cOut = cGroup.logicalProperties.outputSet
          val bcOut = bOut ++ cOut

          // Predicates evaluable on (B, C) that reference both B and C
          val (bcConds, topConds) = allConds.partition { p =>
            p.references.subsetOf(bcOut) &&
              p.references.intersect(bOut).nonEmpty &&
              p.references.intersect(cOut).nonEmpty
          }

          // Prune Cartesian products (avoid blowing up Memo space with cross joins)
          if (bcConds.nonEmpty && topConds.nonEmpty) {
            val aOut = aGroup.logicalProperties.outputSet
            val topValid = topConds.forall(p => p.references.subsetOf(aOut ++ bcOut)) &&
              topConds.exists(p =>
                p.references.intersect(aOut).nonEmpty && p.references.intersect(bcOut).nonEmpty)
            if (topValid) {
              val bcProps = computeJoinLogicalProps(bGroup, cGroup, bcConds)
              val aRef =
                CascadesPlanTree(GroupRefOperator(aGroup.id), Nil, existingGroup = Some(aGroup))
              val bRef =
                CascadesPlanTree(GroupRefOperator(bGroup.id), Nil, existingGroup = Some(bGroup))
              val cRef =
                CascadesPlanTree(GroupRefOperator(cGroup.id), Nil, existingGroup = Some(cGroup))
              val bcTree = CascadesPlanTree(
                MemoLogicalInnerJoin(bcConds),
                Seq(bRef, cRef),
                Some(bcProps))
              results += CascadesPlanTree(
                MemoLogicalInnerJoin(topConds),
                Seq(aRef, bcTree),
                Some(expr.group.canonicalGroup.logicalProperties))
            }
          }
        case _ =>
      }
      results.toSeq
    }
  }

  /**
   * Rule 3: Join Right-to-Left Associativity (`A JOIN (B JOIN C) -> (A JOIN B) JOIN C`).
   * Together with Commutativity and Left Associativity, generates the full bushy join space!
   */
  private object JoinRightAssociativityRule extends CascadesRule {
    override val id: Int = 3
    override val name: String = "JoinRightAssociativity"
    override val ruleType: CascadesRuleType = TransformationRuleType
    override val needsChildExploration: Boolean = true

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[MemoLogicalInnerJoin]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val topOp = expr.operator.asInstanceOf[MemoLogicalInnerJoin]
      val aGroup = expr.children(0).canonicalGroup
      val rightGroup = expr.children(1).canonicalGroup
      val results = ArrayBuffer.empty[CascadesPlanTree]

      rightGroup.logicalExpressions.toSeq.foreach {
        case rightJoinExpr if rightJoinExpr.operator.isInstanceOf[MemoLogicalInnerJoin] =>
          val bottomOp = rightJoinExpr.operator.asInstanceOf[MemoLogicalInnerJoin]
          val bGroup = rightJoinExpr.children(0).canonicalGroup
          val cGroup = rightJoinExpr.children(1).canonicalGroup

          val allConds = topOp.conditions ++ bottomOp.conditions
          val aOut = aGroup.logicalProperties.outputSet
          val bOut = bGroup.logicalProperties.outputSet
          val abOut = aOut ++ bOut

          val (abConds, topConds) = allConds.partition { p =>
            p.references.subsetOf(abOut) &&
              p.references.intersect(aOut).nonEmpty &&
              p.references.intersect(bOut).nonEmpty
          }

          if (abConds.nonEmpty && topConds.nonEmpty) {
            val cOut = cGroup.logicalProperties.outputSet
            val topValid = topConds.forall(p => p.references.subsetOf(abOut ++ cOut)) &&
              topConds.exists(p =>
                p.references.intersect(abOut).nonEmpty && p.references.intersect(cOut).nonEmpty)
            if (topValid) {
              val abProps = computeJoinLogicalProps(aGroup, bGroup, abConds)
              val aRef =
                CascadesPlanTree(GroupRefOperator(aGroup.id), Nil, existingGroup = Some(aGroup))
              val bRef =
                CascadesPlanTree(GroupRefOperator(bGroup.id), Nil, existingGroup = Some(bGroup))
              val cRef =
                CascadesPlanTree(GroupRefOperator(cGroup.id), Nil, existingGroup = Some(cGroup))
              val abTree = CascadesPlanTree(
                MemoLogicalInnerJoin(abConds),
                Seq(aRef, bRef),
                Some(abProps))
              results += CascadesPlanTree(
                MemoLogicalInnerJoin(topConds),
                Seq(abTree, cRef),
                Some(expr.group.canonicalGroup.logicalProperties))
            }
          }
        case _ =>
      }
      results.toSeq
    }
  }

  /** Implementation rule: LogicalLeaf -> PhysicalLeaf. */
  private object LeafImplementationRule extends CascadesRule {
    override val id: Int = 10
    override val name: String = "LeafImplementation"
    override val ruleType: CascadesRuleType = ImplementationRuleType

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[MemoLogicalLeaf]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val op = expr.operator.asInstanceOf[MemoLogicalLeaf]
      Seq(CascadesPlanTree(
        MemoPhysicalLeaf(op.plan, op.leafId),
        Nil,
        Some(expr.group.canonicalGroup.logicalProperties)))
    }
  }

  /**
   * Implementation rule: LogicalInnerJoin -> {BHJ(BuildRight), BHJ(BuildLeft),
   * SHJ(BuildRight), SHJ(BuildLeft), SMJ} (or NLJ for non-equi joins).
   */
  private object InnerJoinImplementationRule extends CascadesRule {
    override val id: Int = 11
    override val name: String = "InnerJoinImplementation"
    override val ruleType: CascadesRuleType = ImplementationRuleType

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[MemoLogicalInnerJoin]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val op = expr.operator.asInstanceOf[MemoLogicalInnerJoin]
      val leftG = expr.children(0).canonicalGroup
      val rightG = expr.children(1).canonicalGroup
      val lRef = CascadesPlanTree(GroupRefOperator(leftG.id), Nil, existingGroup = Some(leftG))
      val rRef = CascadesPlanTree(GroupRefOperator(rightG.id), Nil, existingGroup = Some(rightG))
      val props = Some(expr.group.canonicalGroup.logicalProperties)

      val proxyJoin = Join(
        StatsProxyPlan(leftG.logicalProperties),
        StatsProxyPlan(rightG.logicalProperties),
        Inner,
        op.conditions.reduceOption(And),
        JoinHint.NONE)

      proxyJoin match {
        case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) =>
          Seq(
            CascadesPlanTree(
              MemoPhysicalBHJ(leftKeys, rightKeys, op.conditions, BuildRight),
              Seq(lRef, rRef),
              props),
            CascadesPlanTree(
              MemoPhysicalBHJ(leftKeys, rightKeys, op.conditions, BuildLeft),
              Seq(lRef, rRef),
              props),
            CascadesPlanTree(
              MemoPhysicalSHJ(leftKeys, rightKeys, op.conditions, BuildRight),
              Seq(lRef, rRef),
              props),
            CascadesPlanTree(
              MemoPhysicalSHJ(leftKeys, rightKeys, op.conditions, BuildLeft),
              Seq(lRef, rRef),
              props),
            CascadesPlanTree(
              MemoPhysicalSMJ(leftKeys, rightKeys, op.conditions),
              Seq(lRef, rRef),
              props)
          )
        case _ =>
          Seq(CascadesPlanTree(MemoPhysicalNLJ(op.conditions), Seq(lRef, rRef), props))
      }
    }
  }

  /**
   * StarRocks / Doris Nereids style Property & Cost Handler for the logical-physical join Memo.
   */
  private object LogicalMemoPropertyHandler extends PhysicalPropertyAndCostHandler {
    override def deriveRequiredChildProperties(
        expr: GroupExpression,
        parentRequiredProp: PhysicalPropertySet): Seq[Seq[PhysicalPropertySet]] = {
      expr.operator match {
        case _: MemoPhysicalLeaf => Seq(Nil)

        case MemoPhysicalBHJ(_, _, _, BuildRight) =>
          // Probe side inherits parent distribution if any (zero extra shuffle above!)
          Seq(Seq(parentRequiredProp, PhysicalPropertySet.Broadcast))

        case MemoPhysicalBHJ(_, _, _, BuildLeft) =>
          Seq(Seq(PhysicalPropertySet.Broadcast, parentRequiredProp))

        case MemoPhysicalSHJ(leftKeys, rightKeys, _, _) =>
          Seq(Seq(
            PhysicalPropertySet.hash(leftKeys, exactOrder = true),
            PhysicalPropertySet.hash(rightKeys, exactOrder = true)))

        case MemoPhysicalSMJ(leftKeys, rightKeys, _) =>
          val leftOrd = leftKeys.map(k => SortOrder(k, Ascending))
          val rightOrd = rightKeys.map(k => SortOrder(k, Ascending))
          Seq(Seq(
            PhysicalPropertySet.hashAndOrder(leftKeys, leftOrd, exactOrder = true),
            PhysicalPropertySet.hashAndOrder(rightKeys, rightOrd, exactOrder = true)))

        case _: MemoPhysicalNLJ =>
          Seq(Seq(PhysicalPropertySet.Any, PhysicalPropertySet.Broadcast))

        case _ => Nil
      }
    }

    override def deriveOutputProperty(
        expr: GroupExpression,
        childOutputProps: Seq[PhysicalPropertySet]): PhysicalPropertySet = {
      expr.operator match {
        case _: MemoPhysicalLeaf => PhysicalPropertySet.Any
        case MemoPhysicalBHJ(_, _, _, BuildRight) => childOutputProps(0)
        case MemoPhysicalBHJ(_, _, _, BuildLeft) => childOutputProps(1)
        case MemoPhysicalSHJ(leftKeys, _, _, _) =>
          PhysicalPropertySet.hash(leftKeys, exactOrder = true)
        case MemoPhysicalSMJ(leftKeys, _, _) =>
          val leftOrd = leftKeys.map(k => SortOrder(k, Ascending))
          PhysicalPropertySet.hashAndOrder(leftKeys, leftOrd, exactOrder = true)
        case _: MemoPhysicalNLJ => childOutputProps(0)
        case _ => PhysicalPropertySet.Any
      }
    }

    override def computeLocalCost(expr: GroupExpression, conf: SQLConf): CascadesCost = {
      val outStats = expr.group.canonicalGroup.logicalProperties.stats
      expr.operator match {
        case _: MemoPhysicalLeaf =>
          CascadesCostModel.scanCost(outStats)

        case MemoPhysicalBHJ(_, _, _, BuildRight) =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.broadcastHashJoinLocalCost(rStats, lStats, outStats, conf)

        case MemoPhysicalBHJ(_, _, _, BuildLeft) =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.broadcastHashJoinLocalCost(lStats, rStats, outStats, conf)

        case MemoPhysicalSHJ(_, _, _, BuildRight) =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.shuffledHashJoinLocalCost(rStats, lStats, outStats, conf)

        case MemoPhysicalSHJ(_, _, _, BuildLeft) =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.shuffledHashJoinLocalCost(lStats, rStats, outStats, conf)

        case _: MemoPhysicalSMJ =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.sortMergeJoinLocalCost(lStats, rStats, outStats)

        case _: MemoPhysicalNLJ =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.broadcastNestedLoopJoinLocalCost(rStats, lStats, outStats)

        case _ => CascadesCost.Infinite
      }
    }
  }

  /**
   * Lightweight proxy LeafNode carrying pre-computed LogicalProperties & Statistics so Spark's
   * `JoinEstimation` can compute exact join cardinality & column statistics for Memo groups.
   */
  private case class StatsProxyPlan(props: LogicalProperties)
      extends org.apache.spark.sql.catalyst.plans.logical.LeafNode {
    override def output: Seq[Attribute] = props.output
    override def computeStats(): org.apache.spark.sql.catalyst.plans.logical.Statistics =
      props.stats
  }
}

/**
 * Catalyst Logical Optimizer Rule integrating the Cascades-based CBO into Apache Spark's
 * Catalyst pipeline (enabled via `spark.sql.cbo.cascades.enabled = true`).
 *
 * Multi-tier adaptive strategy (combining Apache Doris Nereids & StarRocks CBO):
 * 1. **Small pure-inner join graphs** (`3 <= n <= cascadesJoinReorderExhaustiveThreshold`) with a
 *    distinct count on every equijoin key: explored via [[CascadesMemoJoinReorder]] (full Cascades
 *    Memo + Commutativity + Left/Right Associativity + BHJ/SHJ/SMJ physical costing + Property
 *    Enforcement + Branch-and-Bound).
 * 2. **Medium or non-inner join graphs** (Inner + Cross + LeftOuter + RightOuter + LeftSemi +
 *    LeftAnti, up to `cascadesJoinReorderDPHypThreshold` = 20 tables) that have a distinct count
 *    on every equijoin key: explored via [[DPHypJoinReorder]].
 * 3. **Missing distinct counts**: the written join order is kept, which is Spark's plan when it
 *    cannot cost an equijoin. The size-only foreign-key guess is not used.
 * 4. **Large join graphs** (`> cascadesJoinReorderDPHypThreshold`) that do have distinct counts:
 *    Optimized via [[DPHypJoinReorder]]'s physical-cost greedy fallback.
 * 5. **Cost-Based Eager Aggregation** (`spark.sql.cbo.cascades.eagerAggregate.enabled`):
 *    Explores partial aggregation pushdown below inner joins via [[EagerAggregateRule]] and only
 *    accepts it when total Cascades cost decreases!
 */
object CascadesLogicalOptimizer extends Rule[LogicalPlan] with PredicateHelper with Logging {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.cascadesOptimizerEnabled || !conf.cboEnabled) {
      return plan
    }

    // Row counts and byte sizes recorded from earlier AQE stages. Applied here, after predicate
    // pushdown, so the shape matches the logical link captured at execution.
    if (conf.cascadesRuntimeStatsEnabled) {
      CascadesObservedStats.apply(plan)
    }

    // Step 1: Join Reordering (Cascades Memo / DPHyp / Physical-Cost Greedy)
    val joinReordered = if (conf.joinReorderEnabled) {
      val transformed = plan.transformDownWithPruning(_.containsPattern(JOIN), ruleId) {
        case j @ Join(_, _, jt, Some(_), JoinHint.NONE)
            if DPHypJoinReorder.isSupportedJoinType(jt) =>
          optimizeJoinSubtree(j, j.output)
        case p @ Project(projectList, j @ Join(_, _, jt, Some(_), JoinHint.NONE))
            if projectList.forall(_.isInstanceOf[Attribute]) &&
               DPHypJoinReorder.isSupportedJoinType(jt) =>
          optimizeJoinSubtree(p, p.output)
      }
      // Unwrap marker nodes back to standard Join nodes
      transformed.transform {
        case CascadesOrderedJoin(left, right, jt, cond) =>
          Join(left, right, jt, cond, JoinHint.NONE)
      }
    } else {
      plan
    }

    // Step 2: Cost-Based Eager Aggregation Pushdown
    val aggRewritten = if (conf.cascadesEagerAggregateEnabled) {
      joinReordered.transformUpWithPruning(_.containsPattern(AGGREGATE), ruleId) {
        case agg: Aggregate =>
          EagerAggregateRule.tryPushDown(agg, conf).getOrElse(agg)
      }
    } else {
      joinReordered
    }

    // Step 3 (Sail-adapted, gated): copy selective dimension key values down below an Aggregate
    // as a deduplicated LeftSemi reduction of the fact, before feeding the join (see
    // EarlyDimensionKeyPushdownRule). Runs after eager-agg so it sees the final aggregate shape.
    val dimensionReduced = if (conf.cascadesEarlyDimensionKeyPushdown) {
      aggRewritten.transformUpWithPruning(_.containsPattern(AGGREGATE), ruleId) {
        case agg: Aggregate =>
          EarlyDimensionKeyPushdownRule.tryPushDown(agg, conf).getOrElse(agg)
      }
    } else {
      aggRewritten
    }

    dimensionReduced
  }

  private def optimizeJoinSubtree(
      plan: LogicalPlan,
      expectedOutput: Seq[Attribute]): LogicalPlan = {
    // Push down any single-side Filters sitting between joins (e.g. predicates extracted from OR
    // join conditions) so DPHypJoinReorder.buildHyperGraph sees all underlying join leaves instead
    // of stopping at an intermediate Filter barrier.
    var preparedPlan = plan
    var iter = 0
    var changed = true
    while (changed && iter < 4) {
      val next = PushDownPredicates.apply(preparedPlan)
      changed = !(next fastEquals preparedPlan)
      preparedPlan = next
      iter += 1
    }

    val result = DPHypJoinReorder.buildHyperGraph(preparedPlan) match {
      case Some((leaves, edges)) if DPHypJoinReorder.hasExactJoinStats(leaves, edges) =>
        val isPureInner = edges.forall(_.joinType.isInstanceOf[InnerLike])
        val reorderedOpt =
          if (isPureInner && leaves.size <= conf.cascadesJoinReorderExhaustiveThreshold) {
            // Tier 1: Full Cascades Memo + TaskScheduler + Physical Property Enforcement
            CascadesMemoJoinReorder
              .optimize(leaves, edges.flatMap(_.conditions), preparedPlan, expectedOutput, conf)
              .orElse(DPHypJoinReorder.reorder(
                leaves, edges, expectedOutput, conf, preparedPlan))
          } else {
            // Tier 2 & 3: DPHyp hypergraph DP (with non-inner conflict rules) or Greedy fallback
            DPHypJoinReorder.reorder(leaves, edges, expectedOutput, conf, preparedPlan)
          }
        // Structural guard: a single large fact joined to much smaller dims are already
        // near-optimal in the written order, and Spark's InjectRuntimeFilter rule sizes runtime
        // Bloom filters from the planner's estimates — reordering (and the CBO's tighter
        // estimates) can shrink or drop those filters onto the big fact scan and make the query
        // 2-6x slower.
        val structuralSkip = conf.cascadesSkipScanBoundReorder && isScanBoundStar(leaves)
        // Precise bloom-aware guard: refuse a reorder that would lose predicted runtime-filter
        // benefit on the scan. Compare the written vs the candidate tree's predicted benefit.
        // Unlike the structural guard this also prices the filter, so a reorder that keeps equal
        // benefit (e.g. a pure ordering/agg win like q98) is still allowed.
        val preciseSkip = conf.cascadesRuntimeFilterAwareGuard &&
          reorderedOpt.isDefined &&
          runtimeFilterBenefit(preparedPlan) * conf.cascadesRuntimeFilterGuardMargin >
            runtimeFilterBenefit(reorderedOpt.get)
        if (structuralSkip || preciseSkip) plan else reorderedOpt.getOrElse(plan)

      case _ =>
        // A distinct count is missing on some equijoin, or the keys are not bare columns
        // (`upper(ca_country)` in TPC-DS q24a). Spark's CBO then keeps the written join
        // order. The size-only heuristic would treat the smaller table as a 1:1 foreign
        // key and can join it on one predicate before the rest of the condition applies.
        plan
    }
    markOrdered(result)
  }

  /**
   * Scan-bound-star guard predicate. Returns true when the reorderable region is a single large
   * 'fact' relation joined to one or more much smaller dimension tables. Classification is purely
   * structural (relative byte sizes), so it is stats-independent and cannot be polluted by NDV
   * estimates. Requires every leaf to carry a positive size; if any leaf has no size estimate we
   * refuse to classify (guard does not fire).
   */
  private[cascades] def isScanBoundStar(leaves: Seq[LogicalPlan]): Boolean = {
    if (leaves.size < 2) {
      return false
    }
    val sizes: Seq[Double] = leaves.map(l => l.stats.sizeInBytes.toDouble)
    if (sizes.exists(_ <= 0.0) || sizes.forall(s => java.lang.Double.isNaN(s) || s <= 0.0)) {
      return false
    }
    val maxSize = sizes.max
    val frac = conf.cascadesSkipScanBoundFactFraction
    // Exactly one relation strictly above frac*max -> one fact, all others small dims.
    sizes.count(_ > maxSize * frac) == 1
  }

  /**
   * Predicted InjectRuntimeFilter benefit of a join tree. Spark's runtime-Bloom rule injects a
   * filter on the big (application) side when the small (creation) side carries a selective
   * predicate, and sizes the bloom from the creation side's estimated row count. This proxy sums,
   * over every join, the estimated row count of any child subtree that contains a selective
   * Filter — a stand-in for 'how much filtering the fact scan would get'. Comparing this across
   * the written and the reordered tree lets the optimizer refuse reorders that would shrink or
   * drop those filters, while allowing reorders that keep equal benefit.
   */
  private[cascades] def runtimeFilterBenefit(plan: LogicalPlan): Double = {
    var benefit = 0.0
    plan.foreachUp {
      case Join(l, r, _, Some(_), _) =>
        benefit += filterSourceScore(l) + filterSourceScore(r)
      case _ =>
    }
    benefit
  }

  private def filterSourceScore(side: LogicalPlan): Double = {
    // A runtime filter is worthwhile only when the creation side has a selective filter and a
    // known (non-negative) row count; the estimated row count doubles as the bloom's expected
    // item count (bigger = more filter capacity, fewer false positives).
    if (side.exists(_.isInstanceOf[Filter])) {
      side.stats.rowCount.filter(_.signum >= 0).map(_.toDouble).getOrElse(0.0)
    } else {
      0.0
    }
  }

  private def markOrdered(plan: LogicalPlan): LogicalPlan = plan match {
    case Join(left, right, jt, cond, JoinHint.NONE) if DPHypJoinReorder.isSupportedJoinType(jt) =>
      CascadesOrderedJoin(markOrdered(left), markOrdered(right), jt, cond)
    case p @ Project(projectList, j @ Join(_, _, jt, _, JoinHint.NONE))
        if projectList.forall(_.isInstanceOf[Attribute]) &&
           DPHypJoinReorder.isSupportedJoinType(jt) =>
      p.copy(child = markOrdered(j))
    case other => other
  }
}

/** Temporary wrapper preventing top-down re-entry into an already-optimized join subtree. */
private[cascades] case class CascadesOrderedJoin(
    left: LogicalPlan,
    right: LogicalPlan,
    joinType: JoinType,
    condition: Option[Expression])
  extends org.apache.spark.sql.catalyst.plans.logical.BinaryNode {
  override def output: Seq[Attribute] = left.output ++ right.output
  override protected def withNewChildrenInternal(
      newLeft: LogicalPlan,
      newRight: LogicalPlan): CascadesOrderedJoin =
    copy(left = newLeft, right = newRight)
}
