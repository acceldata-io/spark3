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

import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer._
import org.apache.spark.sql.catalyst.optimizer.cascades._
import org.apache.spark.sql.catalyst.planning.{ExtractEquiJoinKeys, PhysicalAggregation}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.aggregate.{AggUtils, SortAggregateExec}
import org.apache.spark.sql.execution.joins.{
  BroadcastHashJoinExec,
  ShuffledHashJoinExec,
  SortMergeJoinExec
}
import org.apache.spark.sql.internal.SQLConf

// ============================================================================
// Cascades Physical Planner Operators (sql/core)
// ============================================================================

private[cascades] case class ExecLogicalLeaf(
    logicalPlan: LogicalPlan,
    sparkPlan: SparkPlan,
    leafId: Int) extends CascadesOperator {
  override def isLogical: Boolean = true
  override def operatorKey: Any = ("ExecLogicalLeaf", leafId)
}

private[cascades] case class ExecPhysicalLeaf(
    logicalPlan: LogicalPlan,
    sparkPlan: SparkPlan,
    leafId: Int) extends CascadesOperator {
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("ExecPhysicalLeaf", leafId)
}

private[cascades] case class ExecLogicalEquiJoin(
    join: Join,
    joinType: JoinType,
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    nonEquiCond: Option[Expression],
    isCommuted: Boolean = false) extends CascadesOperator {
  private val keySig = (
    joinType,
    leftKeys.map(_.canonicalized),
    rightKeys.map(_.canonicalized),
    nonEquiCond.map(_.canonicalized),
    isCommuted)
  override def isLogical: Boolean = true
  override def operatorKey: Any = ("ExecLogicalEquiJoin", keySig)
}

private[cascades] case class ExecPhysicalBHJ(
    join: Join,
    joinType: JoinType,
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    nonEquiCond: Option[Expression],
    buildSide: BuildSide) extends CascadesOperator {
  private val keySig = (
    joinType,
    buildSide,
    leftKeys.map(_.canonicalized),
    rightKeys.map(_.canonicalized),
    nonEquiCond.map(_.canonicalized))
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("ExecPhysicalBHJ", keySig)
}

private[cascades] case class ExecPhysicalSHJ(
    join: Join,
    joinType: JoinType,
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    nonEquiCond: Option[Expression],
    buildSide: BuildSide) extends CascadesOperator {
  private val keySig = (
    joinType,
    buildSide,
    leftKeys.map(_.canonicalized),
    rightKeys.map(_.canonicalized),
    nonEquiCond.map(_.canonicalized))
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("ExecPhysicalSHJ", keySig)
}

private[cascades] case class ExecPhysicalSMJ(
    join: Join,
    joinType: JoinType,
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    nonEquiCond: Option[Expression]) extends CascadesOperator {
  private val keySig = (
    joinType,
    leftKeys.map(_.canonicalized),
    rightKeys.map(_.canonicalized),
    nonEquiCond.map(_.canonicalized))
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("ExecPhysicalSMJ", keySig)
}

private[cascades] case class ExecLogicalAggregate(
    agg: Aggregate,
    groupingExpressions: Seq[NamedExpression],
    aggregateExpressions: Seq[AggregateExpression],
    resultExpressions: Seq[NamedExpression]) extends CascadesOperator {
  override def isLogical: Boolean = true
  override def operatorKey: Any = ("ExecLogicalAggregate", agg.canonicalized)
}

private[cascades] case class ExecPhysicalHashAgg(
    agg: Aggregate,
    groupingExpressions: Seq[NamedExpression],
    aggregateExpressions: Seq[AggregateExpression],
    resultExpressions: Seq[NamedExpression]) extends CascadesOperator {
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("ExecPhysicalHashAgg", agg.canonicalized)
}

private[cascades] case class ExecPhysicalSortAgg(
    agg: Aggregate,
    groupingExpressions: Seq[NamedExpression],
    aggregateExpressions: Seq[AggregateExpression],
    resultExpressions: Seq[NamedExpression]) extends CascadesOperator {
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("ExecPhysicalSortAgg", agg.canonicalized)
}

private[cascades] case class ExecLogicalProject(
    project: Project,
    projectList: Seq[NamedExpression]) extends CascadesOperator {
  override def isLogical: Boolean = true
  override def operatorKey: Any = ("ExecLogicalProject", project.canonicalized)
}

private[cascades] case class ExecPhysicalProject(
    project: Project,
    projectList: Seq[NamedExpression]) extends CascadesOperator {
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("ExecPhysicalProject", project.canonicalized)
}

private[cascades] case class ExecLogicalFilter(
    filter: Filter,
    condition: Expression) extends CascadesOperator {
  override def isLogical: Boolean = true
  override def operatorKey: Any = ("ExecLogicalFilter", filter.canonicalized)
}

private[cascades] case class ExecPhysicalFilter(
    filter: Filter,
    condition: Expression) extends CascadesOperator {
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("ExecPhysicalFilter", filter.canonicalized)
}

private[cascades] case class ExecLogicalSort(
    sort: Sort,
    order: Seq[SortOrder],
    global: Boolean) extends CascadesOperator {
  override def isLogical: Boolean = true
  override def operatorKey: Any = ("ExecLogicalSort", sort.canonicalized)
}

private[cascades] case class ExecPhysicalSort(
    sort: Sort,
    order: Seq[SortOrder],
    global: Boolean) extends CascadesOperator {
  override def isLogical: Boolean = false
  override def operatorKey: Any = ("ExecPhysicalSort", sort.canonicalized)
}

/**
 * Cascades-Based Physical Planner for Apache Spark (`sql/core`), inspired by Apache Doris Nereids
 * and StarRocks' Cascades CBO.
 *
 * Replaces Spark's single-plan heuristic `SparkPlanner.plan().next()` when
 * `spark.sql.cbo.cascades.enabled = true` for batch relational queries containing joins or
 * aggregates.
 *
 * Key advantages over Spark's legacy `JoinSelection` + `EnsureRequirements`:
 * 1. **Joint Cost-Based Join Strategy Selection**: Evaluates `BroadcastHashJoinExec` (BuildLeft /
 *    BuildRight), `ShuffledHashJoinExec` (BuildLeft / BuildRight), and `SortMergeJoinExec`
 *    simultaneously in a Cascades Memo using a multi-dimensional (CPU, memory, network, I/O)
 *    cost model instead of rigid threshold cutoffs.
 * 2. **Physical Property Propagation & Enforcer Costing**: Reads actual `outputPartitioning` and
 *    `outputOrdering` from underlying Spark scans (including bucketed & V2 `KeyGroupedPartitioning`
 *    tables!), pushes parent distribution/ordering requirements top-down, and includes exact
 *    `ShuffleExchange`, `BroadcastExchange`, and `Sort` enforcer costs in every plan's score.
 * 3. **StarRocks-Style Hash Key-Order Alignment**: Automatically aligns multi-column join keys
 *    `(k1, k2)` to match a parent's or child's `(k2, k1)` hash distribution, eliminating
 *    redundant shuffles in `EnsureRequirements`!
 * 4. **Downstream Operator Awareness**: Recognizes when a `SortMergeJoinExec` or
 *    `ShuffledHashJoinExec` satisfies a downstream `Aggregate`'s distribution (and ordering for
 *    `SortAggregateExec`), avoiding a shuffle on the join output!
 * 5. **Physical Join Commutativity**: Explores flipping inner join sides inside the physical Memo
 *    to optimize build/probe roles and preserve downstream distribution.
 * 6. **Seamless Compatibility**: Respects all explicit user `JoinHint`s, falls back cleanly to
 *    standard `SparkPlanner` for unsupported operators (commands, streaming, Python UDFs, etc.),
 *    and outputs standard `SparkPlan` trees fully compatible with `EnsureRequirements`, AQE,
 *    WholeStageCodegen, Dynamic Partition Pruning, and Columnar/Gluten extensions.
 */
object CascadesPhysicalPlanner extends JoinSelectionHelper with Logging {

  /**
   * Plans `logicalPlan` using the Cascades Physical Planner when beneficial, falling back safely
   * to `planner.plan(ReturnAnswer(logicalPlan)).next()` on commands, streaming plans, trivial
   * plans without joins/aggregates, or any unexpected timeout/error.
   */
  def plan(planner: SparkPlanner, logicalPlan: LogicalPlan): SparkPlan = {
    if (!shouldUseCascades(logicalPlan)) {
      return planner.plan(ReturnAnswer(logicalPlan)).next()
    }

    try {
      // Preserve SpecialLimits handling at root (e.g. CollectLimitExec, TakeOrderedAndProjectExec)
      logicalPlan match {
        case _: GlobalLimit | _: LocalLimit | _: Offset | _: Tail =>
          val rootShell = planner.SpecialLimits(ReturnAnswer(logicalPlan)).headOption
          rootShell match {
            case Some(shell) =>
              val result = shell.transformUp {
                case PlanLater(childLogical) =>
                  optimizeSubtree(planner, childLogical)
                    .getOrElse(planner.plan(childLogical).next())
              }
              result.setLogicalLink(logicalPlan)
              result
            case None =>
              optimizeSubtree(planner, logicalPlan)
                .getOrElse(planner.plan(ReturnAnswer(logicalPlan)).next())
          }
        case _ =>
          optimizeSubtree(planner, logicalPlan)
            .getOrElse(planner.plan(ReturnAnswer(logicalPlan)).next())
      }
    } catch {
      case NonFatal(e) =>
        logWarning(
          s"CascadesPhysicalPlanner fell back to standard SparkPlanner due to: ${e.getMessage}",
          e)
        planner.plan(ReturnAnswer(logicalPlan)).next()
    }
  }

  private def shouldUseCascades(plan: LogicalPlan): Boolean = {
    if (plan.isStreaming || plan.isInstanceOf[Command]) {
      return false
    }
    // Only engage Cascades physical Memo when there is at least one equi-join without hints
    // or a standard batch aggregate (so simple scans/DDL incur zero overhead).
    plan.exists {
      case ExtractEquiJoinKeys(_, _, _, _, _, _, _, JoinHint.NONE) => true
      case _: Aggregate => true
      case _ => false
    }
  }

  private def optimizeSubtree(
      planner: SparkPlanner,
      logicalPlan: LogicalPlan): Option[SparkPlan] = {
    val conf = planner.conf
    val memo = new Memo(conf.cascadesMaxGroups)
    var nextLeafId = 0

    def toMemoTree(plan: LogicalPlan): CascadesPlanTree = {
      val lProps = LogicalProperties(plan.output, plan.outputSet, plan.stats)
      plan match {
        case j @ ExtractEquiJoinKeys(jt, leftKeys, rightKeys, nonEquiCond, _, left, right,
              JoinHint.NONE)
            if !j.isStreaming && hashJoinSupported(leftKeys, rightKeys) =>
          CascadesPlanTree(
            ExecLogicalEquiJoin(j, jt, leftKeys, rightKeys, nonEquiCond),
            Seq(toMemoTree(left), toMemoTree(right)),
            Some(lProps))

        case a @ (_: Aggregate) =>
          a match {
            case PhysicalAggregation(groupingExprs, aggExprs, resultExprs, child)
                if !a.isStreaming &&
                   !aggExprs.exists(_.isDistinct) &&
                   !aggExprs.exists(_.aggregateFunction.isInstanceOf[PythonUDAF]) &&
                   !groupingExprs.exists(_.metadata.contains(SessionWindow.marker)) =>
              CascadesPlanTree(
                ExecLogicalAggregate(a, groupingExprs, aggExprs, resultExprs),
                Seq(toMemoTree(child)),
                Some(lProps))
            case _ =>
              val leafId = nextLeafId
              nextLeafId += 1
              val planned = planner.plan(a).next()
              CascadesPlanTree(ExecLogicalLeaf(a, planned, leafId), Nil, Some(lProps))
          }

        case p @ Project(projectList, child)
            if !p.isStreaming &&
               !projectList.exists(_.exists(_.isInstanceOf[PythonUDF])) &&
               !projectList.exists(_.exists(_.isInstanceOf[SubqueryExpression])) &&
               hasCascadesTarget(child) =>
          CascadesPlanTree(
            ExecLogicalProject(p, projectList),
            Seq(toMemoTree(child)),
            Some(lProps))

        case f @ Filter(cond, child)
            if !f.isStreaming &&
               !cond.exists(_.isInstanceOf[PythonUDF]) &&
               !cond.exists(_.isInstanceOf[SubqueryExpression]) &&
               hasCascadesTarget(child) =>
          CascadesPlanTree(
            ExecLogicalFilter(f, cond),
            Seq(toMemoTree(child)),
            Some(lProps))

        case s @ Sort(order, global, child, _)
            if !s.isStreaming && hasCascadesTarget(child) =>
          CascadesPlanTree(
            ExecLogicalSort(s, order, global),
            Seq(toMemoTree(child)),
            Some(lProps))

        case other =>
          val leafId = nextLeafId
          nextLeafId += 1
          val planned = planner.plan(other).next()
          CascadesPlanTree(ExecLogicalLeaf(other, planned, leafId), Nil, Some(lProps))
      }
    }

    val rootTree = toMemoTree(logicalPlan)
    val rootGroup = memo.init(rootTree)

    val transformationRules: Seq[CascadesRule] = Seq(
      ExecJoinCommutativityRule
    )
    val implementationRules: Seq[CascadesRule] = Seq(
      ExecLeafImplementationRule,
      ExecJoinImplementationRule,
      ExecAggregateImplementationRule,
      ExecProjectImplementationRule,
      ExecFilterImplementationRule,
      ExecSortImplementationRule
    )

    val ctx = new CascadesContext(
      conf = conf,
      memo = memo,
      transformationRules = transformationRules,
      implementationRules = implementationRules,
      propertyHandler = SparkPhysicalPropertyHandler)

    val scheduler = new CascadesTaskScheduler()
    scheduler.run(OptimizeGroupTask(rootGroup, TaskContext(PhysicalPropertySet.Any)), ctx)

    memo.extractBestPlan(rootGroup, PhysicalPropertySet.Any).map { extracted =>
      val materialized = materialize(extracted, conf)
      // Guarantee exact root output schema order (in case physical join commutativity flipped
      // a join at the top of the query).
      val expectedOutput = logicalPlan.output
      val sameOrder = materialized.output.length == expectedOutput.length &&
        materialized.output.zip(expectedOutput).forall { case (a, b) => a.semanticEquals(b) }
      if (sameOrder) {
        materialized
      } else {
        val proj = ProjectExec(expectedOutput, materialized)
        proj.setLogicalLink(logicalPlan)
        proj
      }
    }
  }

  private def hasCascadesTarget(plan: LogicalPlan): Boolean = {
    plan.exists {
      case ExtractEquiJoinKeys(_, _, _, _, _, _, _, JoinHint.NONE) => true
      case _: Aggregate => true
      case _ => false
    }
  }

  // ============================================================================
  // Transformation & Implementation Rules
  // ============================================================================

  /**
   * Physical Join Commutativity for Inner/Cross joins (`A JOIN B -> B JOIN A`), enabling Cascades
   * to pick the best probe/build orientation and match parent distribution requirements.
   */
  private object ExecJoinCommutativityRule extends CascadesRule {
    override val id: Int = 100
    override val name: String = "ExecJoinCommutativity"
    override val ruleType: CascadesRuleType = TransformationRuleType

    override def matches(expr: GroupExpression): Boolean = expr.operator match {
      case j: ExecLogicalEquiJoin => j.joinType.isInstanceOf[InnerLike] && !j.isCommuted
      case _ => false
    }

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val op = expr.operator.asInstanceOf[ExecLogicalEquiJoin]
      val lG = expr.children(0).canonicalGroup
      val rG = expr.children(1).canonicalGroup
      val lRef = CascadesPlanTree(GroupRefOperator(lG.id), Nil, existingGroup = Some(lG))
      val rRef = CascadesPlanTree(GroupRefOperator(rG.id), Nil, existingGroup = Some(rG))
      Seq(CascadesPlanTree(
        ExecLogicalEquiJoin(
          op.join, op.joinType, op.rightKeys, op.leftKeys, op.nonEquiCond, isCommuted = true),
        Seq(rRef, lRef),
        Some(expr.group.canonicalGroup.logicalProperties)))
    }
  }

  private object ExecLeafImplementationRule extends CascadesRule {
    override val id: Int = 101
    override val name: String = "ExecLeafImplementation"
    override val ruleType: CascadesRuleType = ImplementationRuleType

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[ExecLogicalLeaf]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val leaf = expr.operator.asInstanceOf[ExecLogicalLeaf]
      Seq(CascadesPlanTree(
        ExecPhysicalLeaf(leaf.logicalPlan, leaf.sparkPlan, leaf.leafId),
        Nil,
        Some(expr.group.canonicalGroup.logicalProperties)))
    }
  }

  /**
   * Expands a logical equi-join into all legal physical Spark join operators:
   * - BroadcastHashJoinExec (BuildRight / BuildLeft)
   * - ShuffledHashJoinExec (BuildRight / BuildLeft)
   * - SortMergeJoinExec
   *
   * Also emits StarRocks-style key-reordered variants when `leftKeys.size > 1` so multi-column
   * hash distributions can align with parent or child partitioning!
   */
  private object ExecJoinImplementationRule extends CascadesRule {
    override val id: Int = 102
    override val name: String = "ExecJoinImplementation"
    override val ruleType: CascadesRuleType = ImplementationRuleType

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[ExecLogicalEquiJoin]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val op = expr.operator.asInstanceOf[ExecLogicalEquiJoin]
      val lG = expr.children(0).canonicalGroup
      val rG = expr.children(1).canonicalGroup
      val lRef = CascadesPlanTree(GroupRefOperator(lG.id), Nil, existingGroup = Some(lG))
      val rRef = CascadesPlanTree(GroupRefOperator(rG.id), Nil, existingGroup = Some(rG))
      val props = Some(expr.group.canonicalGroup.logicalProperties)
      val results = ArrayBuffer.empty[CascadesPlanTree]

      // Build candidate key orderings: default order + any child-aligned permutation for
      // multi-column joins (StarRocks hash column alignment!).
      // Emit SMJ and SHJ first, then BHJ last so on the LIFO task stack BHJ is evaluated first
      // and tightens branch-and-bound upperBound immediately when broadcast is optimal.
      val keyOrderings = collectAlignedKeyOrderings(op.leftKeys, op.rightKeys, lG, rG)

      keyOrderings.foreach { case (lKeys, rKeys) =>
        // 1. SortMergeJoin candidate
        val canMerge = op.joinType != LeftSingle && RowOrdering.isOrderable(lKeys)
        if (canMerge) {
          results += CascadesPlanTree(
            ExecPhysicalSMJ(op.join, op.joinType, lKeys, rKeys, op.nonEquiCond),
            Seq(lRef, rRef),
            props)
        }

        // 2. ShuffledHashJoin candidates
        if (canBuildShuffledHashJoinRight(op.joinType)) {
          results += CascadesPlanTree(
            ExecPhysicalSHJ(op.join, op.joinType, lKeys, rKeys, op.nonEquiCond, BuildRight),
            Seq(lRef, rRef),
            props)
        }
        if (canBuildShuffledHashJoinLeft(op.joinType)) {
          results += CascadesPlanTree(
            ExecPhysicalSHJ(op.join, op.joinType, lKeys, rKeys, op.nonEquiCond, BuildLeft),
            Seq(lRef, rRef),
            props)
        }
      }

      // 3. BroadcastHashJoin candidates (pushed last -> popped first on LIFO stack)
      if (canBuildBroadcastRight(op.joinType)) {
        results += CascadesPlanTree(
          ExecPhysicalBHJ(
            op.join, op.joinType, op.leftKeys, op.rightKeys, op.nonEquiCond, BuildRight),
          Seq(lRef, rRef),
          props)
      }
      if (canBuildBroadcastLeft(op.joinType)) {
        results += CascadesPlanTree(
          ExecPhysicalBHJ(
            op.join, op.joinType, op.leftKeys, op.rightKeys, op.nonEquiCond, BuildLeft),
          Seq(lRef, rRef),
          props)
      }

      results.toSeq
    }

    /**
     * StarRocks-style multi-column hash key alignment: if either child is already hash-partitioned
     * on a permutation of `(leftKeys)` or `(rightKeys)` (e.g., child is `Hash(b, a)` while join
     * predicate was written `a = x AND b = y`), include the aligned key ordering `(b, a) = (y, x)`
     * so `EnsureRequirements` can reuse the child's partitioning with ZERO shuffle!
     */
    private def collectAlignedKeyOrderings(
        leftKeys: Seq[Expression],
        rightKeys: Seq[Expression],
        leftGroup: Group,
        rightGroup: Group): Seq[(Seq[Expression], Seq[Expression])] = {
      val defaultPair = (leftKeys, rightKeys)
      if (leftKeys.size <= 1) return Seq(defaultPair)

      val results = ArrayBuffer[(Seq[Expression], Seq[Expression])](defaultPair)
      val seen = scala.collection.mutable.HashSet[Seq[Expression]](leftKeys.map(_.canonicalized))

      def tryAlignToChildDist(
          childGroup: Group,
          sideKeys: Seq[Expression],
          isLeftSide: Boolean): Unit = {
        val childHashKeys = extractKnownHashKeys(childGroup)
        childHashKeys.foreach { existingKeys =>
          if (existingKeys.size == sideKeys.size) {
            val sideCanonToIdx = sideKeys.map(_.canonicalized).zipWithIndex.toMap
            val perm = existingKeys.flatMap(k => sideCanonToIdx.get(k.canonicalized))
            if (perm.size == sideKeys.size && perm.distinct.size == sideKeys.size) {
              val alignedL = perm.map(leftKeys)
              val alignedR = perm.map(rightKeys)
              val sig = alignedL.map(_.canonicalized)
              if (seen.add(sig)) {
                results += ((alignedL, alignedR))
              }
            }
          }
        }
      }

      tryAlignToChildDist(leftGroup, leftKeys, isLeftSide = true)
      tryAlignToChildDist(rightGroup, rightKeys, isLeftSide = false)
      results.toSeq
    }

    private def extractKnownHashKeys(group: Group): Seq[Seq[Expression]] = {
      val found = ArrayBuffer.empty[Seq[Expression]]
      group.logicalExpressions.foreach { expr =>
        expr.operator match {
          case ExecLogicalLeaf(_, sparkPlan, _) =>
            sparkPlan.outputPartitioning match {
              case HashPartitioning(exprs, _) if exprs.nonEmpty => found += exprs
              case _ =>
            }
          case ExecLogicalEquiJoin(_, _, lKeys, _, _, _) if lKeys.size > 1 =>
            found += lKeys
          case _ =>
        }
      }
      found.toSeq
    }
  }

  private object ExecAggregateImplementationRule extends CascadesRule {
    override val id: Int = 103
    override val name: String = "ExecAggregateImplementation"
    override val ruleType: CascadesRuleType = ImplementationRuleType

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[ExecLogicalAggregate]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val op = expr.operator.asInstanceOf[ExecLogicalAggregate]
      val childG = expr.children(0).canonicalGroup
      val childRef =
        CascadesPlanTree(GroupRefOperator(childG.id), Nil, existingGroup = Some(childG))
      val props = Some(expr.group.canonicalGroup.logicalProperties)
      val results = ArrayBuffer.empty[CascadesPlanTree]

      val supportsHash = Aggregate.supportsHashAggregate(
        op.aggregateExpressions.flatMap(_.aggregateFunction.aggBufferAttributes),
        op.groupingExpressions)

      if (supportsHash) {
        results += CascadesPlanTree(
          ExecPhysicalHashAgg(
            op.agg, op.groupingExpressions, op.aggregateExpressions, op.resultExpressions),
          Seq(childRef),
          props)
      }

      val canSort = op.groupingExpressions.isEmpty ||
        RowOrdering.isOrderable(op.groupingExpressions)
      if (canSort) {
        results += CascadesPlanTree(
          ExecPhysicalSortAgg(
            op.agg, op.groupingExpressions, op.aggregateExpressions, op.resultExpressions),
          Seq(childRef),
          props)
      }

      results.toSeq
    }
  }

  private object ExecProjectImplementationRule extends CascadesRule {
    override val id: Int = 104
    override val name: String = "ExecProjectImplementation"
    override val ruleType: CascadesRuleType = ImplementationRuleType

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[ExecLogicalProject]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val op = expr.operator.asInstanceOf[ExecLogicalProject]
      val childG = expr.children(0).canonicalGroup
      val childRef =
        CascadesPlanTree(GroupRefOperator(childG.id), Nil, existingGroup = Some(childG))
      Seq(CascadesPlanTree(
        ExecPhysicalProject(op.project, op.projectList),
        Seq(childRef),
        Some(expr.group.canonicalGroup.logicalProperties)))
    }
  }

  private object ExecFilterImplementationRule extends CascadesRule {
    override val id: Int = 105
    override val name: String = "ExecFilterImplementation"
    override val ruleType: CascadesRuleType = ImplementationRuleType

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[ExecLogicalFilter]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val op = expr.operator.asInstanceOf[ExecLogicalFilter]
      val childG = expr.children(0).canonicalGroup
      val childRef =
        CascadesPlanTree(GroupRefOperator(childG.id), Nil, existingGroup = Some(childG))
      Seq(CascadesPlanTree(
        ExecPhysicalFilter(op.filter, op.condition),
        Seq(childRef),
        Some(expr.group.canonicalGroup.logicalProperties)))
    }
  }

  private object ExecSortImplementationRule extends CascadesRule {
    override val id: Int = 106
    override val name: String = "ExecSortImplementation"
    override val ruleType: CascadesRuleType = ImplementationRuleType

    override def matches(expr: GroupExpression): Boolean =
      expr.operator.isInstanceOf[ExecLogicalSort]

    override def transform(
        expr: GroupExpression,
        memo: Memo,
        ctx: CascadesContext): Seq[CascadesPlanTree] = {
      val op = expr.operator.asInstanceOf[ExecLogicalSort]
      val childG = expr.children(0).canonicalGroup
      val childRef =
        CascadesPlanTree(GroupRefOperator(childG.id), Nil, existingGroup = Some(childG))
      Seq(CascadesPlanTree(
        ExecPhysicalSort(op.sort, op.order, op.global),
        Seq(childRef),
        Some(expr.group.canonicalGroup.logicalProperties)))
    }
  }

  // ============================================================================
  // Physical Property Derivation & Multi-Dimensional Cost Handler
  // ============================================================================

  private object SparkPhysicalPropertyHandler extends PhysicalPropertyAndCostHandler {

    override def deriveRequiredChildProperties(
        expr: GroupExpression,
        parentRequiredProp: PhysicalPropertySet): Seq[Seq[PhysicalPropertySet]] = {
      expr.operator match {
        case _: ExecPhysicalLeaf => Seq(Nil)

        case ExecPhysicalBHJ(_, _, _, _, _, BuildRight) =>
          // Pass parent distribution & ordering down to probe side (left)!
          Seq(Seq(parentRequiredProp, PhysicalPropertySet.Broadcast))

        case ExecPhysicalBHJ(_, _, _, _, _, BuildLeft) =>
          // Pass parent distribution & ordering down to probe side (right)!
          Seq(Seq(PhysicalPropertySet.Broadcast, parentRequiredProp))

        case ExecPhysicalSHJ(_, _, leftKeys, rightKeys, _, _) =>
          Seq(Seq(
            PhysicalPropertySet.hash(leftKeys, exactOrder = true),
            PhysicalPropertySet.hash(rightKeys, exactOrder = true)))

        case ExecPhysicalSMJ(_, _, leftKeys, rightKeys, _) =>
          val lOrd = leftKeys.map(k => SortOrder(k, Ascending))
          val rOrd = rightKeys.map(k => SortOrder(k, Ascending))
          Seq(Seq(
            PhysicalPropertySet.hashAndOrder(leftKeys, lOrd, exactOrder = true),
            PhysicalPropertySet.hashAndOrder(rightKeys, rOrd, exactOrder = true)))

        case ExecPhysicalHashAgg(_, groupingExprs, _, _) =>
          if (groupingExprs.isEmpty) {
            Seq(Seq(PhysicalPropertySet.Single))
          } else {
            val rawKeys = groupingExprs.map {
              case Alias(child, _) => child
              case other => other
            }
            // Request HashDistribution(exactOrder = false) so ANY child already hash-partitioned
            // on groupingExprs (or a subset thereof, e.g. from upstream SHJ/SMJ/bucketed scan)
            // satisfies the final aggregate with ZERO shuffle!
            Seq(Seq(PhysicalPropertySet.hash(rawKeys, exactOrder = false)))
          }

        case ExecPhysicalSortAgg(_, groupingExprs, _, _) =>
          if (groupingExprs.isEmpty) {
            Seq(Seq(PhysicalPropertySet.Single))
          } else {
            val rawKeys = groupingExprs.map {
              case Alias(child, _) => child
              case other => other
            }
            val ord = rawKeys.map(k => SortOrder(k, Ascending))
            Seq(Seq(PhysicalPropertySet.hashAndOrder(rawKeys, ord, exactOrder = false)))
          }

        case ExecPhysicalProject(_, projectList) =>
          // Propagate parent requirement down if project references map cleanly
          if (canPushPropertyThroughProject(parentRequiredProp, projectList)) {
            Seq(Seq(parentRequiredProp))
          } else {
            Seq(Seq(PhysicalPropertySet.Any))
          }

        case _: ExecPhysicalFilter =>
          Seq(Seq(parentRequiredProp))

        case ExecPhysicalSort(_, order, global) =>
          if (global) {
            Seq(Seq(PhysicalPropertySet.Any))
          } else {
            Seq(Seq(PhysicalPropertySet(
              parentRequiredProp.distribution,
              RequiredOrderingSpec(order))))
          }

        case _ => Nil
      }
    }

    override def deriveOutputProperty(
        expr: GroupExpression,
        childOutputProps: Seq[PhysicalPropertySet]): PhysicalPropertySet = {
      expr.operator match {
        case ExecPhysicalLeaf(_, sparkPlan, _) =>
          sparkPlanToPropertySet(sparkPlan)

        case ExecPhysicalBHJ(_, _, _, _, _, BuildRight) =>
          childOutputProps(0)

        case ExecPhysicalBHJ(_, _, _, _, _, BuildLeft) =>
          childOutputProps(1)

        case ExecPhysicalSHJ(_, jt, leftKeys, rightKeys, _, _) =>
          val distKeys = jt match {
            case RightOuter => rightKeys
            case _ => leftKeys
          }
          PhysicalPropertySet.hash(distKeys, exactOrder = true)

        case ExecPhysicalSMJ(_, jt, leftKeys, rightKeys, _) =>
          jt match {
            case RightOuter =>
              PhysicalPropertySet.hashAndOrder(
                rightKeys, rightKeys.map(SortOrder(_, Ascending)), exactOrder = true)
            case FullOuter =>
              PhysicalPropertySet.hash(leftKeys, exactOrder = true)
            case _ =>
              PhysicalPropertySet.hashAndOrder(
                leftKeys, leftKeys.map(SortOrder(_, Ascending)), exactOrder = true)
          }

        case ExecPhysicalHashAgg(_, groupingExprs, _, _) =>
          if (groupingExprs.isEmpty) {
            PhysicalPropertySet.Single
          } else {
            PhysicalPropertySet.hash(groupingExprs.map(_.toAttribute), exactOrder = false)
          }

        case ExecPhysicalSortAgg(_, groupingExprs, _, _) =>
          if (groupingExprs.isEmpty) {
            PhysicalPropertySet.Single
          } else {
            val attrs = groupingExprs.map(_.toAttribute)
            PhysicalPropertySet.hashAndOrder(
              attrs, attrs.map(SortOrder(_, Ascending)), exactOrder = false)
          }

        case ExecPhysicalProject(_, projectList) =>
          val outSet = AttributeSet(projectList.map(_.toAttribute))
          val childProp = childOutputProps(0)
          val dist = childProp.distribution match {
            case h @ HashDistribution(keys, _) if keys.forall(_.references.subsetOf(outSet)) => h
            case SingleDistribution => SingleDistribution
            case _ => AnyDistribution
          }
          val ord = childProp.ordering match {
            case r @ RequiredOrderingSpec(o) if o.forall(_.references.subsetOf(outSet)) => r
            case _ => AnyOrdering
          }
          PhysicalPropertySet(dist, ord)

        case _: ExecPhysicalFilter =>
          childOutputProps(0)

        case ExecPhysicalSort(_, order, _) =>
          PhysicalPropertySet(AnyDistribution, RequiredOrderingSpec(order))

        case _ =>
          PhysicalPropertySet.Any
      }
    }

    override def computeLocalCost(expr: GroupExpression, conf: SQLConf): CascadesCost = {
      val outStats = expr.group.canonicalGroup.logicalProperties.stats
      expr.operator match {
        case _: ExecPhysicalLeaf =>
          CascadesCostModel.scanCost(outStats)

        case ExecPhysicalBHJ(_, _, _, _, _, BuildRight) =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.broadcastHashJoinLocalCost(rStats, lStats, outStats, conf)

        case ExecPhysicalBHJ(_, _, _, _, _, BuildLeft) =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.broadcastHashJoinLocalCost(lStats, rStats, outStats, conf)

        case ExecPhysicalSHJ(_, _, _, _, _, BuildRight) =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.shuffledHashJoinLocalCost(rStats, lStats, outStats, conf)

        case ExecPhysicalSHJ(_, _, _, _, _, BuildLeft) =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.shuffledHashJoinLocalCost(lStats, rStats, outStats, conf)

        case _: ExecPhysicalSMJ =>
          val lStats = expr.children(0).canonicalGroup.logicalProperties.stats
          val rStats = expr.children(1).canonicalGroup.logicalProperties.stats
          CascadesCostModel.sortMergeJoinLocalCost(lStats, rStats, outStats)

        case _: ExecPhysicalHashAgg =>
          val childStats = expr.children(0).canonicalGroup.logicalProperties.stats
          CascadesCostModel.hashAggregateLocalCost(childStats, outStats, conf)

        case _: ExecPhysicalSortAgg =>
          val childStats = expr.children(0).canonicalGroup.logicalProperties.stats
          CascadesCostModel.sortAggregateLocalCost(childStats, outStats)

        case _: ExecPhysicalProject =>
          val childStats = expr.children(0).canonicalGroup.logicalProperties.stats
          CascadesCostModel.projectCost(childStats)

        case _: ExecPhysicalFilter =>
          val childStats = expr.children(0).canonicalGroup.logicalProperties.stats
          CascadesCostModel.filterCost(childStats)

        case _: ExecPhysicalSort =>
          val childStats = expr.children(0).canonicalGroup.logicalProperties.stats
          CascadesCostModel.sortCost(childStats, conf)

        case _ =>
          CascadesCost.Infinite
      }
    }

    /**
     * Converts a Spark `SparkPlan`'s actual `outputPartitioning` and `outputOrdering` (e.g.,
     * from a Bucketed Parquet/ORC scan or V2 KeyGroupedPartitioning) into a Cascades
     * [[PhysicalPropertySet]] so Cascades can reuse existing partitioning & ordering!
     */
    private def sparkPlanToPropertySet(plan: SparkPlan): PhysicalPropertySet = {
      val dist: DistributionSpec = plan.outputPartitioning match {
        case SinglePartition => SingleDistribution
        case HashPartitioning(exprs, _) if exprs.nonEmpty =>
          HashDistribution(exprs, exactOrder = true)
        case PartitioningCollection(parts) =>
          parts.collectFirst {
            case HashPartitioning(exprs, _) if exprs.nonEmpty =>
              HashDistribution(exprs, exactOrder = true)
          }.getOrElse(AnyDistribution)
        case kp: KeyGroupedPartitioning
            if kp.expressions.nonEmpty && !kp.isPartiallyClustered =>
          HashDistribution(kp.expressions, exactOrder = true)
        case _ => AnyDistribution
      }

      val ord: OrderingSpec = if (plan.outputOrdering.nonEmpty) {
        RequiredOrderingSpec(plan.outputOrdering)
      } else {
        AnyOrdering
      }

      PhysicalPropertySet(dist, ord)
    }

    private def canPushPropertyThroughProject(
        prop: PhysicalPropertySet,
        projectList: Seq[NamedExpression]): Boolean = {
      val passThroughAttrs = AttributeSet(projectList.collect { case a: Attribute => a })
      val distOk = prop.distribution match {
        case AnyDistribution | SingleDistribution => true
        case HashDistribution(keys, _) => keys.forall(_.references.subsetOf(passThroughAttrs))
        case BroadcastDistributionSpec => false
      }
      val ordOk = prop.ordering match {
        case AnyOrdering => true
        case RequiredOrderingSpec(order) => order.forall(_.references.subsetOf(passThroughAttrs))
      }
      distOk && ordOk
    }
  }

  // ============================================================================
  // Materialization: ExtractedPhysicalPlan -> SparkPlan
  // ============================================================================

  private def materialize(node: ExtractedPhysicalPlan, conf: SQLConf): SparkPlan = {
    node.operator match {
      case ExecPhysicalLeaf(_, sparkPlan, _) =>
        sparkPlan

      case ExecPhysicalBHJ(join, jt, lKeys, rKeys, nonEquiCond, buildSide) =>
        val leftExec = materialize(node.children(0), conf)
        val rightExec = materialize(node.children(1), conf)
        val exec = BroadcastHashJoinExec(
          lKeys, rKeys, jt, buildSide, nonEquiCond, leftExec, rightExec)
        exec.setLogicalLink(join)
        exec

      case ExecPhysicalSHJ(join, jt, lKeys, rKeys, nonEquiCond, buildSide) =>
        val leftExec = materialize(node.children(0), conf)
        val rightExec = materialize(node.children(1), conf)
        val exec = ShuffledHashJoinExec(
          lKeys, rKeys, jt, buildSide, nonEquiCond, leftExec, rightExec)
        exec.setLogicalLink(join)
        exec

      case ExecPhysicalSMJ(join, jt, lKeys, rKeys, nonEquiCond) =>
        val leftExec = materialize(node.children(0), conf)
        val rightExec = materialize(node.children(1), conf)
        val exec = SortMergeJoinExec(lKeys, rKeys, jt, nonEquiCond, leftExec, rightExec)
        exec.setLogicalLink(join)
        exec

      case ExecPhysicalHashAgg(agg, groupingExprs, aggExprs, resultExprs) =>
        val childExec = materialize(node.children(0), conf)
        val exec = AggUtils.planAggregateWithoutDistinct(
          groupingExprs, aggExprs, resultExprs, childExec).head
        exec.setLogicalLink(agg)
        exec

      case ExecPhysicalSortAgg(agg, groupingExprs, aggExprs, resultExprs) =>
        val childExec = materialize(node.children(0), conf)
        val exec = buildSortAggregate(groupingExprs, aggExprs, resultExprs, childExec)
        exec.setLogicalLink(agg)
        exec

      case ExecPhysicalProject(project, projectList) =>
        val childExec = materialize(node.children(0), conf)
        val exec = ProjectExec(projectList, childExec)
        exec.setLogicalLink(project)
        exec

      case ExecPhysicalFilter(filter, condition) =>
        val childExec = materialize(node.children(0), conf)
        val exec = FilterExec(condition, childExec)
        exec.setLogicalLink(filter)
        exec

      case ExecPhysicalSort(sort, order, global) =>
        val childExec = materialize(node.children(0), conf)
        val exec = SortExec(order, global = global, child = childExec)
        exec.setLogicalLink(sort)
        exec

      case other =>
        throw new IllegalStateException(s"Unexpected Cascades physical operator: $other")
    }
  }

  /**
   * Builds a two-stage SortAggregateExec matching Spark's `AggUtils.planAggregateWithoutDistinct`
   * buffer layout, so when Cascades chooses SortAggregate (e.g., over an already-sorted
   * SortMergeJoinExec), `EnsureRequirements` sees the satisfied ordering and skips both Shuffle
   * and Sort!
   */
  private def buildSortAggregate(
      groupingExpressions: Seq[NamedExpression],
      aggregateExpressions: Seq[AggregateExpression],
      resultExpressions: Seq[NamedExpression],
      child: SparkPlan): SparkPlan = {
    import org.apache.spark.sql.catalyst.expressions.aggregate.{Final, Partial}

    val groupingAttributes = groupingExpressions.map(_.toAttribute)
    val partialAggExprs = aggregateExpressions.map(_.copy(mode = Partial))
    val partialAggAttrs = partialAggExprs.flatMap(_.aggregateFunction.aggBufferAttributes)
    val partialResultExprs = groupingAttributes ++
      partialAggExprs.flatMap(_.aggregateFunction.inputAggBufferAttributes)

    val partialAgg = SortAggregateExec(
      requiredChildDistributionExpressions = None,
      isStreaming = false,
      numShufflePartitions = None,
      groupingExpressions = groupingExpressions,
      aggregateExpressions = partialAggExprs,
      aggregateAttributes = partialAggAttrs,
      initialInputBufferOffset = 0,
      resultExpressions = partialResultExprs,
      child = child)

    val finalAggExprs = aggregateExpressions.map { ae =>
      val f = ae.copy(mode = Final)
      if (f.filter.isDefined) f.copy(filter = None) else f
    }
    val finalAggAttrs = finalAggExprs.map(_.resultAttribute)

    SortAggregateExec(
      requiredChildDistributionExpressions = Some(groupingAttributes),
      isStreaming = false,
      numShufflePartitions = None,
      groupingExpressions = groupingAttributes,
      aggregateExpressions = finalAggExprs,
      aggregateAttributes = finalAggAttrs,
      initialInputBufferOffset = groupingExpressions.length,
      resultExpressions = resultExpressions,
      child = partialAgg)
  }
}
