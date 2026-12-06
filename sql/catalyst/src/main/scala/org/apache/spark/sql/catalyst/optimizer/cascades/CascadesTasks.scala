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

import org.apache.spark.internal.Logging
import org.apache.spark.sql.internal.SQLConf

/**
 * Type of Cascades rule:
 * - TransformationRule: logical -> logical (e.g., join commutativity, associativity, eager agg)
 * - ImplementationRule: logical -> physical (e.g., logical join -> BHJ / SHJ / SMJ)
 */
sealed trait CascadesRuleType
case object TransformationRuleType extends CascadesRuleType
case object ImplementationRuleType extends CascadesRuleType

/**
 * A Cascades optimization rule matching a [[GroupExpression]] and producing zero or more
 * equivalent [[CascadesPlanTree]]s to be inserted into the Memo.
 */
trait CascadesRule {
  def id: Int
  def name: String
  def ruleType: CascadesRuleType

  /** Whether this rule inspects children's logical expressions (triggers ExploreGroupTask). */
  def needsChildExploration: Boolean = false

  def matches(expr: GroupExpression): Boolean

  def transform(
      expr: GroupExpression,
      memo: Memo,
      ctx: CascadesContext): Seq[CascadesPlanTree]
}

/**
 * Physical property derivation and local operator cost interface (modeled after StarRocks'
 * RequiredPropertyDeriver + OutputPropertyDeriver and Doris Nereids' RequestPropertyDeriver
 * + ChildOutputPropertyDeriver).
 */
trait PhysicalPropertyAndCostHandler {
  /**
   * Top-down: given a physical [[GroupExpression]] and the parent's `requiredProp`,
   * returns one or more candidate tuples of required child properties.
   *
   * Example: a PhysicalHashJoin may generate candidate child requirements:
   * - For BroadcastHashJoin(BuildRight): Seq(Any, Broadcast)
   * - For ShuffledHashJoin: Seq(Hash(leftKeys, exact=true), Hash(rightKeys, exact=true))
   *   plus key-aligned permutations when parent requires a specific hash key order!
   */
  def deriveRequiredChildProperties(
      expr: GroupExpression,
      parentRequiredProp: PhysicalPropertySet): Seq[Seq[PhysicalPropertySet]]

  /**
   * Bottom-up: given a physical [[GroupExpression]] and the actual properties delivered by
   * its children, derives the output [[PhysicalPropertySet]] produced by this operator.
   */
  def deriveOutputProperty(
      expr: GroupExpression,
      childOutputProps: Seq[PhysicalPropertySet]): PhysicalPropertySet

  /**
   * Computes the local execution cost of this physical operator (excluding child costs and
   * enforcer costs).
   */
  def computeLocalCost(
      expr: GroupExpression,
      conf: SQLConf): CascadesCost
}

/**
 * Shared context across a Cascades optimization invocation, tracking configuration,
 * rules, cost weights, timeout/group budgets, and diagnostic statistics.
 */
class CascadesContext(
    val conf: SQLConf,
    val memo: Memo,
    val transformationRules: Seq[CascadesRule],
    val implementationRules: Seq[CascadesRule],
    val propertyHandler: PhysicalPropertyAndCostHandler) {

  val weights: CascadesCostWeights = CascadesCostWeights.fromConf(conf)
  val startTimeNanos: Long = System.nanoTime()
  val deadlineNanos: Long = startTimeNanos + conf.cascadesTimeoutMs * 1000000L

  var rulesAppliedCount: Int = 0
  var tasksExecutedCount: Int = 0
  var prunedCount: Int = 0
  var timedOut: Boolean = false

  def isTimedOut: Boolean = {
    if (!timedOut && System.nanoTime() > deadlineNanos) {
      timedOut = true
    }
    timedOut
  }

  def canExploreMore: Boolean = !isTimedOut && !memo.isAtGroupLimit

  def elapsedMs: Long = (System.nanoTime() - startTimeNanos) / 1000000L
}

/**
 * Per-subgoal optimization context carrying the required [[PhysicalPropertySet]] and
 * Columbia branch-and-bound upper bound cost (`upperBound`).
 */
case class TaskContext(
    requiredProperty: PhysicalPropertySet,
    upperBound: Double = Double.PositiveInfinity)

/**
 * Base trait for explicit LIFO tasks executed by [[CascadesTaskScheduler]] (matching
 * StarRocks' TaskScheduler and Columbia's stack-driven search to prevent JVM stack overflow
 * and allow clean timeout/budget enforcement).
 */
sealed trait CascadesTask {
  def execute(scheduler: CascadesTaskScheduler, ctx: CascadesContext): Unit
}

/**
 * Optimizes a [[Group]] to find the minimum-cost physical plan satisfying
 * `taskCtx.requiredProperty` within `taskCtx.upperBound`.
 *
 * LIFO push order (Columbia / StarRocks best practice):
 * 1. Push OptimizeExpressionTask for logical expressions (runs LATER to expand search space)
 * 2. Push EnforceAndCostTask for existing physical expressions (runs FIRST to establish a
 *    tight upper bound for branch-and-bound pruning!)
 */
case class OptimizeGroupTask(
    group: Group,
    taskCtx: TaskContext) extends CascadesTask {

  override def execute(scheduler: CascadesTaskScheduler, ctx: CascadesContext): Unit = {
    val g = group.canonicalGroup
    val reqProp = taskCtx.requiredProperty

    // Branch-and-bound pruning via costLowerBounds
    g.getLowerBound(reqProp).foreach { lb =>
      if (lb.totalCost(ctx.weights) >= taskCtx.upperBound) {
        ctx.prunedCount += 1
        return
      }
    }

    // Check if we already have an optimal plan (or proved infeasibility at >= upperBound)
    if (g.isOptimizedFor(reqProp, taskCtx.upperBound)) {
      return
    }

    // If we already have a best expression cheaper than or equal to upperBound and group is
    // explored, we can tighten upperBound immediately.
    val effectiveUB = g.getBestExpression(reqProp) match {
      case Some((bestCost, _)) =>
        math.min(taskCtx.upperBound, bestCost.totalCost(ctx.weights))
      case None =>
        taskCtx.upperBound
    }
    val nextTaskCtx = taskCtx.copy(upperBound = effectiveUB)

    g.markOptimizedFor(reqProp, effectiveUB)

    // Push logical expressions first (so they run AFTER physical expressions on LIFO stack)
    if (ctx.canExploreMore) {
      g.logicalExpressions.foreach { logicalExpr =>
        scheduler.push(OptimizeExpressionTask(logicalExpr, nextTaskCtx))
      }
    }

    // Push physical expressions second (so they run FIRST to tighten upperBound early)
    g.physicalExpressions.foreach { physExpr =>
      scheduler.push(EnforceAndCostTask(physExpr, nextTaskCtx))
    }
  }
}

/**
 * Schedules applicable transformation and implementation rules on a logical [[GroupExpression]].
 */
case class OptimizeExpressionTask(
    groupExpr: GroupExpression,
    taskCtx: TaskContext) extends CascadesTask {

  override def execute(scheduler: CascadesTaskScheduler, ctx: CascadesContext): Unit = {
    if (ctx.isTimedOut) return

    val allRules = if (ctx.canExploreMore) {
      ctx.transformationRules ++ ctx.implementationRules
    } else {
      // If Memo hit group limit, still run implementation rules so we always have physical plans!
      ctx.implementationRules
    }

    // Push transformation rules first (executed after implementation rules on LIFO stack)
    // so implementation rules tighten the upper bound first.
    allRules.foreach { rule =>
      if (!groupExpr.hasRuleApplied(rule.id) && rule.matches(groupExpr)) {
        scheduler.push(ApplyRuleTask(groupExpr, rule, taskCtx, isExploreOnly = false))
        if (rule.needsChildExploration && ctx.canExploreMore) {
          groupExpr.children.foreach { childGroup =>
            val cg = childGroup.canonicalGroup
            if (!cg.explored) {
              scheduler.push(ExploreGroupTask(cg))
            }
          }
        }
      }
    }
  }
}

/**
 * Explores all logically equivalent expressions inside a [[Group]] without costing physical
 * plans yet (used when a parent transformation rule like Join Associativity needs to see
 * transformed child expressions).
 */
case class ExploreGroupTask(group: Group) extends CascadesTask {
  override def execute(scheduler: CascadesTaskScheduler, ctx: CascadesContext): Unit = {
    val g = group.canonicalGroup
    if (g.explored || !ctx.canExploreMore) return
    g.explored = true

    g.logicalExpressions.foreach { expr =>
      scheduler.push(ExploreExpressionTask(expr))
    }
  }
}

/**
 * Applies transformation rules to a single logical [[GroupExpression]] during exploration.
 */
case class ExploreExpressionTask(groupExpr: GroupExpression) extends CascadesTask {
  override def execute(scheduler: CascadesTaskScheduler, ctx: CascadesContext): Unit = {
    if (groupExpr.explored || !ctx.canExploreMore) return
    groupExpr.explored = true

    ctx.transformationRules.foreach { rule =>
      if (!groupExpr.hasRuleApplied(rule.id) && rule.matches(groupExpr)) {
        scheduler.push(
          ApplyRuleTask(
            groupExpr, rule, TaskContext(PhysicalPropertySet.Any), isExploreOnly = true))
        if (rule.needsChildExploration) {
          groupExpr.children.foreach { childGroup =>
            val cg = childGroup.canonicalGroup
            if (!cg.explored) {
              scheduler.push(ExploreGroupTask(cg))
            }
          }
        }
      }
    }
  }
}

/**
 * Executes a single [[CascadesRule]] on `groupExpr`, inserts resulting trees into the Memo,
 * and schedules follow-up optimization or costing tasks.
 */
case class ApplyRuleTask(
    groupExpr: GroupExpression,
    rule: CascadesRule,
    taskCtx: TaskContext,
    isExploreOnly: Boolean) extends CascadesTask {

  override def execute(scheduler: CascadesTaskScheduler, ctx: CascadesContext): Unit = {
    if (groupExpr.hasRuleApplied(rule.id)) return
    if (rule.ruleType == TransformationRuleType && !ctx.canExploreMore) return

    groupExpr.markRuleApplied(rule.id)
    ctx.rulesAppliedCount += 1

    val results = rule.transform(groupExpr, ctx.memo, ctx)
    val targetGroup = groupExpr.group.canonicalGroup

    results.foreach { newTree =>
      val (_, newExprOpt) = ctx.memo.copyIn(newTree, targetGroup = Some(targetGroup))
      newExprOpt.foreach { newExpr =>
        if (newExpr.operator.isLogical) {
          if (isExploreOnly) {
            scheduler.push(ExploreExpressionTask(newExpr))
          } else {
            scheduler.push(OptimizeExpressionTask(newExpr, taskCtx))
          }
        } else {
          scheduler.push(EnforceAndCostTask(newExpr, taskCtx))
        }
      }
    }
  }
}

/**
 * Core Cascades physical costing & property enforcement task (faithful to StarRocks'
 * `EnforceAndCostTask` and Columbia's `O_INPUTS`).
 *
 * For each candidate child property requirement vector produced by `RequiredPropertyDeriver`:
 * 1. Iterates through child groups.
 * 2. If a child group has not yet been optimized for its required property, suspends this
 *    task (re-pushing itself onto the stack with saved cursor state) and pushes
 *    `OptimizeGroupTask(childGroup, childReqProp, remainingUB)`.
 * 3. Once all children have optimal plans, sums local + child costs, checks branch-and-bound
 *    upper bound, derives actual output property via `OutputPropertyDeriver`, adds enforcer
 *    cost via `PropertyEnforcer` if parent `requiredProperty` is not satisfied, and updates
 *    both `groupExpr.lowestCostByProp` and `group.lowestCostExpressions`!
 */
case class EnforceAndCostTask(
    groupExpr: GroupExpression,
    taskCtx: TaskContext,
    private var reqIndex: Int = 0,
    private var childIndex: Int = 0,
    private var candidateChildReqs: Option[Seq[Seq[PhysicalPropertySet]]] = None,
    private var currentCost: CascadesCost = CascadesCost.Zero) extends CascadesTask {

  override def execute(scheduler: CascadesTaskScheduler, ctx: CascadesContext): Unit = {
    val g = groupExpr.group.canonicalGroup
    val reqProp = taskCtx.requiredProperty

    val localCost = ctx.propertyHandler.computeLocalCost(groupExpr, ctx.conf)
    if (localCost.isInfinite) {
      return
    }

    val allReqs = candidateChildReqs.getOrElse {
      val derived = ctx.propertyHandler.deriveRequiredChildProperties(groupExpr, reqProp)
      candidateChildReqs = Some(derived)
      derived
    }

    // Tighten upper bound dynamically from the group's best known plan for reqProp
    var upperBound = g.getBestExpression(reqProp) match {
      case Some((bestCost, _)) => math.min(taskCtx.upperBound, bestCost.totalCost(ctx.weights))
      case None => taskCtx.upperBound
    }

    while (reqIndex < allReqs.size) {
      val childReqs = allReqs(reqIndex)
      if (childIndex == 0) {
        currentCost = localCost
      }

      var pruned = false
      if (currentCost.totalCost(ctx.weights) >= upperBound) {
        ctx.prunedCount += 1
        pruned = true
      }

      while (!pruned && childIndex < groupExpr.children.size) {
        val childGroup = groupExpr.children(childIndex).canonicalGroup
        val childReq = childReqs(childIndex)

        childGroup.getBestExpression(childReq) match {
          case Some((childCost, _)) =>
            currentCost = currentCost + childCost
            if (currentCost.totalCost(ctx.weights) >= upperBound) {
              ctx.prunedCount += 1
              pruned = true
            } else {
              childIndex += 1
            }

          case None =>
            // Child group does not yet have a winner for childReq: suspend and optimize it
            // unless we already proved no plan exists within remainingUB!
            val remainingUB = upperBound - currentCost.totalCost(ctx.weights)
            if (remainingUB <= 0.0 || childGroup.isOptimizedFor(childReq, remainingUB)) {
              ctx.prunedCount += 1
              pruned = true
            } else {
              scheduler.push(this)
              scheduler.push(OptimizeGroupTask(childGroup, TaskContext(childReq, remainingUB)))
              return
            }
        }
      }

      if (!pruned) {
        // All children have valid plans! Derive output property and check/enforce parent property.
        val outputProp = ctx.propertyHandler.deriveOutputProperty(groupExpr, childReqs)

        // 1. Record for the operator's natural output property (enables reuse by other parents!)
        if (groupExpr.updateLowestCost(outputProp, currentCost, childReqs, ctx.weights)) {
          g.updateBestExpression(outputProp, currentCost, groupExpr, ctx.weights)
        }

        // 2. Compute enforcer cost if outputProp does not satisfy reqProp
        val enforcerCost = PropertyEnforcer.enforceCost(
          outputProp,
          reqProp,
          g.logicalProperties.stats,
          ctx.conf)

        val totalWithEnforcer = currentCost + enforcerCost
        if (!totalWithEnforcer.isInfinite &&
            totalWithEnforcer.totalCost(ctx.weights) < upperBound) {
          if (groupExpr.updateLowestCost(reqProp, totalWithEnforcer, childReqs, ctx.weights)) {
            if (g.updateBestExpression(reqProp, totalWithEnforcer, groupExpr, ctx.weights)) {
              upperBound = totalWithEnforcer.totalCost(ctx.weights)
            }
          }
        }
      }

      // Advance to the next candidate child property combination
      reqIndex += 1
      childIndex = 0
      currentCost = CascadesCost.Zero
    }
  }
}

/**
 * Explicit LIFO task stack driver for the Cascades search (StarRocks / Columbia architecture).
 */
class CascadesTaskScheduler extends Logging {

  private val taskStack: mutable.Stack[CascadesTask] = new mutable.Stack[CascadesTask]()

  def push(task: CascadesTask): Unit = {
    taskStack.push(task)
  }

  def run(rootTask: CascadesTask, ctx: CascadesContext): Unit = {
    taskStack.clear()
    taskStack.push(rootTask)

    while (taskStack.nonEmpty) {
      val task = taskStack.pop()
      ctx.tasksExecutedCount += 1
      task.execute(this, ctx)
    }

    logDebug(
      s"Cascades optimization completed in ${ctx.elapsedMs} ms " +
        s"(groups=${ctx.memo.groupCount}, exprs=${ctx.memo.expressionCount}, " +
        s"rulesApplied=${ctx.rulesAppliedCount}, tasks=${ctx.tasksExecutedCount}, " +
        s"pruned=${ctx.prunedCount}, timedOut=${ctx.timedOut})")
  }
}
