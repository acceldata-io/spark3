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

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet}
import org.apache.spark.sql.catalyst.plans.logical.Statistics

/**
 * Logical properties shared by all equivalent expressions in a Cascades [[Group]].
 * All plans in the same Group produce the same relational output set and share statistics.
 */
case class LogicalProperties(
    output: Seq[Attribute],
    outputSet: AttributeSet,
    stats: Statistics)

/**
 * Base operator representation stored inside a Cascades [[GroupExpression]].
 *
 * Operators can be:
 * - Logical operators (e.g., LogicalJoin, LogicalAggregate, LogicalLeaf)
 * - Physical operators (e.g., PhysicalBroadcastHashJoin, PhysicalShuffledHashJoin,
 *   PhysicalSortMergeJoin, PhysicalHashAggregate, PhysicalSortAggregate, PhysicalLeaf)
 * - Enforcer operators (e.g., EnforcerShuffle, EnforcerBroadcast, EnforcerSort)
 */
trait CascadesOperator {
  def isLogical: Boolean
  def isPhysical: Boolean = !isLogical
  def isEnforcer: Boolean = false

  /**
   * Canonical key for O(1) structural deduplication in the Memo's hash table.
   * Two operators with equal `operatorKey` and identical child Group IDs represent
   * the exact same expression in the Memo.
   */
  def operatorKey: Any
}

/**
 * Tree representation used when inserting initial plans or rule outputs into the [[Memo]].
 * A node may either reference an already-existing [[Group]] (via [[GroupLeafOperator]])
 * or wrap a [[CascadesOperator]] with child [[CascadesPlanTree]]s.
 */
case class CascadesPlanTree(
    operator: CascadesOperator,
    children: Seq[CascadesPlanTree],
    logicalProps: Option[LogicalProperties] = None,
    existingGroup: Option[Group] = None)

/** Placeholder operator pointing directly to an already-existing Group during `Memo.copyIn`. */
case class GroupRefOperator(groupId: Int) extends CascadesOperator {
  override def isLogical: Boolean = true
  override def operatorKey: Any = ("GroupRef", groupId)
}

/**
 * Structural hash key for deduplicating [[GroupExpression]]s across the entire Memo.
 */
final case class ExprKey(operatorKey: Any, childGroupIds: Seq[Int])

/**
 * A single relational operator (logical or physical) whose children are [[Group]] pointers
 * rather than concrete trees, enabling exponential plan spaces to be represented compactly.
 */
class GroupExpression(
    val operator: CascadesOperator,
    var children: Seq[Group],
    var group: Group) {

  /** BitSet of rule IDs already applied to this GroupExpression to prevent infinite loops. */
  val appliedRules: mutable.BitSet = mutable.BitSet.empty

  var explored: Boolean = false

  /**
   * Maps satisfied output [[PhysicalPropertySet]] -> (totalCost, childRequiredProperties)
   * so that `Memo.extractBestPlan` can trace back the exact child properties chosen for
   * the winning physical plan.
   */
  val lowestCostByProp: mutable.HashMap[
    PhysicalPropertySet,
    (CascadesCost, Seq[PhysicalPropertySet])] = mutable.HashMap.empty

  def hasRuleApplied(ruleId: Int): Boolean = appliedRules.contains(ruleId)

  def markRuleApplied(ruleId: Int): Unit = appliedRules.add(ruleId)

  def exprKey: ExprKey = ExprKey(operator.operatorKey, children.map(_.canonicalGroup.id))

  def updateLowestCost(
      prop: PhysicalPropertySet,
      cost: CascadesCost,
      childProps: Seq[PhysicalPropertySet],
      weights: CascadesCostWeights): Boolean = {
    lowestCostByProp.get(prop) match {
      case Some((existingCost, _)) if !cost.betterThan(existingCost, weights) =>
        false
      case _ =>
        lowestCostByProp.update(prop, (cost, childProps))
        true
    }
  }

  override def toString: String = {
    s"GroupExpr($operator, children=[${children.map(_.canonicalGroup.id).mkString(",")}])"
  }
}

/**
 * A Cascades equivalence class containing logically equivalent [[GroupExpression]]s.
 *
 * Following StarRocks & Doris Nereids:
 * - Maintains separate lists of logical and physical expressions.
 * - Buckets optimal physical expressions by required [[PhysicalPropertySet]]
 *   (`lowestCostExpressions`).
 * - Tracks per-property cost lower bounds (`costLowerBounds`) for Columbia branch-and-bound
 *   pruning.
 */
class Group(
    val id: Int,
    val logicalProperties: LogicalProperties) {

  val logicalExpressions: ArrayBuffer[GroupExpression] = ArrayBuffer.empty
  val physicalExpressions: ArrayBuffer[GroupExpression] = ArrayBuffer.empty

  /** Maps required PhysicalPropertySet -> (lowest total cost, winning GroupExpression). */
  val lowestCostExpressions: mutable.HashMap[
    PhysicalPropertySet,
    (CascadesCost, GroupExpression)] = mutable.HashMap.empty

  /**
   * Known cost lower bounds per PhysicalPropertySet. If a search arrives with upperBound <=
   * lowerBound, it can prune immediately.
   */
  val costLowerBounds: mutable.HashMap[PhysicalPropertySet, CascadesCost] = mutable.HashMap.empty

  /**
   * Highest upper bound at which optimization was completed for each required property.
   * Following Columbia / StarRocks Cascades: if a previous OptimizeGroupTask failed to find
   * any plan under a tight upperBound (winner == None), a subsequent caller with a strictly
   * looser upperBound MUST re-explore the group instead of falsely pruning!
   */
  val optimizedPropertyBounds: mutable.HashMap[PhysicalPropertySet, Double] =
    mutable.HashMap.empty

  def isOptimizedFor(prop: PhysicalPropertySet, upperBound: Double): Boolean = {
    optimizedPropertyBounds.get(prop).exists { prevBound =>
      lowestCostExpressions.contains(prop) || prevBound >= upperBound
    }
  }

  def markOptimizedFor(prop: PhysicalPropertySet, upperBound: Double): Unit = {
    val prev = optimizedPropertyBounds.getOrElse(prop, Double.NegativeInfinity)
    if (upperBound > prev) {
      optimizedPropertyBounds.update(prop, upperBound)
    }
  }

  var explored: Boolean = false

  /** Union-find forwarding pointer when two groups are merged as equivalent. */
  private var mergedTarget: Option[Group] = None

  def canonicalGroup: Group = {
    mergedTarget match {
      case Some(target) =>
        val root = target.canonicalGroup
        mergedTarget = Some(root)
        root
      case None => this
    }
  }

  def isMerged: Boolean = mergedTarget.isDefined

  def markMergedInto(target: Group): Unit = {
    if (target.canonicalGroup ne this) {
      mergedTarget = Some(target.canonicalGroup)
    }
  }

  def addExpression(expr: GroupExpression): Unit = {
    expr.group = this
    if (expr.operator.isLogical) {
      logicalExpressions += expr
    } else {
      physicalExpressions += expr
    }
  }

  def getBestExpression(prop: PhysicalPropertySet): Option[(CascadesCost, GroupExpression)] = {
    lowestCostExpressions.get(prop)
  }

  def updateBestExpression(
      prop: PhysicalPropertySet,
      cost: CascadesCost,
      expr: GroupExpression,
      weights: CascadesCostWeights): Boolean = {
    lowestCostExpressions.get(prop) match {
      case Some((existingCost, _)) if !cost.betterThan(existingCost, weights) =>
        false
      case _ =>
        lowestCostExpressions.update(prop, (cost, expr))
        true
    }
  }

  def getLowerBound(prop: PhysicalPropertySet): Option[CascadesCost] = {
    costLowerBounds.get(prop)
  }

  def updateLowerBound(
      prop: PhysicalPropertySet,
      bound: CascadesCost,
      weights: CascadesCostWeights): Unit = {
    costLowerBounds.get(prop) match {
      case Some(existing) if existing.totalCost(weights) >= bound.totalCost(weights) =>
      case _ =>
        costLowerBounds.update(prop, bound)
    }
  }

  override def toString: String = {
    s"Group($id, logical=${logicalExpressions.size}, physical=${physicalExpressions.size})"
  }
}

/**
 * Result of extracting the lowest-cost physical plan from the [[Memo]].
 */
case class ExtractedPhysicalPlan(
    operator: CascadesOperator,
    children: Seq[ExtractedPhysicalPlan],
    outputProperty: PhysicalPropertySet,
    requiredProperty: PhysicalPropertySet,
    cost: CascadesCost,
    logicalProperties: LogicalProperties)

/**
 * The Cascades Memo data structure (Graefe 1995 / Columbia / Doris Nereids / StarRocks CBO).
 *
 * Compactly stores the entire search space of equivalent logical and physical plans using
 * structural hashing (`exprIndex`) to avoid duplicate sub-expressions.
 */
class Memo(val maxGroups: Int = 10000) {

  private var nextGroupId: Int = 0
  private val groups: ArrayBuffer[Group] = ArrayBuffer.empty
  private val exprIndex: mutable.HashMap[ExprKey, GroupExpression] = mutable.HashMap.empty

  var rootGroup: Group = _

  def groupCount: Int = groups.size

  def expressionCount: Int = exprIndex.size

  def allActiveGroups: Seq[Group] = groups.filterNot(_.isMerged).toSeq

  def isAtGroupLimit: Boolean = groups.size >= maxGroups

  /**
   * Initializes the Memo from a root [[CascadesPlanTree]] and sets `rootGroup`.
   */
  def init(rootTree: CascadesPlanTree): Group = {
    val (g, _) = copyIn(rootTree, targetGroup = None)
    rootGroup = g.canonicalGroup
    rootGroup
  }

  /**
   * Inserts a [[CascadesPlanTree]] into the Memo, returning `(group, isNewExpression)`.
   *
   * - If `tree.existingGroup` is set, returns that canonical Group directly.
   * - Otherwise recursively copies in children, builds an [[ExprKey]], and deduplicates
   *   against `exprIndex`.
   * - If the expression already exists in another group and `targetGroup` is specified,
   *   merges the two equivalent groups.
   */
  def copyIn(
      tree: CascadesPlanTree,
      targetGroup: Option[Group] = None): (Group, Option[GroupExpression]) = {
    tree.existingGroup match {
      case Some(existing) =>
        return (existing.canonicalGroup, None)
      case None =>
    }

    val childGroups = tree.children.map { child =>
      copyIn(child, targetGroup = None)._1.canonicalGroup
    }

    val key = ExprKey(tree.operator.operatorKey, childGroups.map(_.id))
    exprIndex.get(key) match {
      case Some(existingExpr) =>
        val existingGroup = existingExpr.group.canonicalGroup
        targetGroup.map(_.canonicalGroup) match {
          case Some(target) if target ne existingGroup =>
            mergeGroups(existingGroup, target)
            (target.canonicalGroup, None)
          case _ =>
            (existingGroup, None)
        }

      case None =>
        val target = targetGroup.map(_.canonicalGroup).getOrElse {
          val props = tree.logicalProps.getOrElse {
            LogicalProperties(Nil, AttributeSet.empty, Statistics(sizeInBytes = 1))
          }
          newGroup(props)
        }
        val groupExpr = new GroupExpression(tree.operator, childGroups, target)
        target.addExpression(groupExpr)
        exprIndex.put(key, groupExpr)
        (target, Some(groupExpr))
    }
  }

  private def newGroup(props: LogicalProperties): Group = {
    val g = new Group(nextGroupId, props)
    nextGroupId += 1
    groups += g
    g
  }

  /**
   * Merges `from` group into `into` group when two distinct groups are discovered to be
   * logically equivalent. Updates `exprIndex` keys for affected expressions.
   */
  private def mergeGroups(from: Group, into: Group): Unit = {
    val src = from.canonicalGroup
    val dst = into.canonicalGroup
    if (src eq dst) return

    src.markMergedInto(dst)
    if (rootGroup != null && (rootGroup.canonicalGroup eq src)) {
      rootGroup = dst
    }

    // Move expressions from src into dst
    (src.logicalExpressions ++ src.physicalExpressions).foreach { expr =>
      val newChildren = expr.children.map(_.canonicalGroup)
      val newKey = ExprKey(expr.operator.operatorKey, newChildren.map(_.id))
      if (!exprIndex.contains(newKey) || (exprIndex(newKey) eq expr)) {
        expr.children = newChildren
        dst.addExpression(expr)
        exprIndex.put(newKey, expr)
      }
    }

    // Merge best known costs
    src.lowestCostExpressions.foreach { case (prop, (cost, expr)) =>
      dst.lowestCostExpressions.get(prop) match {
        case None => dst.lowestCostExpressions.update(prop, (cost, expr))
        case Some((existingCost, _)) =>
          // Keep whichever has lower unweighted sum if weights unavailable;
          // re-optimization will refine accurately.
          if (cost.cpu + cost.memory + cost.network + cost.io <
              existingCost.cpu + existingCost.memory + existingCost.network + existingCost.io) {
            dst.lowestCostExpressions.update(prop, (cost, expr))
          }
      }
    }
  }

  /**
   * Extracts the minimum-cost physical plan tree from `group` satisfying `requiredProp`.
   */
  def extractBestPlan(
      group: Group,
      requiredProp: PhysicalPropertySet): Option[ExtractedPhysicalPlan] = {
    val canonical = group.canonicalGroup
    canonical.getBestExpression(requiredProp).flatMap { case (cost, bestExpr) =>
      bestExpr.lowestCostByProp.get(requiredProp).flatMap { case (_, childProps) =>
        val extractedChildren = bestExpr.children.zip(childProps).flatMap {
          case (childGroup, childReqProp) => extractBestPlan(childGroup, childReqProp)
        }
        if (extractedChildren.length == bestExpr.children.length) {
          Some(ExtractedPhysicalPlan(
            operator = bestExpr.operator,
            children = extractedChildren,
            outputProperty = requiredProp,
            requiredProperty = requiredProp,
            cost = cost,
            logicalProperties = canonical.logicalProperties))
        } else {
          None
        }
      }
    }
  }
}
