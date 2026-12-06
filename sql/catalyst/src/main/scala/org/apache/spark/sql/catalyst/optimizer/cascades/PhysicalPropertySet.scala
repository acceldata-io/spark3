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

import org.apache.spark.sql.catalyst.expressions.{Expression, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.internal.SQLConf

/**
 * Distribution specification in the Cascades physical property system (modeled after StarRocks'
 * DistributionSpec and Doris Nereids' DistributionSpec).
 */
sealed trait DistributionSpec {
  /**
   * Returns true if a plan outputting `this` distribution satisfies the `required` distribution
   * without needing a ShuffleExchange or BroadcastExchange enforcer.
   */
  def satisfies(required: DistributionSpec): Boolean
}

/** No distribution requirement / arbitrary partitioning. */
case object AnyDistribution extends DistributionSpec {
  override def satisfies(required: DistributionSpec): Boolean = required == AnyDistribution
}

/** All tuples co-located in a single partition (Spark AllTuples / SinglePartition). */
case object SingleDistribution extends DistributionSpec {
  override def satisfies(required: DistributionSpec): Boolean = required match {
    case AnyDistribution | SingleDistribution => true
    case _: HashDistribution => true // SinglePartition satisfies ClusteredDistribution in Spark
    case _ => false
  }
}

/**
 * Hash-partitioned distribution across `keys`.
 *
 * @param keys The partitioning key expressions.
 * @param exactOrder When true (e.g., co-partitioned join sides), the key order must match exactly
 *                   (hash(a, b) != hash(b, a)). When false (e.g., ClusteredDistribution for
 *                   Aggregate), any permutation or subset of keys satisfies co-location!
 */
case class HashDistribution(
    keys: Seq[Expression],
    exactOrder: Boolean = false) extends DistributionSpec {

  private val canonicalKeys: Seq[Expression] = keys.map(_.canonicalized)

  override def satisfies(required: DistributionSpec): Boolean = required match {
    case AnyDistribution => true
    case req: HashDistribution =>
      if (req.exactOrder) {
        canonicalKeys.length == req.canonicalKeys.length &&
          canonicalKeys.zip(req.canonicalKeys).forall { case (l, r) => l == r }
      } else {
        // In Spark ClusteredDistribution(reqKeys), HashPartitioning(childKeys) satisfies it if
        // childKeys is a non-empty subset of reqKeys (all tuples with identical reqKeys have
        // identical childKeys and therefore land in the same partition).
        canonicalKeys.nonEmpty && canonicalKeys.forall(req.canonicalKeys.contains)
      }
    case _ => false
  }

  /**
   * StarRocks-style hash key-order alignment: if `this` and `other` have the exact same key set
   * in a different order (e.g., Hash(a, b) vs Hash(b, a)), returns true so a join or aggregate
   * can align its key sequence and eliminate a redundant shuffle!
   */
  def canAlignWith(other: HashDistribution): Boolean = {
    canonicalKeys.length == other.canonicalKeys.length &&
      canonicalKeys.toSet == other.canonicalKeys.toSet
  }

  override def equals(obj: Any): Boolean = obj match {
    case other: HashDistribution =>
      this.exactOrder == other.exactOrder && this.canonicalKeys == other.canonicalKeys
    case _ => false
  }

  override def hashCode(): Int = {
    31 * canonicalKeys.hashCode() + exactOrder.hashCode()
  }
}

/** Broadcast distribution for broadcast hash/nested-loop joins. */
case object BroadcastDistributionSpec extends DistributionSpec {
  override def satisfies(required: DistributionSpec): Boolean = required match {
    case AnyDistribution | BroadcastDistributionSpec => true
    case _ => false
  }
}

/**
 * Ordering specification in the Cascades physical property system.
 */
sealed trait OrderingSpec {
  def satisfies(required: OrderingSpec): Boolean
}

case object AnyOrdering extends OrderingSpec {
  override def satisfies(required: OrderingSpec): Boolean = required == AnyOrdering
}

/**
 * Partition-local ordering on `order`. Satisfies any prefix of `order`.
 */
case class RequiredOrderingSpec(order: Seq[SortOrder]) extends OrderingSpec {
  private val canonicalOrder: Seq[SortOrder] = order.map(_.canonicalized.asInstanceOf[SortOrder])

  override def satisfies(required: OrderingSpec): Boolean = required match {
    case AnyOrdering => true
    case req: RequiredOrderingSpec =>
      req.canonicalOrder.isEmpty ||
        (canonicalOrder.length >= req.canonicalOrder.length &&
          canonicalOrder.zip(req.canonicalOrder).forall { case (l, r) => l == r })
  }

  override def equals(obj: Any): Boolean = obj match {
    case other: RequiredOrderingSpec => this.canonicalOrder == other.canonicalOrder
    case _ => false
  }

  override def hashCode(): Int = canonicalOrder.hashCode()
}

/**
 * Combined Physical Property Set (Distribution + Ordering), used as the bucket key in each
 * Cascades Group's `lowestCostExpressions` table (matching StarRocks' PhysicalPropertySet
 * and Doris Nereids' PhysicalProperties).
 */
case class PhysicalPropertySet(
    distribution: DistributionSpec = AnyDistribution,
    ordering: OrderingSpec = AnyOrdering) {

  def satisfies(required: PhysicalPropertySet): Boolean = {
    distribution.satisfies(required.distribution) && ordering.satisfies(required.ordering)
  }

  def withoutOrdering: PhysicalPropertySet = copy(ordering = AnyOrdering)
}

object PhysicalPropertySet {
  val Any: PhysicalPropertySet = PhysicalPropertySet(AnyDistribution, AnyOrdering)
  val Single: PhysicalPropertySet = PhysicalPropertySet(SingleDistribution, AnyOrdering)
  val Broadcast: PhysicalPropertySet = PhysicalPropertySet(BroadcastDistributionSpec, AnyOrdering)

  def hash(keys: Seq[Expression], exactOrder: Boolean = false): PhysicalPropertySet = {
    if (keys.isEmpty) Single
    else PhysicalPropertySet(HashDistribution(keys, exactOrder), AnyOrdering)
  }

  def hashAndOrder(
      keys: Seq[Expression],
      order: Seq[SortOrder],
      exactOrder: Boolean = true): PhysicalPropertySet = {
    val dist = if (keys.isEmpty) SingleDistribution else HashDistribution(keys, exactOrder)
    val ord = if (order.isEmpty) AnyOrdering else RequiredOrderingSpec(order)
    PhysicalPropertySet(dist, ord)
  }
}

/**
 * Computes enforcer costs needed to bridge a child's `outputProp` to a parent's `requiredProp`.
 */
object PropertyEnforcer {

  /**
   * Computes the exact cost of enforcers (ShuffleExchange / BroadcastExchange / Sort) required
   * to transform a stream with `outputProp` into one satisfying `requiredProp`.
   *
   * Note: Adding a ShuffleExchange destroys existing partition-local ordering, so if both
   * distribution and ordering are unsatisfied, both ShuffleExchange and Sort must be enforced.
   */
  def enforceCost(
      outputProp: PhysicalPropertySet,
      requiredProp: PhysicalPropertySet,
      stats: Statistics,
      conf: SQLConf): CascadesCost = {
    if (outputProp.satisfies(requiredProp)) {
      return CascadesCost.Zero
    }

    var cost = CascadesCost.Zero
    var effectiveOrdering = outputProp.ordering

    // 1. Enforce Distribution if needed
    if (!outputProp.distribution.satisfies(requiredProp.distribution)) {
      requiredProp.distribution match {
        case AnyDistribution => // satisfied
        case BroadcastDistributionSpec =>
          cost = cost + CascadesCostModel.broadcastExchangeCost(stats, conf)
          effectiveOrdering = AnyOrdering
        case SingleDistribution | _: HashDistribution =>
          cost = cost + CascadesCostModel.shuffleExchangeCost(stats, conf)
          // Network shuffle breaks local sort order
          effectiveOrdering = AnyOrdering
      }
    }

    // 2. Enforce Ordering if needed
    if (!effectiveOrdering.satisfies(requiredProp.ordering)) {
      requiredProp.ordering match {
        case AnyOrdering => // satisfied
        case _: RequiredOrderingSpec =>
          cost = cost + CascadesCostModel.sortCost(stats, conf)
      }
    }

    cost
  }
}
