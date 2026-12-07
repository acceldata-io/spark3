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

import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.internal.SQLConf

/**
 * Weights for combining multi-dimensional execution costs into a single scalar value for
 * Cascades branch-and-bound comparison.
 *
 * Default weights follow StarRocks Cascades CBO & Apache Doris Nereids calibration:
 * CPU = 0.5, Memory = 2.0, Network = 1.5, I/O = 1.0.
 */
case class CascadesCostWeights(
    cpuWeight: Double = 0.5,
    memoryWeight: Double = 2.0,
    networkWeight: Double = 1.5,
    ioWeight: Double = 1.0)

object CascadesCostWeights {
  def fromConf(conf: SQLConf): CascadesCostWeights = {
    CascadesCostWeights(
      cpuWeight = conf.cascadesCostCpuWeight,
      memoryWeight = conf.cascadesCostMemoryWeight,
      networkWeight = conf.cascadesCostNetworkWeight,
      ioWeight = conf.cascadesCostIoWeight)
  }
}

/**
 * Multi-dimensional cost vector used throughout the Cascades optimizer (inspired by Apache Doris
 * Nereids CostModel and StarRocks CostEstimate).
 *
 * Unlike Spark's legacy CBO (which only compares intermediate row count and size-in-bytes),
 * CascadesCost explicitly models CPU, memory footprint, network transfer (shuffle / broadcast),
 * and scan I/O so the optimizer can jointly weigh join order, join strategy (BHJ/SHJ/SMJ),
 * aggregation strategy, and shuffle/sort reuse.
 */
case class CascadesCost(
    cpu: Double,
    memory: Double,
    network: Double,
    io: Double) {

  def isInfinite: Boolean =
    cpu.isInfinite || memory.isInfinite || network.isInfinite || io.isInfinite ||
      cpu.isNaN || memory.isNaN || network.isNaN || io.isNaN

  def +(other: CascadesCost): CascadesCost = {
    if (this.isInfinite || other.isInfinite) {
      CascadesCost.Infinite
    } else {
      CascadesCost(
        cpu = this.cpu + other.cpu,
        memory = this.memory + other.memory,
        network = this.network + other.network,
        io = this.io + other.io)
    }
  }

  def totalCost(weights: CascadesCostWeights): Double = {
    if (isInfinite) {
      Double.PositiveInfinity
    } else {
      cpu * weights.cpuWeight +
        memory * weights.memoryWeight +
        network * weights.networkWeight +
        io * weights.ioWeight
    }
  }

  def betterThan(other: CascadesCost, weights: CascadesCostWeights): Boolean = {
    this.totalCost(weights) < other.totalCost(weights)
  }
}

object CascadesCost {
  val Zero: CascadesCost = CascadesCost(0.0, 0.0, 0.0, 0.0)
  val Infinite: CascadesCost = CascadesCost(
    Double.PositiveInfinity,
    Double.PositiveInfinity,
    Double.PositiveInfinity,
    Double.PositiveInfinity)
}

/**
 * Cost estimator for physical operators and enforcers in Apache Spark.
 *
 * All byte-based metrics are normalized to kilobytes (KB) so that CPU row operations,
 * memory usage, network shuffle volume, and disk I/O stay numerically well-scaled.
 */
object CascadesCostModel {

  private val BYTES_PER_KB: Double = 1024.0
  private val DEFAULT_ROW_BYTES: Double = 64.0

  // Operator-specific tuning coefficients
  private val HASH_BUILD_CPU_FACTOR: Double = 2.0
  private val HASH_PROBE_CPU_FACTOR: Double = 1.2
  private val MERGE_JOIN_CPU_FACTOR: Double = 1.5
  private val NLJ_CPU_FACTOR: Double = 1.0
  private val HASH_MEMORY_OVERHEAD: Double = 1.5
  private val SORT_MEMORY_OVERHEAD: Double = 0.5
  private val SHUFFLE_CPU_FACTOR: Double = 1.0
  private val BROADCAST_CPU_FACTOR: Double = 0.5
  private val FILTER_CPU_FACTOR: Double = 0.5
  private val PROJECT_CPU_FACTOR: Double = 0.25
  private val HASH_AGG_CPU_FACTOR: Double = 1.5
  private val SORT_AGG_CPU_FACTOR: Double = 1.1

  // Cap runaway SizeInBytesOnlyStatsPlanVisitor Cartesian products (which multiply sizeInBytes
  // across joins to 1e30..1e80 when rowCount is absent and wipe out IEEE-754 Double precision).
  private val MAX_SIZE_ONLY_BYTES: Double = 1e15

  /**
   * Extract estimated row count from Spark Statistics, falling back to size / avgRowWidth when
   * rowCount is unavailable.
   */
  def estimateRowCount(stats: Statistics): Double = {
    stats.rowCount match {
      case Some(rc) if rc > 0 => rc.toDouble
      case Some(_) => 1.0
      case None =>
        val bytes = math.min(MAX_SIZE_ONLY_BYTES, math.max(1.0, stats.sizeInBytes.toDouble))
        math.max(1.0, bytes / DEFAULT_ROW_BYTES)
    }
  }

  def estimateBytes(stats: Statistics): Double = {
    val raw = math.max(1.0, stats.sizeInBytes.toDouble)
    if (stats.rowCount.isDefined) raw else math.min(MAX_SIZE_ONLY_BYTES, raw)
  }

  private def toKB(bytes: Double): Double = math.max(0.0, bytes) / BYTES_PER_KB

  private def log2(n: Double): Double = {
    if (n <= 1.0) 1.0 else math.log(n) / math.log(2.0)
  }

  /**
   * Effective replication factor for BroadcastExchange across cluster partitions/executors.
   * Modeled sub-linearly like Doris/StarRocks (accounts for torrent broadcast).
   */
  def broadcastReplicationFactor(conf: SQLConf): Double = {
    val partitions = math.max(1, conf.numShufflePartitions)
    math.max(2.0, math.sqrt(partitions.toDouble))
  }

  def scanCost(stats: Statistics): CascadesCost = {
    val rows = estimateRowCount(stats)
    val kb = toKB(estimateBytes(stats))
    CascadesCost(
      cpu = rows * 0.5,
      memory = 0.0,
      network = 0.0,
      io = kb)
  }

  def filterCost(childStats: Statistics): CascadesCost = {
    val rows = estimateRowCount(childStats)
    CascadesCost(cpu = rows * FILTER_CPU_FACTOR, memory = 0.0, network = 0.0, io = 0.0)
  }

  def projectCost(childStats: Statistics): CascadesCost = {
    val rows = estimateRowCount(childStats)
    CascadesCost(cpu = rows * PROJECT_CPU_FACTOR, memory = 0.0, network = 0.0, io = 0.0)
  }

  /**
   * Enforcer cost: Hash / Range / Single ShuffleExchange.
   * Includes a fixed per-shuffle-stage coordination & fetch-fanout overhead scaled by
   * `numShufflePartitions` so the planner does not spawn an extra multi-hundred-partition
   * shuffle stage just to avoid broadcasting a tiny dimension table (e.g. 74 KiB date_dim
   * in TPC-DS q2 when the probe side is already hash-partitioned by an aggregate).
   */
  def shuffleExchangeCost(stats: Statistics, conf: SQLConf = SQLConf.get): CascadesCost = {
    val rows = estimateRowCount(stats)
    val kb = toKB(estimateBytes(stats))
    val partitions = math.max(1.0, conf.numShufflePartitions.toDouble)
    val stageOverheadKB = math.min(65536.0, partitions * 64.0)
    CascadesCost(
      cpu = rows * SHUFFLE_CPU_FACTOR,
      memory = kb * 0.1,
      network = kb + stageOverheadKB,
      io = 0.0)
  }

  /**
   * Enforcer cost: BroadcastExchange.
   */
  def broadcastExchangeCost(stats: Statistics, conf: SQLConf): CascadesCost = {
    val rows = estimateRowCount(stats)
    val kb = toKB(estimateBytes(stats))
    val factor = broadcastReplicationFactor(conf)
    CascadesCost(
      cpu = rows * BROADCAST_CPU_FACTOR,
      memory = kb * HASH_MEMORY_OVERHEAD,
      network = kb * factor,
      io = 0.0)
  }

  /**
   * Enforcer cost: Sort operator (per-partition or global).
   */
  def sortCost(stats: Statistics, conf: SQLConf): CascadesCost = {
    val rows = estimateRowCount(stats)
    val kb = toKB(estimateBytes(stats))
    val partitions = math.max(1.0, conf.numShufflePartitions.toDouble)
    val rowsPerPart = math.max(1.0, rows / partitions)
    CascadesCost(
      cpu = rows * log2(rowsPerPart),
      memory = kb * SORT_MEMORY_OVERHEAD / math.sqrt(partitions),
      network = 0.0,
      io = 0.0)
  }

  /**
   * Local execution cost of BroadcastHashJoin (excluding the BroadcastExchange enforcer cost,
   * which is added separately by property enforcement or combined via broadcastHashJoinTotalCost).
   */
  def broadcastHashJoinLocalCost(
      buildStats: Statistics,
      probeStats: Statistics,
      outputStats: Statistics,
      conf: SQLConf): CascadesCost = {
    val buildRows = estimateRowCount(buildStats)
    val probeRows = estimateRowCount(probeStats)
    val outRows = estimateRowCount(outputStats)
    val buildBytes = estimateBytes(buildStats)
    val probeBytes = estimateBytes(probeStats)
    // When rowCount is absent, sizeInBytes reflects compressed on-disk Parquet/ORC file size
    // (often 3-5x smaller than uncompressed in-memory hash-table size). Only expand beyond
    // autoBroadcastJoinThreshold via cascadesMaxBroadcastFactor when real rowCount stats exist.
    val effectiveBroadcastFactor =
      if (buildStats.rowCount.isDefined) conf.cascadesMaxBroadcastFactor else 1.0
    val standardMaxBytes =
      math.max(0L, conf.autoBroadcastJoinThreshold).toDouble * effectiveBroadcastFactor
    // A dimension well under the fact (q67 item vs store_sales) is cheaper to broadcast than
    // to sort-merge, even when it is larger than autoBroadcastJoinThreshold. Join order still
    // uses the strict threshold so this does not pull an unfiltered dimension in early.
    val factDimBroadcast =
      buildBytes > standardMaxBytes &&
        buildBytes <= conf.cascadesDimBroadcastThreshold.toDouble &&
        probeBytes >= buildBytes * conf.cascadesDimBroadcastMinFactRatio

    if (conf.autoBroadcastJoinThreshold <= 0 ||
        buildBytes <= 0 ||
        (buildBytes > standardMaxBytes && !factDimBroadcast)) {
      CascadesCost.Infinite
    } else {
      // Soft penalty when exceeding standard autoBroadcastJoinThreshold up to maxBroadcastFactor
      // so we only broadcast larger tables when network/sort savings clearly outweigh memory risk.
      // Cap the penalty for a fact/dimension broadcast so a 100 MB dimension is not priced as
      // more expensive than sorting the fact.
      val threshold = math.max(1.0, conf.autoBroadcastJoinThreshold.toDouble)
      val memoryRiskMultiplier = if (buildBytes > threshold) {
        val ratio = buildBytes / threshold
        val raw = ratio * ratio
        if (factDimBroadcast) math.min(raw, 8.0) else raw
      } else {
        1.0
      }
      CascadesCost(
        cpu = buildRows * HASH_BUILD_CPU_FACTOR + probeRows * HASH_PROBE_CPU_FACTOR +
          outRows * 0.25,
        memory = toKB(buildBytes) * HASH_MEMORY_OVERHEAD * memoryRiskMultiplier,
        network = 0.0,
        io = 0.0)
    }
  }

  /**
   * Local execution cost of ShuffledHashJoin (excluding child ShuffleExchange enforcer costs).
   */
  def shuffledHashJoinLocalCost(
      buildStats: Statistics,
      probeStats: Statistics,
      outputStats: Statistics,
      conf: SQLConf): CascadesCost = {
    val buildRows = estimateRowCount(buildStats)
    val probeRows = estimateRowCount(probeStats)
    val outRows = estimateRowCount(outputStats)
    val buildBytes = estimateBytes(buildStats)
    val probeBytes = estimateBytes(probeStats)
    val partitions = math.max(1.0, conf.numShufflePartitions.toDouble)
    val perPartitionBuildBytes = buildBytes / partitions
    val maxLocalHashBytes = math.max(
      1.0,
      math.max(10L * 1024 * 1024, conf.autoBroadcastJoinThreshold).toDouble *
        conf.cascadesMaxBroadcastFactor)
    // Same budget as a normal broadcast. A wider build (q31 customer_address at ~116MB,
    // under the old 2GB cap and under 1/3 of the fact) is cheaper to sort-merge. Spark's
    // JoinSelection already refuses shuffled hash join while preferSortMergeJoin is on.
    val broadcastFactor =
      if (buildStats.rowCount.isDefined) conf.cascadesMaxBroadcastFactor else 1.0
    val broadcastBudget =
      math.max(0L, conf.autoBroadcastJoinThreshold).toDouble * broadcastFactor

    // Hard memory-safety guard: never build an in-memory HashedRelation when per-partition build
    // size exceeds safe local hash budget (would OOM executors on large fact-to-fact joins), or
    // total build side exceeds 2 GB (compressed Parquet expands ~4x in JVM heap). When
    // preferSortMergeJoin is on, also refuse a build side that is too large to broadcast.
    val maxTotalShjBytes = 2.0 * 1024 * 1024 * 1024
    val exceedsMemoryBudget =
      perPartitionBuildBytes > maxLocalHashBytes || buildBytes > maxTotalShjBytes
    val violatesBuildRatio = buildBytes * 3.0 > probeBytes
    val preferMerge = conf.preferSortMergeJoin && buildBytes > broadcastBudget
    if (exceedsMemoryBudget || violatesBuildRatio || preferMerge) {
      return CascadesCost.Infinite
    }

    CascadesCost(
      cpu = buildRows * HASH_BUILD_CPU_FACTOR + probeRows * HASH_PROBE_CPU_FACTOR +
        outRows * 0.25,
      memory = toKB(perPartitionBuildBytes) * HASH_MEMORY_OVERHEAD,
      network = 0.0,
      io = 0.0)
  }

  /**
   * Local execution cost of SortMergeJoin (excluding ShuffleExchange & Sort enforcer costs).
   */
  def sortMergeJoinLocalCost(
      leftStats: Statistics,
      rightStats: Statistics,
      outputStats: Statistics): CascadesCost = {
    val leftRows = estimateRowCount(leftStats)
    val rightRows = estimateRowCount(rightStats)
    val outRows = estimateRowCount(outputStats)
    CascadesCost(
      cpu = (leftRows + rightRows) * MERGE_JOIN_CPU_FACTOR + outRows * 0.25,
      memory = 0.0,
      network = 0.0,
      io = 0.0)
  }

  /**
   * Local execution cost of BroadcastNestedLoopJoin.
   */
  def broadcastNestedLoopJoinLocalCost(
      buildStats: Statistics,
      probeStats: Statistics,
      outputStats: Statistics): CascadesCost = {
    val buildRows = estimateRowCount(buildStats)
    val probeRows = estimateRowCount(probeStats)
    val outRows = estimateRowCount(outputStats)
    CascadesCost(
      cpu = buildRows * probeRows * NLJ_CPU_FACTOR + outRows * 0.25,
      memory = toKB(estimateBytes(buildStats)) * HASH_MEMORY_OVERHEAD,
      network = 0.0,
      io = 0.0)
  }

  /**
   * Local execution cost of CartesianProductExec.
   */
  def cartesianProductLocalCost(
      leftStats: Statistics,
      rightStats: Statistics,
      outputStats: Statistics): CascadesCost = {
    val leftRows = estimateRowCount(leftStats)
    val rightRows = estimateRowCount(rightStats)
    val outRows = estimateRowCount(outputStats)
    CascadesCost(
      cpu = leftRows * rightRows * 1.5 + outRows * 0.25,
      memory = 0.0,
      network = toKB(estimateBytes(leftStats) + estimateBytes(rightStats)),
      io = 0.0)
  }

  /**
   * Local execution cost of HashAggregate (two-phase partial + final modeled cleanly).
   * In Spark, HashAggregate uses WholeStageCodegen with a bounded UnsafeFixedWidthAggregationMap
   * (with automatic sort fallback), making it substantially faster than SortAggregate unless the
   * input is already sorted on the grouping keys.
   */
  def hashAggregateLocalCost(
      childStats: Statistics,
      outputStats: Statistics,
      conf: SQLConf): CascadesCost = {
    val inRows = estimateRowCount(childStats)
    val outRows = estimateRowCount(outputStats)
    val inKB = toKB(estimateBytes(childStats))
    val outKB = toKB(estimateBytes(outputStats))
    // When column NDV stats are absent, Spark conservatively propagates outKB == inKB;
    // cap hash-map footprint estimate at partial-agg working set so HashAgg isn't falsely
    // penalized against SortAggregate's double-sort overhead.
    val estMapKB = if (outputStats.rowCount.isDefined) outKB else math.min(outKB, inKB * 0.1)
    val partitions = math.max(1.0, conf.numShufflePartitions.toDouble)
    CascadesCost(
      cpu = inRows * HASH_AGG_CPU_FACTOR + outRows * 0.5,
      memory = (estMapKB / partitions) * HASH_MEMORY_OVERHEAD,
      network = 0.0,
      io = 0.0)
  }

  /**
   * Local execution cost of SortAggregate (excluding Sort enforcer cost).
   * Reflects lack of WholeStageCodegen and two-phase sort-merge grouping overhead.
   */
  def sortAggregateLocalCost(
      childStats: Statistics,
      outputStats: Statistics): CascadesCost = {
    val inRows = estimateRowCount(childStats)
    val outRows = estimateRowCount(outputStats)
    CascadesCost(
      cpu = inRows * (SORT_AGG_CPU_FACTOR * 3.0) + outRows * 1.5,
      memory = 0.0,
      network = 0.0,
      io = 0.0)
  }
}
