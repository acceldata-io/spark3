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

package org.apache.spark.sql.catalyst.statsEstimation

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap, EqualTo, GreaterThan}
import org.apache.spark.sql.catalyst.optimizer.BroadcastBuildCost
import org.apache.spark.sql.catalyst.plans.{Inner, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.internal.SQLConf

class BroadcastBuildCostSuite extends StatsEstimationTestBase with PlanTest {

  private def stat(ndv: Long): ColumnStat = ColumnStat(distinctCount = Some(ndv), min = Some(1),
    max = Some(ndv), nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))

  /** A fact scan of `rows` rows with a customer column and a store column. */
  private def fact(rows: Long): (StatsTestPlan, Attribute, Attribute) = {
    val (cust, store) = (attr("cust"), attr("store"))
    (StatsTestPlan(Seq(cust, store), rows,
      AttributeMap(Seq(cust -> stat(25000), store -> stat(200)))), cust, store)
  }

  // q1's shape: per-store averages (200 rows) joined to per-(customer, store) totals (5M rows),
  // both aggregated from a 30M-row scan.
  private val (buildScan, _, buildStore) = fact(30000000)
  private val build = Aggregate(Seq(buildStore), Seq(buildStore), buildScan)
  private val (probeScan, probeCust, probeStore) = fact(30000000)
  private val probe = Aggregate(Seq(probeCust, probeStore), Seq(probeCust, probeStore),
    Filter(org.apache.spark.sql.catalyst.expressions.IsNotNull(probeCust), probeScan))

  private def reject(b: LogicalPlan, p: LogicalPlan, aqe: Boolean, extra: (String, String)*)
      : Boolean = {
    val confs = Seq(SQLConf.CBO_BROADCAST_BUILD_COST_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) ++ extra
    withSQLConf(confs: _*) {
      BroadcastBuildCost.rejectBroadcast(b, p, SQLConf.get)
    }
  }

  test("without AQE, an aggregate build over a large scan is not broadcast") {
    assert(build.stats.rowCount.contains(200))
    assert(reject(build, probe, aqe = false))
    assert(!reject(build, probe, aqe = false,
      SQLConf.CBO_BROADCAST_BUILD_COST_ENABLED.key -> "false"))
  }

  test("with AQE, probe work behind its own exchange runs concurrently: broadcast") {
    assert(!reject(build, probe, aqe = true))
  }

  test("a pipelined probe scan waits for the build even with AQE") {
    // Probe is a bare scan, so it is pipelined into the join stage; but shuffling 30M probe rows
    // costs more than the serialized scan, so the broadcast stays.
    assert(!reject(build, probeScan, aqe = true))
    // A cheaper shuffle (weight 0.4: 0.4 * 30M < 30M serialized) flips it.
    assert(reject(build, probeScan, aqe = true,
      SQLConf.CBO_BROADCAST_BUILD_COST_SHUFFLE_WEIGHT.key -> "0.4"))
  }

  test("plain dimension builds and small inputs are unaffected") {
    // No shuffle boundary in the build side.
    assert(!reject(buildScan, probe, aqe = false))
    // Below the minimum serialized rows.
    val (smallScan, _, smallStore) = fact(1000000)
    assert(!reject(Aggregate(Seq(smallStore), Seq(smallStore), smallScan), probe, aqe = false))
  }

  test("CBO off: unaffected") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "false") {
      assert(!BroadcastBuildCost.rejectBroadcast(build, probe, SQLConf.get))
    }
  }

  test("only rejects a broadcast when the join can be a sort-merge join instead") {
    withSQLConf(SQLConf.CBO_BROADCAST_BUILD_COST_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val equi = Join(probe, build, Inner,
        Some(EqualTo(probeStore, buildStore)),
        JoinHint.NONE)
      assert(BroadcastBuildCost.rejectBroadcast(equi, buildLeft = false, SQLConf.get))
      // Without equi-join keys the alternative is a nested-loop join: keep the broadcast.
      val nonEqui = Join(probe, build, Inner,
        Some(GreaterThan(probeStore, buildStore)),
        JoinHint.NONE)
      assert(!BroadcastBuildCost.rejectBroadcast(nonEqui, buildLeft = false, SQLConf.get))
    }
    // Off by default.
    val equi = Join(probe, build, Inner,
      Some(EqualTo(probeStore, buildStore)),
      JoinHint.NONE)
    assert(!BroadcastBuildCost.rejectBroadcast(equi, buildLeft = false, SQLConf.get))
  }
}
