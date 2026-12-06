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

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{
  Ascending,
  Attribute,
  AttributeMap,
  AttributeReference,
  EqualTo,
  PredicateHelper,
  SortOrder
}
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.optimizer._
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.statsEstimation.{StatsEstimationTestBase, StatsTestPlan}
import org.apache.spark.sql.internal.SQLConf

class CascadesOptimizerSuite extends PlanTest with StatsEstimationTestBase with PredicateHelper {

  object CascadesOptimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Resolve Hints", Once,
        EliminateResolvedHint) ::
      Batch("Operator Optimizations", FixedPoint(100),
        CombineFilters,
        PushPredicateThroughNonJoin,
        ReorderJoin,
        PushPredicateThroughJoin,
        ColumnPruning,
        CollapseProject) ::
      Batch("Join Reorder", FixedPoint(1),
        CostBasedJoinReorder,
        CascadesLogicalOptimizer) :: Nil
  }

  private def withCascadesEnabled(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.CBO_ENABLED.key -> "true",
      SQLConf.JOIN_REORDER_ENABLED.key -> "true",
      SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "true") {
      f
    }
  }

  private val columnInfo: AttributeMap[ColumnStat] = AttributeMap(Seq(
    attr("t1.k-1-2") -> rangeColumnStat(2, 0),
    attr("t1.v-1-10") -> rangeColumnStat(10, 0),
    attr("t2.k-1-5") -> rangeColumnStat(5, 0),
    attr("t3.v-1-100") -> rangeColumnStat(100, 0),
    attr("t4.k-1-2") -> rangeColumnStat(2, 0),
    attr("t4.v-1-10") -> rangeColumnStat(10, 0),
    attr("t5.k-1-5") -> rangeColumnStat(5, 0),
    attr("t5.v-1-5") -> rangeColumnStat(5, 0)
  ))

  private val nameToAttr: Map[String, Attribute] = columnInfo.map(kv => kv._1.name -> kv._1)
  private val nameToColInfo: Map[String, (Attribute, ColumnStat)] =
    columnInfo.map(kv => kv._1.name -> kv)

  private val t1 = StatsTestPlan(
    outputList = Seq("t1.k-1-2", "t1.v-1-10").map(nameToAttr),
    rowCount = 10000,
    size = Some(10000L * 16L),
    attributeStats = AttributeMap(Seq("t1.k-1-2", "t1.v-1-10").map(nameToColInfo)))

  private val t2 = StatsTestPlan(
    outputList = Seq("t2.k-1-5").map(nameToAttr),
    rowCount = 200,
    size = Some(200L * 12L),
    attributeStats = AttributeMap(Seq("t2.k-1-5").map(nameToColInfo)))

  private val t3 = StatsTestPlan(
    outputList = Seq("t3.v-1-100").map(nameToAttr),
    rowCount = 100,
    size = Some(100L * 12L),
    attributeStats = AttributeMap(Seq("t3.v-1-100").map(nameToColInfo)))

  private val t4 = StatsTestPlan(
    outputList = Seq("t4.k-1-2", "t4.v-1-10").map(nameToAttr),
    rowCount = 50000,
    size = Some(50000L * 16L),
    attributeStats = AttributeMap(Seq("t4.k-1-2", "t4.v-1-10").map(nameToColInfo)))

  test("PhysicalPropertySet distribution and ordering satisfaction and alignment") {
    val a = $"a".int
    val b = $"b".int

    // HashDistribution exactOrder vs subset satisfaction
    val hashAB = HashDistribution(Seq(a, b), exactOrder = true)
    val hashBA = HashDistribution(Seq(b, a), exactOrder = true)
    val hashA = HashDistribution(Seq(a), exactOrder = false)
    val reqABClustered = HashDistribution(Seq(a, b), exactOrder = false)

    assert(hashAB.satisfies(hashAB))
    assert(!hashAB.satisfies(hashBA))
    assert(hashAB.canAlignWith(hashBA))
    assert(hashA.satisfies(reqABClustered))
    assert(SingleDistribution.satisfies(reqABClustered))
    assert(!AnyDistribution.satisfies(reqABClustered))

    // Ordering prefix satisfaction
    val ordAB = RequiredOrderingSpec(Seq(SortOrder(a, Ascending), SortOrder(b, Ascending)))
    val ordA = RequiredOrderingSpec(Seq(SortOrder(a, Ascending)))
    assert(ordAB.satisfies(ordA))
    assert(!ordA.satisfies(ordAB))

    // Enforcer cost: zero when satisfied, positive when shuffle/sort needed
    val stats = Statistics(sizeInBytes = 1024 * 1024, rowCount = Some(10000))
    val propAB = PhysicalPropertySet(hashAB, ordAB)
    assert(PropertyEnforcer.enforceCost(propAB, propAB, stats, conf) == CascadesCost.Zero)

    val shuffleAndSortCost = PropertyEnforcer.enforceCost(
      PhysicalPropertySet.Any, propAB, stats, conf)
    assert(shuffleAndSortCost.network > 0.0)
    assert(shuffleAndSortCost.cpu > 0.0)
  }

  test("Memo deduplication and group merging") {
    val memo = new Memo()
    val leafA = MemoLogicalLeaf(t1, 0)
    val leafB = MemoLogicalLeaf(t2, 1)
    val lPropsA = LogicalProperties(t1.output, t1.outputSet, t1.stats)
    val lPropsB = LogicalProperties(t2.output, t2.outputSet, t2.stats)

    val treeA = CascadesPlanTree(leafA, Nil, Some(lPropsA))
    val treeB = CascadesPlanTree(leafB, Nil, Some(lPropsB))
    val cond = Seq(nameToAttr("t1.k-1-2") === nameToAttr("t2.k-1-5"))
    val joinTree = CascadesPlanTree(
      MemoLogicalInnerJoin(cond),
      Seq(treeA, treeB),
      Some(LogicalProperties(t1.output ++ t2.output, t1.outputSet ++ t2.outputSet, t1.stats)))

    val rootGroup = memo.init(joinTree)
    assert(memo.groupCount == 3)
    assert(memo.expressionCount == 3)

    // Inserting the exact same tree again deduplicates completely
    val (g2, newExpr) = memo.copyIn(joinTree, Some(rootGroup))
    assert(g2.canonicalGroup eq rootGroup)
    assert(newExpr.isEmpty)
    assert(memo.groupCount == 3)
    assert(memo.expressionCount == 3)

    // Inserting commuted join adds a new logical expression to the SAME rootGroup
    val commutedTree = CascadesPlanTree(
      MemoLogicalInnerJoin(cond),
      Seq(treeB, treeA),
      Some(rootGroup.logicalProperties))
    val (g3, commutedExpr) = memo.copyIn(commutedTree, Some(rootGroup))
    assert(g3.canonicalGroup eq rootGroup)
    assert(commutedExpr.isDefined)
    assert(rootGroup.logicalExpressions.size == 2)
  }

  test("Cascades Memo reorders 3-way inner join using physical-aware cost model") {
    withCascadesEnabled {
      val originalPlan =
        t1.join(t2).join(t3).where(
          (nameToAttr("t1.k-1-2") === nameToAttr("t2.k-1-5")) &&
          (nameToAttr("t1.v-1-10") === nameToAttr("t3.v-1-100")))

      val optimized = CascadesOptimize.execute(originalPlan)

      // t1 J t3 produces 10000*100/100 = 10000 rows vs t1 J t2 producing 10000*200/5 = 400000 rows!
      // Cascades MUST join t1 and t3 before joining with t2.
      val innerJoins = optimized.collect { case j: Join => j }
      assert(innerJoins.size == 2)
      val bottomJoin = innerJoins.last
      val bottomLeaves = bottomJoin.collect { case s: StatsTestPlan => s }.toSet
      assert(bottomLeaves == Set(t1, t3),
        s"Expected bottom join to combine t1 and t3, got: $optimized")
    }
  }

  test("Cascades respects disabled flag and preserves legacy behavior") {
    withSQLConf(
      SQLConf.CBO_ENABLED.key -> "true",
      SQLConf.JOIN_REORDER_ENABLED.key -> "true",
      SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "false") {
      val plan = t1.join(t2).join(t3).where(
        (nameToAttr("t1.k-1-2") === nameToAttr("t2.k-1-5")) &&
        (nameToAttr("t1.v-1-10") === nameToAttr("t3.v-1-100")))
      val optimized = CascadesOptimize.execute(plan)
      assert(optimized.outputSet == plan.outputSet)
    }
  }

  test("DPHyp reorders bushy 4-table join and outperforms left-deep plan") {
    withSQLConf(
      SQLConf.CBO_ENABLED.key -> "true",
      SQLConf.JOIN_REORDER_ENABLED.key -> "true",
      SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "true",
      // Force DPHyp path even for 4 tables
      SQLConf.CASCADES_JOIN_REORDER_EXHAUSTIVE_THRESHOLD.key -> "2") {
      // Build 4 tables where (a J b) is very selective and (c J d) is very selective,
      // while joining across b-c before filtering would blow up!
      val aId = attr("a.id").withNullability(false)
      val bId = attr("b.id").withNullability(false)
      val bJoin = attr("b.jk").withNullability(false)
      val cJoin = attr("c.jk").withNullability(false)
      val cId = attr("c.id").withNullability(false)
      val dId = attr("d.id").withNullability(false)

      val tableA = StatsTestPlan(
        Seq(aId), rowCount = 100000, size = Some(100000L * 16),
        attributeStats = AttributeMap(Seq(aId -> rangeColumnStat(100000, 0))))
      val tableB = StatsTestPlan(
        Seq(bId, bJoin), rowCount = 10, size = Some(10L * 16),
        attributeStats = AttributeMap(Seq(
          bId -> rangeColumnStat(10, 0),
          bJoin -> rangeColumnStat(5, 0))))
      val tableC = StatsTestPlan(
        Seq(cId, cJoin), rowCount = 100000, size = Some(100000L * 16),
        attributeStats = AttributeMap(Seq(
          cId -> rangeColumnStat(100000, 0),
          cJoin -> rangeColumnStat(5, 0))))
      val tableD = StatsTestPlan(
        Seq(dId), rowCount = 10, size = Some(10L * 16),
        attributeStats = AttributeMap(Seq(dId -> rangeColumnStat(10, 0))))

      // Original chain: ((A J B) J C) J D -> joining (A J B) with huge C before D is huge!
      // Bushy (A J B) J (C J D) keeps BOTH intermediate joins tiny (10 rows each)!
      val original = tableA
        .join(tableB, Inner, Some(aId === bId))
        .join(tableC, Inner, Some(bJoin === cJoin))
        .join(tableD, Inner, Some(cId === dId))

      val optimized = CascadesOptimize.execute(original)
      val topJoin = optimized.collectFirst { case j: Join => j }.get

      // Verify bushy shape: both left and right children of topJoin are Joins!
      val leftHasJoin = topJoin.left.exists(_.isInstanceOf[Join])
      val rightHasJoin = topJoin.right.exists(_.isInstanceOf[Join])
      assert(leftHasJoin && rightHasJoin,
        s"Expected bushy join tree (A J B) J (C J D), got:\n$optimized")
    }
  }

  test("DPHyp safely handles non-inner joins (LeftOuter / LeftSemi) with CD-C conflict rules") {
    withCascadesEnabled {
      // Case 1: (t1 INNER t4) LEFT OUTER t3 ON t1.v = t3.v
      // Because t3 only references t1, DPHyp can legally join (t1 LEFT OUTER t3) or reorder t1/t4
      // while NEVER putting t4 on the right of LeftOuter.
      val plan1 = t1
        .join(t4, Inner, Some(nameToAttr("t1.k-1-2") === nameToAttr("t4.k-1-2")))
        .join(t3, LeftOuter, Some(nameToAttr("t1.v-1-10") === nameToAttr("t3.v-1-100")))
      val opt1 = CascadesOptimize.execute(plan1)
      val loj = opt1.collectFirst { case j @ Join(_, _, LeftOuter, _, _) => j }
      assert(loj.isDefined, s"LeftOuter join must be preserved:\n$opt1")
      assert(loj.get.right.collect { case s: StatsTestPlan => s }.toSet == Set(t3),
        s"Right side of LeftOuter must remain t3:\n$opt1")
      assert(opt1.outputSet == plan1.outputSet)

      // Case 2: t1 LEFT OUTER (t4 INNER t3) - t4 and t3 MUST remain grouped inside right side
      // of LeftOuter (cannot pull t4 or t3 above LeftOuter!).
      val plan2 = t1.join(
        t4.join(t3, Inner, Some(nameToAttr("t4.v-1-10") === nameToAttr("t3.v-1-100"))),
        LeftOuter,
        Some(nameToAttr("t1.k-1-2") === nameToAttr("t4.k-1-2")))
      val opt2 = CascadesOptimize.execute(plan2)
      val loj2 = opt2.collectFirst { case j @ Join(_, _, LeftOuter, _, _) => j }.get
      val rightLeaves2 = loj2.right.collect { case s: StatsTestPlan => s }.toSet
      assert(rightLeaves2 == Set(t4, t3),
        s"CD-C conflict rule must keep {t4, t3} together under LeftOuter right side:\n$opt2")

      // Case 3: LeftSemi join hypergraph
      val plan3 = t1
        .join(t4, Inner, Some(nameToAttr("t1.k-1-2") === nameToAttr("t4.k-1-2")))
        .join(t3, LeftSemi, Some(nameToAttr("t1.v-1-10") === nameToAttr("t3.v-1-100")))
      val opt3 = CascadesOptimize.execute(plan3)
      val semi = opt3.collectFirst { case j @ Join(_, _, LeftSemi, _, _) => j }
      assert(semi.isDefined, s"LeftSemi join must be preserved:\n$opt3")
      assert(opt3.outputSet == plan3.outputSet)
    }
  }

  test("DPHyp handles 15-table join graph (exceeding legacy Spark CBO 12-table limit)") {
    withCascadesEnabled {
      // Build a 15-table star/chain where legacy Spark JoinReorderDP (threshold=12) gives up!
      val numTables = 15
      val tables = (0 until numTables).map { i =>
        val col = attr(s"k_$i").withNullability(false)
        val rows = if (i == 0) 100000L else (numTables - i) * 100L
        val ndv = math.min(rows, 50L * (i + 1)).toInt
        val plan = StatsTestPlan(
          outputList = Seq(col),
          rowCount = rows,
          size = Some(rows * 16L),
          attributeStats = AttributeMap(Seq(col -> rangeColumnStat(ndv, 0))))
        (plan, col)
      }

      var joined: LogicalPlan = tables.head._1
      val factCol = tables.head._2
      for (i <- 1 until numTables) {
        joined = joined.join(tables(i)._1, Inner, Some(factCol === tables(i)._2))
      }

      val optimized = CascadesOptimize.execute(joined)
      val joinNodes = optimized.collect { case j: Join => j }
      assert(joinNodes.size == numTables - 1)
      assert(optimized.outputSet == joined.outputSet)

      // Also test Greedy fallback when table count exceeds dphypThreshold
      withSQLConf(SQLConf.CASCADES_JOIN_REORDER_DPHYP_THRESHOLD.key -> "8") {
        val greedyOpt = CascadesOptimize.execute(joined)
        assert(greedyOpt.collect { case j: Join => j }.size == numTables - 1)
        assert(greedyOpt.outputSet == joined.outputSet)
      }
    }
  }

  test("Cost-based Eager Aggregation pushes down partial aggregate only when cost decreases") {
    withCascadesEnabled {
      val factKey = attr("f.dim_id").withNullability(false)
      val factAmt = $"f.amt".long.withNullability(false)
      val dimId = attr("d.id").withNullability(false)
      val dimRegion = attr("d.region").withNullability(false)

      // Scenario A: Huge fact table (10M rows) with only 50 distinct dim_id values!
      // Partial aggregation shrinks fact from 10M rows -> 50 rows BEFORE the join!
      val bigFactLowNdv = StatsTestPlan(
        outputList = Seq(factKey, factAmt),
        rowCount = 10000000L,
        size = Some(10000000L * 24L),
        attributeStats = AttributeMap(Seq(
          factKey -> rangeColumnStat(50, 0),
          factAmt -> rangeColumnStat(1000, 0))))

      val dimTable = StatsTestPlan(
        outputList = Seq(dimId, dimRegion),
        rowCount = 50000L,
        size = Some(50000L * 24L),
        attributeStats = AttributeMap(Seq(
          dimId -> rangeColumnStat(50000, 0),
          dimRegion -> rangeColumnStat(10, 0))))

      val aggOverJoin = Aggregate(
        Seq(dimRegion),
        Seq(
          dimRegion,
          Sum(factAmt).toAggregateExpression().as("total_amt"),
          Count(factAmt).toAggregateExpression().as("cnt"),
          Min(factAmt).toAggregateExpression().as("min_amt"),
          Max(factAmt).toAggregateExpression().as("max_amt")),
        bigFactLowNdv.join(dimTable, Inner, Some(factKey === dimId)))

      val pushed = EagerAggregateRule.tryPushDown(aggOverJoin, conf)
      assert(pushed.isDefined, "Expected EagerAggregateRule to push partial agg below join")
      // Verify a partial Aggregate now sits BELOW the Join
      val joinUnderAgg = pushed.get.asInstanceOf[Aggregate].child.asInstanceOf[Join]
      assert(joinUnderAgg.left.isInstanceOf[Aggregate],
        s"Expected partial Aggregate on fact side of join, got:\n${pushed.get}")

      // Scenario B: Fact table where dim_id is almost unique (NDV = 9,500,000 / 10,000,000)
      // Partial aggregation does NOT reduce rows -> cost-based gate MUST reject pushdown!
      val bigFactHighNdv = StatsTestPlan(
        outputList = Seq(factKey, factAmt),
        rowCount = 10000000L,
        size = Some(10000000L * 24L),
        attributeStats = AttributeMap(Seq(
          factKey -> rangeColumnStat(9500000, 0),
          factAmt -> rangeColumnStat(1000, 0))))

      val aggHighNdv = aggOverJoin.copy(
        child = bigFactHighNdv.join(dimTable, Inner, Some(factKey === dimId)))
      assert(EagerAggregateRule.tryPushDown(aggHighNdv, conf).isEmpty,
        "EagerAggregateRule must NOT push down when grouping key has high NDV")

      // Scenario C: Decimal SUM must NOT be pushed down (avoid precision widening mismatch)
      val factDec = $"f.dec".decimal(10, 2)
      val factDecTable = StatsTestPlan(
        outputList = Seq(factKey, factDec),
        rowCount = 10000000L,
        size = Some(10000000L * 24L),
        attributeStats = AttributeMap(Seq(
          factKey -> rangeColumnStat(50, 0),
          factDec -> rangeColumnStat(1000, 0))))
      val decAgg = Aggregate(
        Seq(dimRegion),
        Seq(dimRegion, Sum(factDec).toAggregateExpression().as("s")),
        factDecTable.join(dimTable, Inner, Some(factKey === dimId)))
      assert(EagerAggregateRule.tryPushDown(decAgg, conf).isEmpty,
        "EagerAggregateRule must not push down Decimal SUM")

      // Scenario D: COUNT(DISTINCT ...) must NOT be pushed down
      val distinctAgg = Aggregate(
        Seq(dimRegion),
        Seq(dimRegion, Count(factAmt).toAggregateExpression(isDistinct = true).as("cd")),
        bigFactLowNdv.join(dimTable, Inner, Some(factKey === dimId)))
      assert(EagerAggregateRule.tryPushDown(distinctAgg, conf).isEmpty,
        "EagerAggregateRule must not push down DISTINCT aggregates")
    }
  }

  private case class SizeOnlyLeaf(
      override val output: Seq[Attribute],
      sizeBytes: Long) extends LeafNode {
    override def computeStats(): Statistics = Statistics(sizeInBytes = BigInt(sizeBytes))
  }

  test("DPHyp reorders 11-table TPC-DS q72 with size-only stats avoiding cs-inv explosion") {
    // Models TPC-DS q72 with realistic 1TB HDFS Parquet file sizes and NO rowCount stats:
    // Spark's legacy CBO skips join reordering completely when rowCount is absent, leaving
    // catalog_sales (296.5 GB) JOIN inventory (11.6 GB) on cs_item_sk = inv_item_sk at the
    // very bottom (catastrophic many-to-many explosion!). Cascades DPHyp must push selective
    // dimensions (d1, hd, cd, d3) onto catalog_sales BEFORE joining inventory, avoid any
    // non-equi BNLJ cross-product (d3 x d1), avoid pre-joining (d1 x d2) onto inventory,
    // and preserve both LeftOuter joins (promotion, catalog_returns).
    withSQLConf(
      SQLConf.CBO_ENABLED.key -> "true",
      SQLConf.JOIN_REORDER_ENABLED.key -> "true",
      SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "true") {

      val csSoldDate = $"cs_sold_date_sk".int
      val csShipDate = $"cs_ship_date_sk".int
      val csBillCdemo = $"cs_bill_cdemo_sk".int
      val csBillHdemo = $"cs_bill_hdemo_sk".int
      val csItem = $"cs_item_sk".int
      val csPromo = $"cs_promo_sk".int
      val csOrder = $"cs_order_number".int
      val csQty = $"cs_quantity".int

      val invDate = $"inv_date_sk".int
      val invItem = $"inv_item_sk".int
      val invWh = $"inv_warehouse_sk".int
      val invQty = $"inv_quantity_on_hand".int

      val wWh = $"w_warehouse_sk".int
      val iItem = $"i_item_sk".int
      val cdSk = $"cd_demo_sk".int
      val cdStatus = $"cd_marital_status".string
      val hdSk = $"hd_demo_sk".int
      val hdPot = $"hd_buy_potential".string
      val d1Sk = $"d1_date_sk".int
      val d1Date = $"d1_date".int
      val d1Week = $"d1_week_seq".int
      val d1Year = $"d1_year".int
      val d2Sk = $"d2_date_sk".int
      val d2Week = $"d2_week_seq".int
      val d3Sk = $"d3_date_sk".int
      val d3Date = $"d3_date".int
      val pSk = $"p_promo_sk".int
      val crItem = $"cr_item_sk".int
      val crOrder = $"cr_order_number".int

      val cs = SizeOnlyLeaf(
        Seq(csSoldDate, csShipDate, csBillCdemo, csBillHdemo, csItem, csPromo, csOrder, csQty),
        296L * 1024 * 1024 * 1024)
      val inv = SizeOnlyLeaf(Seq(invDate, invItem, invWh, invQty), 11L * 1024 * 1024 * 1024)
      val wh = SizeOnlyLeaf(Seq(wWh), 8192L)
      val item = SizeOnlyLeaf(Seq(iItem), 15L * 1024 * 1024)
      val cd = Filter(cdStatus === "D", SizeOnlyLeaf(Seq(cdSk, cdStatus), 8L * 1024 * 1024))
      val hd = Filter(hdPot === ">10000", SizeOnlyLeaf(Seq(hdSk, hdPot), 165000L))
      val d1 = Filter(d1Year === 1999,
        SizeOnlyLeaf(Seq(d1Sk, d1Date, d1Week, d1Year), 1800000L))
      val d2 = SizeOnlyLeaf(Seq(d2Sk, d2Week), 1800000L)
      val d3 = SizeOnlyLeaf(Seq(d3Sk, d3Date), 1800000L)
      val promo = SizeOnlyLeaf(Seq(pSk), 440000L)
      val cr = SizeOnlyLeaf(Seq(crItem, crOrder), 29L * 1024 * 1024 * 1024)

      // Original TPC-DS q72 SQL FROM-clause order (cs JOIN inv at the bottom!)
      val q72Join = cs
        .join(inv, Inner, Some((csItem === invItem) && (invQty < csQty)))
        .join(wh, Inner, Some(wWh === invWh))
        .join(item, Inner, Some(iItem === csItem))
        .join(cd, Inner, Some(csBillCdemo === cdSk))
        .join(hd, Inner, Some(csBillHdemo === hdSk))
        .join(d1, Inner, Some(csSoldDate === d1Sk))
        .join(d2, Inner, Some((invDate === d2Sk) && (d1Week === d2Week)))
        .join(d3, Inner, Some((csShipDate === d3Sk) && (d3Date > d1Date)))
        .join(promo, LeftOuter, Some(csPromo === pSk))
        .join(cr, LeftOuter, Some((crItem === csItem) && (crOrder === csOrder)))

      val optimized = CascadesLogicalOptimizer.apply(q72Join)

      // 1. Both LeftOuter joins must remain LeftOuter
      val leftOuters = optimized.collect { case j @ Join(_, _, LeftOuter, _, _) => j }
      assert(leftOuters.size == 2, s"Expected 2 LeftOuter joins preserved, got:\n$optimized")

      // 2. Every join in the optimized plan must have an equi-join key (ZERO pure non-equi BNLJ!)
      val nonEquiJoins = optimized.collect {
        case j: Join if !j.condition.exists(c =>
            splitConjunctivePredicates(c).exists(_.isInstanceOf[EqualTo])) => j
      }
      assert(nonEquiJoins.isEmpty,
        s"Expected zero pure non-equi joins (BNLJ), found:\n$nonEquiJoins\nFull plan:\n$optimized")

      // 3. The join combining catalog_sales with inventory must NOT be a raw 2-table (cs JOIN inv)
      //    at the bottom, AND must combine cs with filtered dimensions (d1/cd/hd) before inventory!
      val csInvJoin = optimized.collectFirst {
        case j @ Join(l, r, Inner, _, _)
            if (l.outputSet.contains(csItem) && r.outputSet.contains(invItem)) ||
               (r.outputSet.contains(csItem) && l.outputSet.contains(invItem)) => j
      }
      assert(csInvJoin.isDefined, s"Expected an inner join combining cs and inv:\n$optimized")
      val csSide = if (csInvJoin.get.left.outputSet.contains(csItem)) {
        csInvJoin.get.left
      } else {
        csInvJoin.get.right
      }
      assert(csSide.outputSet.contains(d1Sk),
        s"Expected d1 (d_year=1999) joined to catalog_sales BEFORE inventory:\n$optimized")
      assert(csSide.outputSet.contains(cdSk),
        s"Expected cd (marital_status='D') joined to catalog_sales BEFORE inventory:\n$optimized")
      assert(csSide.outputSet.contains(hdSk),
        s"Expected hd (buy_potential='>10000') joined to catalog_sales BEFORE inventory:\n$optimized")

      // 4. Composite join key: cs-inv join must have BOTH cs_item_sk = inv_item_sk AND
      //    d1_week_seq = d2_week_seq (eliminating the single-key 5,200x fanout!)
      val csInvEquiCount = csInvJoin.get.condition
        .map(c => splitConjunctivePredicates(c).count(_.isInstanceOf[EqualTo]))
        .getOrElse(0)
      assert(csInvEquiCount >= 2,
        s"Expected composite (>=2) equi-join keys between cs and inv subtrees, got " +
          s"$csInvEquiCount in:\n${csInvJoin.get}")
    }
  }

  test("Size-only DPHyp filters customer and address before unfiltered item on q18") {
    // 1 TB TPC-DS q18, size-only stats, no ANALYZE:
    // catalog_sales 296 GiB, customer 1.8 GiB (birth-month IN), customer_address 116 MiB
    // (state IN), item 138 MiB with no predicate. A 512 MiB dimension cap classified the
    // filtered customer as a fact-to-fact fanout and joined unfiltered item first, exploding
    // the shuffled intermediate from ~2.7 GiB to ~69 GiB.
    withCascadesEnabled {
      val csSoldDate = $"cs_sold_date_sk".int
      val csItem = $"cs_item_sk".int
      val csBillCdemo = $"cs_bill_cdemo_sk".int
      val csBillCustomer = $"cs_bill_customer_sk".int
      val csQty = $"cs_quantity".int

      val dSk = $"d_date_sk".int
      val dYear = $"d_year".int

      val iSk = $"i_item_sk".int
      val iItemId = $"i_item_id".string

      val cd1Sk = $"cd1_demo_sk".int
      val cd1Gender = $"cd1_gender".string
      val cd1Edu = $"cd1_education_status".string

      val cSk = $"c_customer_sk".int
      val cCurCdemo = $"c_current_cdemo_sk".int
      val cCurAddr = $"c_current_addr_sk".int
      val cBirthMonth = $"c_birth_month".int

      val cd2Sk = $"cd2_demo_sk".int

      val caSk = $"ca_address_sk".int
      val caState = $"ca_state".string

      val cs = SizeOnlyLeaf(
        Seq(csSoldDate, csItem, csBillCdemo, csBillCustomer, csQty),
        296L * 1024 * 1024 * 1024)
      val dateDim = Filter(dYear === 1998, SizeOnlyLeaf(Seq(dSk, dYear), 2L * 1024 * 1024))
      val item = SizeOnlyLeaf(Seq(iSk, iItemId), 138L * 1024 * 1024)
      val cd1 = Filter(
        (cd1Gender === "F") && (cd1Edu === "Unknown"),
        SizeOnlyLeaf(Seq(cd1Sk, cd1Gender, cd1Edu), 8L * 1024 * 1024))
      val customer = Filter(
        cBirthMonth.in(1, 6, 8, 9, 12, 2),
        SizeOnlyLeaf(Seq(cSk, cCurCdemo, cCurAddr, cBirthMonth), 1800L * 1024 * 1024))
      val cd2 = SizeOnlyLeaf(Seq(cd2Sk), 8L * 1024 * 1024)
      val ca = Filter(
        caState.in("MS", "IN", "ND", "OK", "NM", "VA"),
        SizeOnlyLeaf(Seq(caSk, caState), 116L * 1024 * 1024))

      val q18Join = Project(
        Seq(iItemId, caState, csQty),
        cs.join(dateDim, Inner, Some(csSoldDate === dSk))
          .join(item, Inner, Some(csItem === iSk))
          .join(cd1, Inner, Some(csBillCdemo === cd1Sk))
          .join(customer, Inner, Some(csBillCustomer === cSk))
          .join(cd2, Inner, Some(cCurCdemo === cd2Sk))
          .join(ca, Inner, Some(cCurAddr === caSk)))

      val optimized = CascadesLogicalOptimizer.apply(q18Join)

      // Item must be the outermost join. Customer and customer_address keys are projected
      // away once used, so the surviving ca_state column proves both filters ran first.
      val itemJoin = optimized.collectFirst { case j: Join => j }
      assert(itemJoin.isDefined, s"Expected a join:\n$optimized")
      val (factSide, itemSide) = if (itemJoin.get.left.outputSet.contains(iSk)) {
        (itemJoin.get.right, itemJoin.get.left)
      } else {
        (itemJoin.get.left, itemJoin.get.right)
      }
      assert(itemSide.outputSet.contains(iSk) && factSide.outputSet.contains(csItem),
        s"Expected unfiltered item as the outermost join, got:\n$optimized")
      assert(factSide.outputSet.contains(caState),
        s"Expected filtered customer and customer_address joined BEFORE unfiltered item, " +
          s"got:\n$optimized")
    }
  }

  test("Size-only DPHyp still defers unfiltered item when projection shrinks it under the broadcast cap") {
    // Column pruning scales item's sizeInBytes by output width. A 138 MiB item projected to
    // two columns falls under autoBroadcastJoinThreshold, and the old cost then joined it
    // before the birth-month filter. The deferral must use the underlying scan size.
    withCascadesEnabled {
      val csSoldDate = $"cs_sold_date_sk".int
      val csItem = $"cs_item_sk".int
      val csBillCustomer = $"cs_bill_customer_sk".int
      val csQty = $"cs_quantity".int
      val dSk = $"d_date_sk".int
      val dYear = $"d_year".int
      val iSk = $"i_item_sk".int
      val iItemId = $"i_item_id".string
      val pads = (1 to 40).map(i => AttributeReference(s"i_pad_$i", StringType)())
      val cSk = $"c_customer_sk".int
      val cBirthMonth = $"c_birth_month".int
      val caSk = $"ca_address_sk".int
      val caState = $"ca_state".string

      val cs = SizeOnlyLeaf(
        Seq(csSoldDate, csItem, csBillCustomer, csQty), 296L * 1024 * 1024 * 1024)
      val dateDim = Filter(dYear === 1998, SizeOnlyLeaf(Seq(dSk, dYear), 2L * 1024 * 1024))
      val item = Project(
        Seq(iSk, iItemId),
        SizeOnlyLeaf(iSk +: iItemId +: pads, 138L * 1024 * 1024))
      val customer = Filter(
        cBirthMonth.in(1, 6, 8, 9, 12, 2),
        SizeOnlyLeaf(Seq(cSk, cBirthMonth), 1800L * 1024 * 1024))
      val ca = Filter(
        caState.in("MS", "IN", "ND", "OK", "NM", "VA"),
        SizeOnlyLeaf(Seq(caSk, caState), 116L * 1024 * 1024))

      val q18Join = Project(
        Seq(iItemId, caState, csQty),
        cs.join(dateDim, Inner, Some(csSoldDate === dSk))
          .join(item, Inner, Some(csItem === iSk))
          .join(customer, Inner, Some(csBillCustomer === cSk))
          .join(ca, Inner, Some(cSk === caSk)))

      val optimized = CascadesLogicalOptimizer.apply(q18Join)
      val itemJoin = optimized.collectFirst { case j: Join => j }
      assert(itemJoin.isDefined, s"Expected a join:\n$optimized")
      val (factSide, itemSide) = if (itemJoin.get.left.outputSet.contains(iSk)) {
        (itemJoin.get.right, itemJoin.get.left)
      } else {
        (itemJoin.get.left, itemJoin.get.right)
      }
      assert(itemSide.outputSet.contains(iSk) && factSide.outputSet.contains(csItem),
        s"Expected projected unfiltered item as the outermost join, got:\n$optimized")
      assert(factSide.outputSet.contains(caState),
        s"Expected selective customer and customer_address before projected item, got:\n$optimized")
    }
  }

  test("Size-only DPHyp avoids bushy customer-address branch and early unfiltered store on q19") {
    withCascadesEnabled {
      val ssSoldDate = $"ss_sold_date_sk".int
      val ssItem = $"ss_item_sk".int
      val ssCustomer = $"ss_customer_sk".int
      val ssStore = $"ss_store_sk".int
      val ssPrice = $"ss_ext_sales_price".long

      val dSk = $"d_date_sk".int
      val dMoy = $"d_moy".int
      val dYear = $"d_year".int

      val iSk = $"i_item_sk".int
      val iBrandId = $"i_brand_id".int
      val iBrand = $"i_brand".string
      val iMfgId = $"i_manufact_id".int
      val iMfg = $"i_manufact".string
      val iMgrId = $"i_manager_id".int

      val cSk = $"c_customer_sk".int
      val cAddr = $"c_current_addr_sk".int

      val caSk = $"ca_address_sk".int
      val caZip = $"ca_zip".string

      val sSk = $"s_store_sk".int
      val sZip = $"s_zip".string

      val ss = SizeOnlyLeaf(
        Seq(ssSoldDate, ssItem, ssCustomer, ssStore, ssPrice),
        83L * 1024 * 1024 * 1024)
      val d = Filter((dMoy === 11) && (dYear === 1998),
        SizeOnlyLeaf(Seq(dSk, dMoy, dYear), 6L * 1024 * 1024))
      val item = Filter(iMgrId === 8,
        SizeOnlyLeaf(Seq(iSk, iBrandId, iBrand, iMfgId, iMfg, iMgrId), 28L * 1024 * 1024))
      val customer = SizeOnlyLeaf(Seq(cSk, cAddr), 142L * 1024 * 1024)
      val ca = SizeOnlyLeaf(Seq(caSk, caZip), 16L * 1024 * 1024)
      val store = SizeOnlyLeaf(Seq(sSk, sZip), 400L * 1024)

      val q19Join = Project(
        Seq(iBrandId, iBrand, iMfgId, iMfg, ssPrice),
        d.join(ss, Inner, Some(dSk === ssSoldDate))
          .join(item, Inner, Some(ssItem === iSk))
          .join(customer, Inner, Some(ssCustomer === cSk))
          .join(ca, Inner, Some(cAddr === caSk))
          .join(store, Inner, Some((ssStore === sSk) && (caZip =!= sZip))))

      val optimized = CascadesLogicalOptimizer.apply(q19Join)

      // 1. Must NOT build a bushy (customer JOIN customer_address) subtree separate from store_sales
      val bushyCustomerCa = optimized.collectFirst {
        case j @ Join(l, r, Inner, _, _)
            if ((l.outputSet.contains(cSk) && r.outputSet.contains(caSk)) ||
                (r.outputSet.contains(cSk) && l.outputSet.contains(caSk))) &&
               !j.outputSet.contains(ssPrice) => j
      }
      assert(bushyCustomerCa.isEmpty,
        s"Expected left-deep plan without bushy (customer JOIN customer_address), got:\n$optimized")

      // 2. Unfiltered store (adding string s_zip) must NOT be joined before customer shuffle
      val customerJoin = optimized.collectFirst {
        case j @ Join(l, r, Inner, _, _)
            if (l.outputSet.contains(cSk) && r.outputSet.contains(ssCustomer)) ||
               (r.outputSet.contains(cSk) && l.outputSet.contains(ssCustomer)) => j
      }
      assert(customerJoin.isDefined, s"Expected join between store_sales and customer:\n$optimized")
      assert(!customerJoin.get.outputSet.contains(sZip),
        s"Expected unfiltered store (s_zip) deferred AFTER customer join, got:\n$optimized")
    }
  }

  test("Size-only DPHyp does not hallucinate BHJ for filtered >10 MiB dimension (q48)") {
    withCascadesEnabled {
      val ssDate = $"ss_sold_date_sk".int
      val ssCdemo = $"ss_cdemo_sk".int
      val ssAddr = $"ss_addr_sk".int
      val ssQty = $"ss_quantity".int
      val ssPrice = $"ss_sales_price".long
      val ssProfit = $"ss_net_profit".long

      val dSk = $"d_date_sk".int
      val dYear = $"d_year".int

      val cdSk = $"cd_demo_sk".int
      val cdMarital = $"cd_marital_status".string
      val cdEdu = $"cd_education_status".string

      val caSk = $"ca_address_sk".int
      val caCountry = $"ca_country".string
      val caState = $"ca_state".string

      val ss = Filter(
        ((ssPrice >= 100L && ssPrice <= 150L) || (ssPrice >= 50L && ssPrice <= 100L)) &&
          ((ssProfit >= 0L && ssProfit <= 2000L) || (ssProfit >= 150L && ssProfit <= 3000L)),
        SizeOnlyLeaf(
          Seq(ssDate, ssCdemo, ssAddr, ssQty, ssPrice, ssProfit),
          112L * 1024 * 1024 * 1024))
      // 74 KiB -> physically broadcastable BHJ
      val d = Project(Seq(dSk),
        Filter(dYear === 2001, SizeOnlyLeaf(Seq(dSk, dYear), 74L * 1024)))
      // 3.6 MiB -> physically broadcastable BHJ
      val cd = Project(Seq(cdSk, cdMarital, cdEdu),
        Filter(
          (cdMarital === "M" && cdEdu === "4 yr Degree") ||
            (cdMarital === "D" && cdEdu === "2 yr Degree"),
          SizeOnlyLeaf(Seq(cdSk, cdMarital, cdEdu), 3600L * 1024)))
      // 116 MiB raw table -> ~63 MiB after Project (> 10 MiB threshold -> ALWAYS SHJ physically!),
      // even though heuristic sel = 0.15 * 0.5 = 0.075 shrinks effBytes well below 10 MiB!
      val ca = Project(Seq(caSk, caState),
        Filter(
          (caCountry === "United States") &&
            (caState.in("CO", "OH", "TX") || caState.in("OR", "MN", "KY")),
          SizeOnlyLeaf(Seq(caSk, caCountry, caState), 116L * 1024 * 1024)))
      assert(ca.stats.sizeInBytes > SQLConf.get.autoBroadcastJoinThreshold,
        s"Sanity check: projected ca (${ca.stats.sizeInBytes}) must exceed broadcast threshold")

      val cdCond = (cdSk === ssCdemo) &&
        ((cdMarital === "M" && cdEdu === "4 yr Degree" && ssPrice >= 100L && ssPrice <= 150L) ||
          (cdMarital === "D" && cdEdu === "2 yr Degree" && ssPrice >= 50L && ssPrice <= 100L))
      val caCond = (ssAddr === caSk) &&
        ((caState.in("CO", "OH", "TX") && ssProfit >= 0L && ssProfit <= 2000L) ||
          (caState.in("OR", "MN", "KY") && ssProfit >= 150L && ssProfit <= 3000L))

      val q48Plan = Project(
        Seq(ssQty),
        ss.join(cd, Inner, Some(cdCond))
          .join(ca, Inner, Some(caCond))
          .join(d, Inner, Some(ssDate === dSk)))

      val optimized = CascadesLogicalOptimizer.apply(q48Plan)

      // The join with customer_address (SHJ) must sit ABOVE both broadcastable joins
      // (date_dim and customer_demographics), never underneath them!
      val caJoin = optimized.collectFirst {
        case j @ Join(l, r, Inner, _, _)
            if (l.outputSet.contains(caSk) && r.outputSet.contains(ssAddr)) ||
               (r.outputSet.contains(caSk) && l.outputSet.contains(ssAddr)) => j
      }
      assert(caJoin.isDefined, s"Expected join with customer_address:\n$optimized")
      val factSide = if (caJoin.get.left.outputSet.contains(ssAddr)) {
        caJoin.get.left
      } else {
        caJoin.get.right
      }
      // Both d and cd should already be joined inside factSide (below caJoin),
      // so neither ssDate nor ssCdemo should still be needed above caJoin!
      assert(!factSide.outputSet.contains(ssDate),
        s"Expected BHJ(date_dim) pushed BELOW SHJ(customer_address), got:\n$optimized")
      assert(!factSide.outputSet.contains(ssCdemo),
        s"Expected BHJ(customer_demographics) pushed BELOW SHJ(customer_address), got:\n$optimized")
    }
  }

  test("CascadesLogicalOptimizer pushes unpushed Filter above Join before buildHyperGraph (q48)") {
    withCascadesEnabled {
      val ssDate = $"ss_sold_date_sk".int
      val ssCdemo = $"ss_cdemo_sk".int
      val ssAddr = $"ss_addr_sk".int
      val ssStore = $"ss_store_sk".int
      val ssQty = $"ss_quantity".int
      val ssPrice = $"ss_sales_price".long
      val ssProfit = $"ss_net_profit".long

      val sSk = $"s_store_sk".int
      val dSk = $"d_date_sk".int
      val dYear = $"d_year".int
      val cdSk = $"cd_demo_sk".int
      val cdMarital = $"cd_marital_status".string
      val caSk = $"ca_address_sk".int
      val caCountry = $"ca_country".string
      val caState = $"ca_state".string

      val ss = SizeOnlyLeaf(
        Seq(ssDate, ssCdemo, ssAddr, ssStore, ssQty, ssPrice, ssProfit),
        112L * 1024 * 1024 * 1024)
      // Unfiltered store (sel = 1.0)
      val store = SizeOnlyLeaf(Seq(sSk), 7L * 1024)
      val d = Project(Seq(dSk),
        Filter(dYear === 2001, SizeOnlyLeaf(Seq(dSk, dYear), 74L * 1024)))
      val cd = Project(Seq(cdSk, cdMarital),
        Filter(cdMarital === "M" || cdMarital === "D",
          SizeOnlyLeaf(Seq(cdSk, cdMarital), 3600L * 1024)))
      val ca = Project(Seq(caSk, caState),
        Filter(
          (caCountry === "United States") && (caState.in("CO", "OH") || caState.in("OR", "MN")),
          SizeOnlyLeaf(Seq(caSk, caCountry, caState), 116L * 1024 * 1024)))

      // Mirror the exact plan entering CascadesLogicalOptimizer in q48:
      // an unpushed single-side Filter sits above Project(Join(store_sales, store))!
      val trappedSsStore = Filter(
        ((ssPrice >= 100L && ssPrice <= 150L) || (ssPrice >= 50L && ssPrice <= 100L)) &&
          ((ssProfit >= 0L && ssProfit <= 2000L) || (ssProfit >= 150L && ssProfit <= 3000L)),
        Project(
          Seq(ssDate, ssCdemo, ssAddr, ssQty, ssPrice, ssProfit),
          ss.join(store, Inner, Some(sSk === ssStore))))

      val q48Plan = Project(
        Seq(ssQty),
        trappedSsStore
          .join(cd, Inner, Some((cdSk === ssCdemo) &&
            ((cdMarital === "M" && ssPrice >= 100L) || (cdMarital === "D" && ssPrice < 100L))))
          .join(ca, Inner, Some((ssAddr === caSk) &&
            ((caState.in("CO", "OH") && ssProfit >= 0L) ||
              (caState.in("OR", "MN") && ssProfit >= 150L))))
          .join(d, Inner, Some(ssDate === dSk)))

      val optimized = CascadesLogicalOptimizer.apply(q48Plan)

      // Unfiltered store (sel = 1.0) must NOT remain glued to store_sales at the bottom;
      // it should be unlocked from behind the Filter and deferred above selective joins!
      val storeJoin = optimized.collectFirst {
        case j @ Join(l, r, Inner, _, _)
            if (l.outputSet.contains(sSk) && r.outputSet.contains(ssStore)) ||
               (r.outputSet.contains(sSk) && l.outputSet.contains(ssStore)) => j
      }
      assert(storeJoin.isDefined, s"Expected join with store:\n$optimized")
      val factSideOfStore = if (storeJoin.get.left.outputSet.contains(ssStore)) {
        storeJoin.get.left
      } else {
        storeJoin.get.right
      }
      assert(!factSideOfStore.outputSet.contains(ssDate),
        s"Expected selective BHJ(date_dim) joined BEFORE unfiltered BHJ(store), got:\n$optimized")
      assert(!factSideOfStore.outputSet.contains(ssCdemo),
        s"Expected selective BHJ(cd) joined BEFORE unfiltered BHJ(store), got:\n$optimized")
    }
  }

  test("DPHyp schedules selective promotion BHJ below customer SHJ when filtered fact shrinks (q61)") {
    // Models TPC-DS q61 at 1TB with size-only stats:
    // After store_sales (112 GiB) joins date_dim, store, and item, the 4-table filtered fact
    // subtree shrinks below bcastLimit (~28.6 MB < 30 MB) — smaller than single-leaf customer
    // (141.5 MiB). estimateSizeOnlyJoinStats must recognize customer as the single-leaf medium
    // dimension rather than flipping roles and treating the filtered fact subtree as a composite
    // dimension probing customer; otherwise promotion (17.7 KiB, sel=0.5) gets deferred ABOVE
    // SHJ(customer), doubling the shuffled rows!
    withCascadesEnabled {
      val ssDate = $"ss_sold_date_sk".int
      val ssStore = $"ss_store_sk".int
      val ssPromo = $"ss_promo_sk".int
      val ssCust = $"ss_customer_sk".int
      val ssItem = $"ss_item_sk".int
      val ssPrice = $"ss_ext_sales_price".long

      val dSk = $"d_date_sk".int
      val dYear = $"d_year".int
      val dMoy = $"d_moy".int
      val sSk = $"s_store_sk".int
      val sGmt = $"s_gmt_offset".int
      val pSk = $"p_promo_sk".int
      val pDmail = $"p_channel_dmail".string
      val pEmail = $"p_channel_email".string
      val pTv = $"p_channel_tv".string
      val iSk = $"i_item_sk".int
      val iCat = $"i_category".string
      val cSk = $"c_customer_sk".int
      val cAddr = $"c_current_addr_sk".int
      val caSk = $"ca_address_sk".int
      val caGmt = $"ca_gmt_offset".int

      val ss = SizeOnlyLeaf(
        Seq(ssDate, ssStore, ssPromo, ssCust, ssItem, ssPrice),
        112L * 1024 * 1024 * 1024)
      val d = Project(Seq(dSk),
        Filter(dYear === 1998 && dMoy === 11,
          SizeOnlyLeaf(Seq(dSk, dYear, dMoy), 388L * 1024)))
      val s = Project(Seq(sSk),
        Filter(sGmt === -5, SizeOnlyLeaf(Seq(sSk, sGmt), 21L * 1024)))
      val p = Project(Seq(pSk),
        Filter(pDmail === "Y" || pEmail === "Y" || pTv === "Y",
          SizeOnlyLeaf(Seq(pSk, pDmail, pEmail, pTv), 18L * 1024)))
      val i = Project(Seq(iSk),
        Filter(iCat === "Jewelry", SizeOnlyLeaf(Seq(iSk, iCat), 9L * 1024 * 1024)))
      val c = SizeOnlyLeaf(Seq(cSk, cAddr), 141L * 1024 * 1024)
      val ca = Project(Seq(caSk),
        Filter(caGmt === -5, SizeOnlyLeaf(Seq(caSk, caGmt), 15L * 1024 * 1024)))

      val q61Plan = Project(
        Seq(ssPrice),
        ss.join(s, Inner, Some(ssStore === sSk))
          .join(p, Inner, Some(ssPromo === pSk))
          .join(d, Inner, Some(ssDate === dSk))
          .join(c, Inner, Some(ssCust === cSk))
          .join(ca, Inner, Some(caSk === cAddr))
          .join(i, Inner, Some(ssItem === iSk)))

      val reordered = CascadesLogicalOptimizer.apply(q61Plan)

      // Locate the join that brings in customer (cSk); promotion (pSk), date_dim (dSk),
      // store (sSk), and item (iSk) must ALL already be joined on the fact side BEFORE customer!
      val custJoin = reordered.collectFirst {
        case j @ Join(l, r, Inner, _, _)
            if (l.outputSet.contains(cSk) && r.outputSet.contains(ssCust)) ||
               (r.outputSet.contains(cSk) && l.outputSet.contains(ssCust)) => j
      }
      assert(custJoin.isDefined, s"Expected join with customer:\n$reordered")
      val factSideOfCust = if (custJoin.get.left.outputSet.contains(ssCust)) {
        custJoin.get.left
      } else {
        custJoin.get.right
      }
      val factSideAttrs = factSideOfCust.collect {
        case l: SizeOnlyLeaf => l.output
      }.flatten.toSet
      assert(factSideAttrs.contains(pSk),
        s"Expected selective BHJ(promotion) BELOW SHJ(customer), got:\n$reordered")
      assert(factSideAttrs.contains(dSk),
        s"Expected selective BHJ(date_dim) BELOW SHJ(customer), got:\n$reordered")
      assert(factSideAttrs.contains(sSk),
        s"Expected selective BHJ(store) BELOW SHJ(customer), got:\n$reordered")
      assert(factSideAttrs.contains(iSk),
        s"Expected selective BHJ(item) BELOW SHJ(customer), got:\n$reordered")
    }
  }

  test("size-only margin still defers unfiltered item when the written order is illegal") {
    // A huge margin must not put the written order back. Joining unfiltered item before
    // the birth-month filter is rejected by the deferral rule, so its written cost is
    // infinite and the reordered plan is kept.
    withCascadesEnabled {
      withSQLConf(SQLConf.CASCADES_SIZE_ONLY_REORDER_MARGIN.key -> "1000") {
        val csItem = $"cs_item_sk".int
        val csCustomer = $"cs_bill_customer_sk".int
        val iSk = $"i_item_sk".int
        val cSk = $"c_customer_sk".int
        val cMonth = $"c_birth_month".int
        val cs = SizeOnlyLeaf(Seq(csItem, csCustomer), 296L * 1024 * 1024 * 1024)
        val item = SizeOnlyLeaf(Seq(iSk), 138L * 1024 * 1024)
        val customer = Filter(
          cMonth.in(1, 6, 8, 9, 12, 2),
          SizeOnlyLeaf(Seq(cSk, cMonth), 1800L * 1024 * 1024))
        val written = cs.join(item, Inner, Some(csItem === iSk))
          .join(customer, Inner, Some(csCustomer === cSk))
        val optimized = CascadesLogicalOptimizer.apply(written)
        val top = optimized.collectFirst { case j: Join => j }
        assert(top.isDefined, s"Expected a join:\n$optimized")
        val itemIsOuter = top.get.left.outputSet.contains(iSk) ||
          top.get.right.outputSet.contains(iSk)
        val customerInside = optimized.exists {
          case j: Join =>
            val attrs = j.outputSet
            attrs.contains(iSk) && attrs.contains(cSk) && attrs.contains(csItem)
          case _ => false
        }
        assert(itemIsOuter && customerInside,
          s"Expected unfiltered item deferred past customer even with a large margin:\n$optimized")
      }
    }
  }

  test("size-only margin keeps a written order whose estimated saving is small") {
    withCascadesEnabled {
      withSQLConf(SQLConf.CASCADES_SIZE_ONLY_REORDER_MARGIN.key -> "1000") {
        val fKeyA = $"f_a".int
        val fKeyB = $"f_b".int
        val aKey = $"a_id".int
        val bKey = $"b_id".int
        val fact = SizeOnlyLeaf(Seq(fKeyA, fKeyB), 20L * 1024 * 1024 * 1024)
        val dimA = Filter(
          $"a_flag".int === 1, SizeOnlyLeaf(Seq(aKey, $"a_flag".int), 30L * 1024 * 1024))
        val dimB = Filter(
          $"b_flag".int === 1, SizeOnlyLeaf(Seq(bKey, $"b_flag".int), 40L * 1024 * 1024))
        val written = fact.join(dimA, Inner, Some(fKeyA === aKey))
          .join(dimB, Inner, Some(fKeyB === bKey))
        val optimized = CascadesLogicalOptimizer.apply(written)
        val top = optimized.collectFirst { case j: Join => j }.get
        val bIsLeafSide =
          (!top.left.exists(_.isInstanceOf[Join]) && top.left.outputSet.contains(bKey)) ||
            (!top.right.exists(_.isInstanceOf[Join]) && top.right.outputSet.contains(bKey))
        assert(bIsLeafSide,
          s"Expected the written order to keep the similar dimension B outermost:\n$optimized")
      }
    }
  }

  test("row counts without distinct counts still defer an unfiltered dimension") {
    withCascadesEnabled {
      val csItem = $"cs_item_sk".int
      val csCustomer = $"cs_bill_customer_sk".int
      val iSk = $"i_item_sk".int
      val cSk = $"c_customer_sk".int
      val cMonth = $"c_birth_month".int
      val cs = StatsTestPlan(
        Seq(csItem, csCustomer), rowCount = 1400000000L, AttributeMap.empty,
        Some(296L * 1024 * 1024 * 1024))
      val item = StatsTestPlan(
        Seq(iSk), rowCount = 300000L, AttributeMap.empty, Some(138L * 1024 * 1024))
      val customer = Filter(
        cMonth.in(1, 6, 8, 9, 12, 2),
        StatsTestPlan(
          Seq(cSk, cMonth), rowCount = 12000000L, AttributeMap.empty,
          Some(1800L * 1024 * 1024)))
      val written = cs.join(item, Inner, Some(csItem === iSk))
        .join(customer, Inner, Some(csCustomer === cSk))
      val optimized = CascadesLogicalOptimizer.apply(written)
      val top = optimized.collectFirst { case j: Join => j }
      assert(top.isDefined, s"Expected a join:\n$optimized")
      val itemOnTop = top.get.left.outputSet.contains(iSk) || top.get.right.outputSet.contains(iSk)
      assert(itemOnTop,
        s"Row counts without NDV must not fall through to a cartesian join reorder:\n$optimized")
    }
  }
}
