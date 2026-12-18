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
  PredicateHelper,
  SortOrder,
  Upper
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

  /** Join predicates from the root downward. Equal plans have the same sequence. */
  private def joinConditionOrder(plan: LogicalPlan): Seq[String] = {
    plan.collect { case j: Join =>
      j.condition.map(c => splitConjunctivePredicates(c).map(_.sql).sorted.mkString(" AND "))
        .getOrElse("") + " " + j.joinType.sql
    }
  }

  test("missing distinct counts keep Spark's written join order on q72") {
    // File sizes only, no row count and no distinct count. Spark's CBO does not reorder.
    // Cascades must keep catalog_sales JOIN inventory where the SQL wrote it.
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
      assert(joinConditionOrder(optimized) == joinConditionOrder(q72Join),
        s"Missing distinct counts must keep the written join order, got:\n$optimized")
    }
  }

  test("missing distinct counts keep the written q18 join order") {
    // Size-only stats. The foreign-key guess used to pull unfiltered item to the outside.
    // Spark keeps the written order, and Cascades now does too.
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
      assert(joinConditionOrder(optimized) == joinConditionOrder(q18Join),
        s"Missing distinct counts must keep the written join order, got:\n$optimized")
    }
  }

  test("missing distinct counts keep the written order when projection shrinks a dimension") {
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
      assert(joinConditionOrder(optimized) == joinConditionOrder(q18Join),
        s"Missing distinct counts must keep the written join order, got:\n$optimized")
    }
  }

  test("missing distinct counts keep the written q19 join order") {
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
      assert(joinConditionOrder(optimized) == joinConditionOrder(q19Join),
        s"Missing distinct counts must keep the written join order, got:\n$optimized")
    }
  }

  test("missing distinct counts keep the written q48 join order") {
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
      assert(joinConditionOrder(optimized) == joinConditionOrder(q48Plan),
        s"Missing distinct counts must keep the written join order, got:\n$optimized")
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
      assert(joinConditionOrder(optimized) == joinConditionOrder(q48Plan),
        s"Missing distinct counts must keep the written join order, got:\n$optimized")
    }
  }

  test("missing distinct counts keep the written q61 join order") {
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
      assert(joinConditionOrder(reordered) == joinConditionOrder(q61Plan),
        s"Missing distinct counts must keep the written join order, got:\n$reordered")
    }
  }

  test("missing distinct counts keep the written order even when a dimension is unfiltered") {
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

  test("row counts without distinct counts keep the written join order") {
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
      assert(joinConditionOrder(optimized) == joinConditionOrder(written),
        s"Row counts without distinct counts must keep the written order, got:\n$optimized")
    }
  }

  test("q24a address join stays last when the country predicate hides the distinct count") {
    // store_sales ⋈ store_returns ⋈ store ⋈ item ⋈ customer ⋈ customer_address.
    // Row counts exist. ca_zip = s_zip is a bare equality, but birth_country = upper(country)
    // is not, so the graph has no exact distinct counts. Address must stay the last join.
    withCascadesEnabled {
      val ssTicket = $"ss_ticket_number".long
      val ssItem = $"ss_item_sk".long
      val ssCustomer = $"ss_customer_sk".long
      val ssStore = $"ss_store_sk".long
      val ssNet = $"ss_net_paid".long
      val srTicket = $"sr_ticket_number".long
      val srItem = $"sr_item_sk".long
      val sSk = $"s_store_sk".long
      val sZip = $"s_zip".string
      val iSk = $"i_item_sk".long
      val cSk = $"c_customer_sk".long
      val cCountry = $"c_birth_country".string
      val caZip = $"ca_zip".string
      val caCountry = $"ca_country".string

      def leaf(attrs: Seq[Attribute], rows: Long, bytes: Long): LogicalPlan =
        StatsTestPlan(attrs, rows, AttributeMap.empty, Some(bytes))

      val sales = leaf(Seq(ssTicket, ssItem, ssCustomer, ssStore, ssNet), 2800000000L, 200L << 30)
      val returns = leaf(Seq(srTicket, srItem), 280000000L, 20L << 30)
      val store = leaf(Seq(sSk, sZip), 1000L, 1L << 20)
      val item = leaf(Seq(iSk), 300000L, 30L << 20)
      val customer = leaf(Seq(cSk, cCountry), 12000000L, 1500L << 20)
      val address = leaf(Seq(caZip, caCountry), 6000000L, 80L << 20)
      val written = sales
        .join(returns, Inner, Some(ssTicket === srTicket && ssItem === srItem))
        .join(store, Inner, Some(ssStore === sSk))
        .join(item, Inner, Some(ssItem === iSk))
        .join(customer, Inner, Some(ssCustomer === cSk))
        .join(address, Inner, Some(sZip === caZip && cCountry === Upper(caCountry)))
      val optimized = CascadesLogicalOptimizer.apply(written)
      assert(joinConditionOrder(optimized) == joinConditionOrder(written),
        s"q24a must keep address last when distinct counts are not exact, got:\n$optimized")
      val top = optimized.collectFirst { case j: Join => j }.get
      val addressIsLeaf =
        Seq(top.left, top.right).exists { side =>
          !side.exists(_.isInstanceOf[Join]) && side.outputSet.contains(caZip)
        }
            assert(addressIsLeaf, s"customer_address must remain the last join, got:\n$optimized")
    }
  }

  // =====================================================================
  // Sail-adapted feature tests. These exercise the EXACT-stats path (full
  // distinct counts present) — the configuration the thunder cluster runs —
  // so they fail if a feature is wired only into the size-only branch.
  // =====================================================================

  test("unanchored-join penalty is structural: fires on exact stats, gated by anchor only") {
    withCascadesEnabled {
      val fk = attr("f.k").withNullability(false)
      val fact = StatsTestPlan(outputList = Seq(fk), rowCount = 2000000L, size = Some(2000000L * 16L),
        attributeStats = AttributeMap(Seq(fk -> rangeColumnStat(2000000, 0))))
      val dims = (1 to 4).map { i =>
        val k = attr(s"d$i.k").withNullability(false)
        (StatsTestPlan(outputList = Seq(k), rowCount = 1000L, size = Some(8000L),
          attributeStats = AttributeMap(Seq(k -> rangeColumnStat(1000, 0)))), 1L << i)
      }
      def dp(p: LogicalPlan, mask: Long): DPHypPlan =
        DPHypPlan(mask, p, 0L, CascadesCost.Zero, AnyDistribution, AnyOrdering)
      val leaves: Seq[LogicalPlan] = Seq(dims(0)._1, dims(1)._1, dims(2)._1, dims(3)._1, fact)
      val edge = (0, HyperEdge(1L, 14L, Inner,
        Seq(attr("d1.k") === attr("d2.k")), isCommutative = true), false)

      // Default (factor 0.0): the guard is off.
      assert(DPHypJoinReorder.unanchoredJoinPenalty(
        dp(dims(0)._1, 1L), dp(dims(1)._1, 2L), 16L, leaves, Seq(edge), SQLConf.get) ==
        CascadesCost.Zero)

      withSQLConf(SQLConf.CASCADES_UNANCHORED_JOIN_PENALTY_FACTOR.key -> "8.0",
        SQLConf.CASCADES_UNANCHORED_JOIN_MIN_RELATIONS.key -> "4") {
        // Below the min-relation threshold: no penalty even though factor is 8.
        assert(DPHypJoinReorder.unanchoredJoinPenalty(
          dp(dims(0)._1, 1L), dp(dims(1)._1, 2L), 16L, leaves, Seq(edge), SQLConf.get).cpu == 0.0)
        // 4-relation unanchored join (all NDV present => EXACT stats): penalty fires.
        val chained: LogicalPlan = dims(1)._1
          .join(dims(2)._1, Inner, Some(attr("d2.k") === attr("d3.k")))
          .join(dims(3)._1, Inner, Some(attr("d3.k") === attr("d4.k")))
        val p4 = DPHypJoinReorder.unanchoredJoinPenalty(
          dp(dims(0)._1, 1L), dp(chained, 14L), 16L, leaves, Seq(edge), SQLConf.get)
        assert(p4.cpu > 0.0, "structural unanchored penalty must fire with NDV present")
        // A join that touches the anchor is never penalized.
        assert(DPHypJoinReorder.unanchoredJoinPenalty(
          dp(dims(0)._1, 1L), dp(fact, 16L), 16L, leaves, Seq(edge), SQLConf.get).cpu == 0.0)
      }
    }
  }

  test("cycle-consistent reduction shrinks cyclic subgraphs more than a chain (Sail adaptation)") {
    // Independent key columns per edge so the cycle closes a NEW domain (like TPC-DS cycles:
    // catalog_sales on cs_item_sk, inventory on inv_warehouse_sk, warehouse on w_warehouse_sk).
    val a1 = attr("a.k1").withNullability(false)
    val a3 = attr("a.k3").withNullability(false)
    val b1 = attr("b.k1").withNullability(false)
    val b2 = attr("b.k2").withNullability(false)
    val c2 = attr("c.k2").withNullability(false)
    val c3 = attr("c.k3").withNullability(false)
    def leaf(ks: Seq[Attribute]): StatsTestPlan =
      StatsTestPlan(
        outputList = ks,
        rowCount = 1000L,
        size = Some(8000L),
        attributeStats = AttributeMap(ks.map(k => k -> rangeColumnStat(100, 0))))
    val l0 = leaf(Seq(a1, a3)); val l1 = leaf(Seq(b1, b2)); val l2 = leaf(Seq(c2, c3))
    val e1 = HyperEdge(1L, 2L, Inner, Seq(a1 === b1), isCommutative = true)
    val e2 = HyperEdge(2L, 4L, Inner, Seq(b2 === c2), isCommutative = true)
    val e3 = HyperEdge(4L, 1L, Inner, Seq(c3 === a3), isCommutative = true)
    val fChain = DPHypJoinReorder.cycleReductionFactor(Seq(l0, l1, l2), Seq(e1, e2), 7L)
    val fTriangle = DPHypJoinReorder.cycleReductionFactor(Seq(l0, l1, l2), Seq(e1, e2, e3), 7L)
    assert(fChain.isFinite && fChain > 0.0 && fChain < 1.0, s"chain must reduce, got $fChain")
    assert(fTriangle.isFinite && fTriangle > 0.0 && fTriangle < 1.0,
      s"triangle must reduce, got $fTriangle")
    assert(fTriangle < fChain,
      s"closing the cycle must add its own domain reduction, chain=$fChain triangle=$fTriangle")
  }

  test("equi-domain NDV fill: missing key NDV is borrowed from a same-domain peer (Sail)") {
    val fk = attr("f.k").withNullability(false)
    val dk = attr("d.k").withNullability(false)
    val fact = StatsTestPlan(outputList = Seq(fk), rowCount = 1000000L, size = Some(16000000L),
      attributeStats = AttributeMap[ColumnStat](Seq.empty))
    val dim = StatsTestPlan(outputList = Seq(dk), rowCount = 1000L, size = Some(8000L),
      attributeStats = AttributeMap[ColumnStat](Seq.empty))
    def dp(p: LogicalPlan): DPHypPlan =
      DPHypPlan(1L, p, 0L, CascadesCost.Zero, AnyDistribution, AnyOrdering)
    val joinJ: Join = fact.join(dim, Inner, Some(fk === dk)).asInstanceOf[Join]
    val outStats = Statistics(sizeInBytes = BigInt(100000000L), rowCount = Some(BigInt(10000000L)))
    val without = DPHypJoinReorder.patchMissingKeyNdv(joinJ, outStats, dp(fact), dp(dim), Map.empty)
    assert(without == outStats, "no domain -> stats must be untouched")
    val withDomain = DPHypJoinReorder.patchMissingKeyNdv(
      joinJ, outStats, dp(fact), dp(dim), Map(fk.exprId -> 500.0, dk.exprId -> 500.0))
    assert(withDomain.rowCount.contains(BigInt(2000000L)),
      s"domain NDV must re-estimate 1e6*1e3/500, got ${withDomain.rowCount}")
  }

  test("theta non-selective pricing and residual selectivity apply to the cost model (Sail)") {
    val a = attr("t1.a").withNullability(false)
    val b = attr("t2.b").withNullability(false)
    val t1 = StatsTestPlan(outputList = Seq(a), rowCount = 1000L, size = Some(8000L),
      attributeStats = AttributeMap[ColumnStat](Seq.empty))
    val t2 = StatsTestPlan(outputList = Seq(b), rowCount = 2000L, size = Some(16000L),
      attributeStats = AttributeMap[ColumnStat](Seq.empty))
    val outStats = Statistics(sizeInBytes = BigInt(1000000L), rowCount = Some(BigInt(100000L)))

    val thetaJ: Join = t1.join(t2, Inner, Some(a > b)).asInstanceOf[Join]
    // Default (theta off): unchanged.
    assert(DPHypJoinReorder.applyConfigurableSelectivity(
      thetaJ, outStats, t1.stats, t2.stats, SQLConf.get) == outStats)
    withSQLConf(SQLConf.CASCADES_THETA_JOIN_NON_SELECTIVE.key -> "true") {
      val ns = DPHypJoinReorder.applyConfigurableSelectivity(
        thetaJ, outStats, t1.stats, t2.stats, SQLConf.get)
      assert(ns.rowCount.contains(BigInt(2000000L)),
        s"theta must price as non-selective l*r, got ${ns.rowCount}")
    }

    // Residual: equi join with a residual predicate shrinks by the configured factor.
    val equiJ: Join = t1.join(t2, Inner, Some(a === b && b > 10)).asInstanceOf[Join]
    withSQLConf(SQLConf.CASCADES_RESIDUAL_NON_EQUI_SELECTIVITY.key -> "0.8") {
      val rs = DPHypJoinReorder.applyConfigurableSelectivity(
        equiJ, outStats, t1.stats, t2.stats, SQLConf.get)
      assert(rs.rowCount.contains(BigInt((100000.0 * 0.8).toLong)),
        s"residual 0.8 must shrink output, got ${rs.rowCount}")
    }
  }

  test("scan-bound-star guard keeps the written order on a single-fact star (Sail adaptation)") {
    // Structural guard: a single large fact joined to tiny dims must NOT be reordered when
    // skipScanBoundReorder is on, because Spark's InjectRuntimeFilter sizes runtime Bloom
    // filters from planner estimates and reordering collapses them onto the big scan.
    val fk = attr("f.k").withNullability(false)
    val d1k = attr("d1.k").withNullability(false)
    val d2k = attr("d2.k").withNullability(false)
    def leaf(attrs: Seq[Attribute], rows: Long, bytes: Long): StatsTestPlan =
      StatsTestPlan(attrs, rows, AttributeMap(attrs.map(k => k -> rangeColumnStat(1000000, 0))), Some(bytes))
    val fact = leaf(Seq(fk), 2000000000L, 100L << 30)
    val d1 = leaf(Seq(d1k), 1000L, 1L << 20)
    val d2 = leaf(Seq(d2k), 1000L, 1L << 20)
    val written = fact.join(d1, Inner, Some(fk === d1k)).join(d2, Inner, Some(d1k === d2k))
    val leaves = Seq(fact, d1, d2)

    // Classification is structural: one big + two tiny -> star; refuses to fire otherwise.
    withCascadesEnabled {
      withSQLConf(SQLConf.CASCADES_SKIP_SCAN_BOUND_REORDER.key -> "true") {
        assert(CascadesLogicalOptimizer.isScanBoundStar(leaves),
          "1-fact + 2 tiny dims must be classified as scan-bound")
        val optimized = CascadesLogicalOptimizer.apply(written)
        assert(joinConditionOrder(optimized) == joinConditionOrder(written),
          s"single-fact star must keep the written order under the guard, got:\n$optimized")
      }
      // Two comparable relations must NOT be classified as scan-bound (multi-fact stays reorderable).
      val big2 = leaf(Seq(attr("g.k").withNullability(false)), 2000000000L, 80L << 30)
      assert(!CascadesLogicalOptimizer.isScanBoundStar(Seq(fact, big2, d1)),
        "two large relations must not be classified as scan-bound")
    }
  }

  test("runtime-filter benefit proxy prices selective bloom sources (precise guard)") {
    // A dim subtree with a selective Filter is a bloom-eligible source and contributes its
    // estimated row count; an unfiltered dim contributes none (Spark's InjectRuntimeFilter only
    // creates a bloom when the creation side has a selective predicate).
    val fk = attr("f.k").withNullability(false)
    val dk = attr("d.k").withNullability(false)
    def leaf(attrs: Seq[Attribute], rows: Long): LogicalPlan =
      StatsTestPlan(attrs, rows, AttributeMap(attrs.map(k => k -> rangeColumnStat(rows.toInt, 0))), Some(rows * 10))
    val fact: LogicalPlan = leaf(Seq(fk), 2000000000L)
    val dimFiltered: LogicalPlan = Filter(fk === dk, leaf(Seq(dk), 3000L))
    val dimNoFilter: LogicalPlan = leaf(Seq(dk), 3000L)
    val joinFiltered = fact.join(dimFiltered, Inner, Some(fk === dk))
    val joinNoFilter = fact.join(dimNoFilter, Inner, Some(fk === dk))
    val bf = CascadesLogicalOptimizer.runtimeFilterBenefit(joinFiltered)
    val bn = CascadesLogicalOptimizer.runtimeFilterBenefit(joinNoFilter)
    assert(bf >= 3000.0, s"selective dim must contribute benefit, got $bf")
    assert(bn == 0.0, s"unfiltered dim must contribute none, got $bn")
    // The big fact side (no filter) contributes nothing.
    assert(CascadesLogicalOptimizer.runtimeFilterBenefit(fact) == 0.0)
  }
}
