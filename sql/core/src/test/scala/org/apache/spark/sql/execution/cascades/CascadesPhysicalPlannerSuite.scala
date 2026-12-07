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

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * End-to-end SQL execution and physical plan quality tests for the Spark Cascades-based Optimizer
 * (inspired by Apache Doris Nereids & StarRocks Cascades CBO).
 */
class CascadesPhysicalPlannerSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  private def withCascadesSQLConf(extra: (String, String)*)(f: => Unit): Unit = {
    val base = Seq(
      SQLConf.CBO_ENABLED.key -> "true",
      SQLConf.JOIN_REORDER_ENABLED.key -> "true",
      SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")
    withSQLConf((base ++ extra): _*) {
      f
    }
  }

  private def checkSameResultAsBaseline(query: String, extraConf: (String, String)*): Unit = {
    val baseline = withSQLConf(
      (Seq(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.JOIN_REORDER_ENABLED.key -> "true",
        SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") ++ extraConf): _*) {
      sql(query).collect()
    }
    withCascadesSQLConf(extraConf: _*) {
      checkAnswer(sql(query), baseline)
    }
  }

  test("End-to-end result equivalence across inner, outer, semi, anti, and aggregate queries") {
    withTable("fact", "dim_a", "dim_b", "dim_c") {
      (1 to 500).map(i => (i % 10, i % 25, i % 5, i.toLong * 10L))
        .toDF("a_id", "b_id", "c_id", "amount")
        .write.saveAsTable("fact")
      (0 until 10).map(i => (i, s"region_${i % 3}"))
        .toDF("id", "region")
        .write.saveAsTable("dim_a")
      (0 until 25).map(i => (i, s"cat_${i % 4}"))
        .toDF("id", "category")
        .write.saveAsTable("dim_b")
      (0 until 5).map(i => (i, s"tier_$i"))
        .toDF("id", "tier")
        .write.saveAsTable("dim_c")

      Seq("fact", "dim_a", "dim_b", "dim_c").foreach { t =>
        sql(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR ALL COLUMNS")
      }

      // 1. Multi-way inner join
      checkSameResultAsBaseline(
        """SELECT f.amount, a.region, b.category, c.tier
          |FROM fact f
          |JOIN dim_a a ON f.a_id = a.id
          |JOIN dim_b b ON f.b_id = b.id
          |JOIN dim_c c ON f.c_id = c.id
          |""".stripMargin)

      // 2. Inner + LeftOuter join
      checkSameResultAsBaseline(
        """SELECT f.amount, a.region, b.category
          |FROM fact f
          |JOIN dim_a a ON f.a_id = a.id
          |LEFT OUTER JOIN dim_b b ON f.b_id = b.id AND b.id < 10
          |""".stripMargin)

      // 3. RightOuter join
      checkSameResultAsBaseline(
        """SELECT f.amount, b.category
          |FROM (SELECT * FROM fact WHERE a_id < 5) f
          |RIGHT OUTER JOIN dim_b b ON f.b_id = b.id
          |""".stripMargin)

      // 4. LeftSemi & LeftAnti joins
      checkSameResultAsBaseline(
        """SELECT f.a_id, f.amount
          |FROM fact f
          |LEFT SEMI JOIN dim_a a ON f.a_id = a.id AND a.region = 'region_0'
          |""".stripMargin)

      checkSameResultAsBaseline(
        """SELECT f.a_id, f.amount
          |FROM fact f
          |LEFT ANTI JOIN dim_c c ON f.c_id = c.id AND c.id < 2
          |""".stripMargin)

      // 5. Eager aggregation over join (SUM, COUNT, MIN, MAX)
      checkSameResultAsBaseline(
        """SELECT a.region, SUM(f.amount), COUNT(f.amount), MIN(f.amount), MAX(f.amount)
          |FROM fact f
          |JOIN dim_a a ON f.a_id = a.id
          |GROUP BY a.region
          |""".stripMargin)

      // 6. Global aggregate with empty result (verifies COALESCE(SUM, 0L) for COUNT)
      checkSameResultAsBaseline(
        """SELECT COUNT(f.amount), SUM(f.amount)
          |FROM fact f
          |JOIN dim_a a ON f.a_id = a.id
          |WHERE a.id = -999
          |""".stripMargin)

      // 7. ORDER BY + LIMIT (TakeOrderedAndProjectExec integration)
      checkSameResultAsBaseline(
        """SELECT a.region, SUM(f.amount) AS total
          |FROM fact f
          |JOIN dim_a a ON f.a_id = a.id
          |GROUP BY a.region
          |ORDER BY total DESC
          |LIMIT 2
          |""".stripMargin)
    }
  }

  test("Cascades physical planner picks cost-based BHJ above rigid threshold") {
    withTable("big_probe", "medium_build") {
      // Create a large probe table and a build table slightly above autoBroadcastJoinThreshold
      (1 to 5000).map(i => (i % 100, s"payload_${i}_" + ("x" * 100)))
        .toDF("k", "payload")
        .write.saveAsTable("big_probe")
      (0 until 100).map(i => (i, s"dim_$i"))
        .toDF("k", "label")
        .write.saveAsTable("medium_build")

      sql("ANALYZE TABLE big_probe COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE medium_build COMPUTE STATISTICS FOR ALL COLUMNS")

      val buildBytes = spark.table("medium_build").queryExecution.optimizedPlan.stats.sizeInBytes
      // Set autoBroadcastJoinThreshold to 70% of medium_build size:
      // - Legacy Spark JoinSelection refuses to broadcast and falls back to SortMergeJoin
      //   (shuffling + sorting BOTH big_probe and medium_build!).
      // - Cascades (with maxBroadcastFactor=2.0) compares Broadcast(medium_build) cost vs
      //   2x Shuffle + 2x Sort + SMJ cost and chooses BroadcastHashJoinExec!
      val tightThreshold = math.max(1L, (buildBytes.toDouble * 0.7).toLong)
      val query = "SELECT p.k, m.label FROM big_probe p JOIN medium_build m ON p.k = m.k"

      val legacyPlan = withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> tightThreshold.toString) {
        sql(query).queryExecution.executedPlan
      }
      assert(legacyPlan.collect { case _: SortMergeJoinExec => 1 }.nonEmpty,
        s"Expected legacy Spark planner to pick SortMergeJoinExec:\n$legacyPlan")

      withCascadesSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> tightThreshold.toString,
        SQLConf.CASCADES_MAX_BROADCAST_FACTOR.key -> "2.0") {
        val df = sql(query)
        val cascadesPlan = df.queryExecution.executedPlan
        assert(cascadesPlan.collect { case _: BroadcastHashJoinExec => 1 }.nonEmpty,
          s"Expected Cascades planner to pick BroadcastHashJoinExec:\n$cascadesPlan")
        checkSameResultAsBaseline(
          query,
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> tightThreshold.toString)
      }
    }
  }

  test("Cascades respects explicit user JoinHints (MERGE / BROADCAST)") {
    withTable("hint_left", "hint_right") {
      (1 to 100).map(i => (i, i * 2)).toDF("k", "v").write.saveAsTable("hint_left")
      (1 to 10).map(i => (i, i * 3)).toDF("k", "v").write.saveAsTable("hint_right")
      sql("ANALYZE TABLE hint_left COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE hint_right COMPUTE STATISTICS FOR ALL COLUMNS")

      withCascadesSQLConf() {
        val mergePlan = sql(
          "SELECT /*+ MERGE(l, r) */ l.k, r.v FROM hint_left l JOIN hint_right r ON l.k = r.k")
          .queryExecution.executedPlan
        assert(mergePlan.collect { case _: SortMergeJoinExec => 1 }.nonEmpty,
          s"Expected MERGE hint to force SortMergeJoinExec:\n$mergePlan")
      }
    }
  }

  test("StarRocks-style multi-column hash key alignment eliminates redundant shuffle") {
    withTable("bucket_t1", "bucket_t2") {
      // Bucket both tables on (b, a) - reverse order from SQL JOIN predicate (a = a AND b = b)!
      (1 to 200).map(i => (i % 10, i % 20, i)).toDF("a", "b", "v1")
        .write.bucketBy(4, "b", "a").sortBy("b", "a").saveAsTable("bucket_t1")
      (1 to 200).map(i => (i % 10, i % 20, i)).toDF("a", "b", "v2")
        .write.bucketBy(4, "b", "a").sortBy("b", "a").saveAsTable("bucket_t2")

      sql("ANALYZE TABLE bucket_t1 COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE bucket_t2 COMPUTE STATISTICS FOR ALL COLUMNS")

      val query =
        """SELECT t1.a, t1.b, t1.v1, t2.v2
          |FROM bucket_t1 t1
          |JOIN bucket_t2 t2 ON t1.a = t2.a AND t1.b = t2.b
          |""".stripMargin

      withCascadesSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        val df = sql(query)
        val execPlan = df.queryExecution.executedPlan
        val shuffles = execPlan.collect { case s: ShuffleExchangeExec => s }
        assert(shuffles.isEmpty,
          s"Expected 0 shuffles via Cascades multi-column hash key alignment, got:\n$execPlan")
        checkSameResultAsBaseline(query, SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")
      }
    }
  }

  test("Cascades Eager Aggregation pushes partial aggregate below join in real SQL query") {
    withTable("big_fact", "small_dim") {
      // 2000 fact rows with only 5 distinct dim_id values!
      (1 to 2000).map(i => (i % 5, i.toLong)).toDF("dim_id", "amount")
        .write.saveAsTable("big_fact")
      (0 until 5).map(i => (i, s"r_${i % 2}")).toDF("id", "region")
        .write.saveAsTable("small_dim")

      sql("ANALYZE TABLE big_fact COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE small_dim COMPUTE STATISTICS FOR ALL COLUMNS")

      val query =
        """SELECT d.region, SUM(f.amount), COUNT(f.amount)
          |FROM big_fact f
          |JOIN small_dim d ON f.dim_id = d.id
          |GROUP BY d.region
          |""".stripMargin

      // Disable broadcast so join+shuffle cost makes eager aggregation strongly preferred
      withCascadesSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.CASCADES_EAGER_AGGREGATE_ENABLED.key -> "true") {
        val df = sql(query)
        val optPlan = df.queryExecution.optimizedPlan
        val aggCount = optPlan.collect {
          case a: org.apache.spark.sql.catalyst.plans.logical.Aggregate => a
        }.size
        assert(aggCount == 2,
          s"Expected eager partial Aggregate pushed below Join (2 Aggregates total):\n$optPlan")
        checkSameResultAsBaseline(query, SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")
      }
    }
  }

  test("Cascades physical planner integrates cleanly with AQE enabled") {
    withTable("aqe_t1", "aqe_t2") {
      (1 to 300).map(i => (i % 15, i)).toDF("k", "v1").write.saveAsTable("aqe_t1")
      (0 until 15).map(i => (i, i * 10)).toDF("k", "v2").write.saveAsTable("aqe_t2")
      sql("ANALYZE TABLE aqe_t1 COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE aqe_t2 COMPUTE STATISTICS FOR ALL COLUMNS")

      val query =
        "SELECT a.k, SUM(a.v1 + b.v2) FROM aqe_t1 a JOIN aqe_t2 b ON a.k = b.k GROUP BY a.k"
      val expected = withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
        sql(query).collect()
      }
      withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.JOIN_REORDER_ENABLED.key -> "true",
        SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
        checkAnswer(sql(query), expected)
      }
    }
  }

  test("Cascades physical planner keeps BHJ for tiny dim over pre-partitioned agg (q2)") {
    // Models TPC-DS q2: left child is a HashAggregate already hash-partitioned on week_seq,
    // joining a tiny date_dim (~74 KiB) with 480 shuffle partitions. Cascades must NOT spawn
    // an extra 480-partition ShuffleExchange + SHJ on date_dim just because left is partitioned.
    withTable("q2_sales", "q2_date_dim") {
      (1 to 500).map(i => (i % 50, i.toDouble)).toDF("week_seq", "sales")
        .write.saveAsTable("q2_sales")
      (1 to 50).map(i => (i, 2000 + (i % 2))).toDF("d_week_seq", "d_year")
        .write.saveAsTable("q2_date_dim")
      sql("ANALYZE TABLE q2_sales COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE q2_date_dim COMPUTE STATISTICS FOR ALL COLUMNS")

      val query =
        """SELECT agg.week_seq, agg.tot_sales, d.d_year
          |FROM (SELECT week_seq, SUM(sales) tot_sales FROM q2_sales GROUP BY week_seq) agg
          |JOIN q2_date_dim d ON agg.week_seq = d.d_week_seq
          |WHERE d.d_year = 2001
          |""".stripMargin

      withCascadesSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "480",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false") {
        val execPlan = sql(query).queryExecution.executedPlan
        assert(execPlan.collect { case _: BroadcastHashJoinExec => 1 }.nonEmpty,
          s"Expected BroadcastHashJoinExec for tiny date_dim over pre-partitioned agg:\n$execPlan")
        assert(execPlan.collect { case _: ShuffledHashJoinExec => 1 }.isEmpty,
          s"Did not expect ShuffledHashJoinExec + extra 480-part shuffle:\n$execPlan")
        checkSameResultAsBaseline(query, SQLConf.SHUFFLE_PARTITIONS.key -> "480")
      }
    }
  }

  test("Cascades broadcasts a dimension above the 10MB cap when the other side is a fact") {
    withTable("fact_side", "dim_side") {
      (1 to 4000).map(i => (i % 50, s"payload-$i-" + ("x" * 40)))
        .toDF("k", "payload")
        .write.saveAsTable("fact_side")
      (0 until 50).map(i => (i, s"dim_$i"))
        .toDF("k", "label")
        .write.saveAsTable("dim_side")

      val query = "SELECT f.k, d.label FROM fact_side f JOIN dim_side d ON f.k = d.k"
      val legacyPlan = withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1") {
        sql(query).queryExecution.executedPlan
      }
      assert(legacyPlan.collect { case _: SortMergeJoinExec => 1 }.nonEmpty,
        s"Expected legacy planner to keep SortMergeJoinExec under a 1-byte threshold:\n$legacyPlan")

      withCascadesSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1",
        SQLConf.CASCADES_DIM_BROADCAST_THRESHOLD.key -> (64L * 1024 * 1024).toString,
        SQLConf.CASCADES_DIM_BROADCAST_MIN_FACT_RATIO.key -> "4") {
        val cascadesPlan = sql(query).queryExecution.executedPlan
        assert(cascadesPlan.collect { case _: BroadcastHashJoinExec => 1 }.nonEmpty,
          s"Expected BroadcastHashJoinExec of the dimension into the fact:\n$cascadesPlan")
        checkSameResultAsBaseline(query, SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1")
      }
    }
  }

  test("Cascades keeps sort-merge when the build side is too wide to broadcast") {
    // Models TPC-DS q31: customer_address is far above autoBroadcastJoinThreshold and under
    // 1/3 of the fact, so the old cost model hashed it. Sort-merge is faster, and it is what
    // Spark's JoinSelection picks while preferSortMergeJoin stays on.
    withTable("wide_fact", "wide_dim") {
      (1 to 4000).map(i => (i % 20, "p" * 400)).toDF("k", "payload")
        .write.saveAsTable("wide_fact")
      (0 until 200).map(i => (i % 20, "d" * 80)).toDF("k", "label")
        .write.saveAsTable("wide_dim")

      val query = "SELECT f.k, d.label FROM wide_fact f JOIN wide_dim d ON f.k = d.k"
      withCascadesSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1",
        SQLConf.CASCADES_DIM_BROADCAST_THRESHOLD.key -> "1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "true") {
        val plan = sql(query).queryExecution.executedPlan
        assert(plan.collect { case _: SortMergeJoinExec => 1 }.nonEmpty,
          s"Expected SortMergeJoinExec for a build side above the broadcast budget:\n$plan")
        assert(plan.collect { case _: ShuffledHashJoinExec => 1 }.isEmpty,
          s"Did not expect ShuffledHashJoinExec above the broadcast budget:\n$plan")
        checkSameResultAsBaseline(query, SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1")
      }

      withCascadesSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1",
        SQLConf.CASCADES_DIM_BROADCAST_THRESHOLD.key -> "1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false") {
        val plan = sql(query).queryExecution.executedPlan
        assert(plan.collect { case _: ShuffledHashJoinExec => 1 }.nonEmpty,
          s"Expected ShuffledHashJoinExec when preferSortMergeJoin is off:\n$plan")
      }
    }
  }
}
