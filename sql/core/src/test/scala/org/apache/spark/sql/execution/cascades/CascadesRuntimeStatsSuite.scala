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
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualTo, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{
  Filter,
  GlobalLimit,
  LocalLimit,
  LocalRelation,
  Statistics
}
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.IntegerType

/**
 * Runtime statistics recorded from AQE stages and reused by Cascades on the next compile.
 */
class CascadesRuntimeStatsSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  private val cascadesOn: Seq[(String, String)] = Seq(
    SQLConf.CBO_ENABLED.key -> "true",
    SQLConf.JOIN_REORDER_ENABLED.key -> "true",
    SQLConf.CASCADES_OPTIMIZER_ENABLED.key -> "true",
    SQLConf.CASCADES_RUNTIME_STATS_ENABLED.key -> "true",
    SQLConf.CASCADES_PARQUET_FOOTER_STATS_ENABLED.key -> "false",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "65536",
    SQLConf.CASCADES_MAX_BROADCAST_FACTOR.key -> "1",
    SQLConf.CASCADES_DIM_BROADCAST_THRESHOLD.key -> "65536",
    SQLConf.PARQUET_COMPRESSION.key -> "uncompressed"
  )

  private def payload(id: Int): String = {
    val random = new scala.util.Random(id)
    random.alphanumeric.take(12000).mkString
  }

  test("signature ignores expression ids and LIMIT plans are not stored") {
    withSQLConf(cascadesOn: _*) {
      CascadesRuntimeStats.clear()
      val first = AttributeReference("id", IntegerType)()
      val second = AttributeReference("id", IntegerType)()
      val plan1 = Filter(EqualTo(first, Literal(1)), LocalRelation(first))
      val plan2 = Filter(EqualTo(second, Literal(1)), LocalRelation(second))
      assert(CascadesRuntimeStats.signatureOf(plan1) === CascadesRuntimeStats.signatureOf(plan2))

      CascadesRuntimeStats.record(plan1, Statistics(sizeInBytes = 40, rowCount = Some(3)))
      CascadesRuntimeStats.applyObserved(plan2)
      assert(plan2.stats.rowCount.contains(3))
      assert(plan2.stats.isRuntime)
      assert(plan2.stats.sizeInBytes === 40)

      val limited = GlobalLimit(Literal(1), LocalLimit(Literal(1), plan1))
      val before = CascadesRuntimeStats.numEntries
      CascadesRuntimeStats.record(limited, Statistics(sizeInBytes = 8, rowCount = Some(1)))
      assert(CascadesRuntimeStats.numEntries === before)
      // The unlimited filter still reports the recorded cardinality, not the LIMIT.
      assert(plan2.stats.rowCount.contains(3))

      // A rebuilt node has no tag. The next compile still resolves the shape from the store.
      val rebuilt = Filter(
        EqualTo(AttributeReference("id", IntegerType)(), Literal(1)),
        LocalRelation(AttributeReference("id", IntegerType)()))
      assert(rebuilt.getTagValue(
        org.apache.spark.sql.catalyst.optimizer.cascades.CascadesObservedStats.TAG).isEmpty)
      assert(rebuilt.stats.rowCount.contains(3))
      assert(rebuilt.stats.isRuntime)
      assert(rebuilt.stats.sizeInBytes === 40)
    }
  }

  test("Cascades broadcasts a filtered build side after its stage stats were observed") {
    val dimPayload = payload(7)
    val expected = (0 until 300).filter(_ % 40 == 7).map { id =>
      org.apache.spark.sql.Row(payload(id), dimPayload)
    }
    withTable("rt_fact", "rt_dim") {
      withSQLConf(cascadesOn: _*) {
        CascadesRuntimeStats.clear()
        // Both sides are large on disk. The dimension filter matches one row, which file-size
        // estimation cannot see until a previous stage recorded it.
        (0 until 300).map(id => (id % 40, payload(id))).toDF("k", "payload")
          .write.mode("overwrite").saveAsTable("rt_fact")
        (0 until 300).map(id => (id, id % 40, payload(id))).toDF("id", "k", "payload")
          .write.mode("overwrite").saveAsTable("rt_dim")

        val query =
          """
            |SELECT f.payload, d.payload
            |FROM rt_fact f
            |JOIN rt_dim d
            |ON f.k = d.k
            |WHERE d.id = 7
          """.stripMargin

        val first = sql(query)
        val firstPlan = first.queryExecution.sparkPlan
        assert(
          !firstPlan.exists(_.isInstanceOf[BroadcastHashJoinExec]),
          s"First compile should not broadcast without observed stats:\n$firstPlan")

        checkAnswer(first, expected)
        assert(CascadesRuntimeStats.numEntries > 0)

        val second = sql(query)
        val secondPlan = second.queryExecution.sparkPlan
        val runtimeFilters = second.queryExecution.optimizedPlan.collect {
          case filter: Filter if filter.stats.isRuntime => filter.stats.rowCount
        }
        assert(
          runtimeFilters.exists(_.contains(1)),
          s"Observed filter cardinality was not applied. " +
            s"entries=${CascadesRuntimeStats.numEntries} plan:\n" +
            second.queryExecution.optimizedPlan)
        assert(
          secondPlan.exists(_.isInstanceOf[BroadcastHashJoinExec]),
          s"Second compile should broadcast the observed one-row build side:\n$secondPlan")
        checkAnswer(second, expected)
      }

      // Same tables, feature off: the large file is not a broadcast candidate.
      CascadesRuntimeStats.clear()
      withSQLConf(cascadesOn.filterNot(_._1 == SQLConf.CASCADES_RUNTIME_STATS_ENABLED.key) ++
          Seq(SQLConf.CASCADES_RUNTIME_STATS_ENABLED.key -> "false"): _*) {
        val plan = sql(
          """
            |SELECT f.payload, d.payload
            |FROM rt_fact f
            |JOIN rt_dim d
            |ON f.k = d.k
            |WHERE d.id = 7
          """.stripMargin).queryExecution.sparkPlan
        assert(
          !plan.exists(_.isInstanceOf[BroadcastHashJoinExec]),
          s"Disabling runtime stats should keep the file-size plan:\n$plan")
      }
    }
  }

  test("runtime stats written to a directory are used by the next driver") {
    val dir = java.nio.file.Files.createTempDirectory("cascades-rt-stats")
    try {
      withSQLConf(cascadesOn ++ Seq(
        SQLConf.CASCADES_RUNTIME_STATS_PATH.key -> dir.toUri.toString): _*) {
        CascadesRuntimeStats.clear()
        val id = AttributeReference("id", IntegerType)()
        val plan = Filter(EqualTo(id, Literal(1)), LocalRelation(id))
        CascadesRuntimeStats.record(plan, Statistics(sizeInBytes = 40, rowCount = Some(3)))
        CascadesRuntimeStats.flush()
        CascadesRuntimeStats.clear()

        val reloaded = Filter(
          EqualTo(AttributeReference("id", IntegerType)(), Literal(1)),
          LocalRelation(AttributeReference("id", IntegerType)()))
        assert(reloaded.stats.rowCount.contains(3))
        assert(reloaded.stats.isRuntime)
        assert(reloaded.stats.sizeInBytes === 40)
        val files = dir.toFile.listFiles().filter(_.getName.endsWith(".json"))
        assert(files.nonEmpty, s"No stats file written under $dir")
      }
    } finally {
      val files = dir.toFile.listFiles()
      if (files != null) {
        files.foreach(_.delete())
      }
      dir.toFile.delete()
    }
  }
}
