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

package org.apache.spark.sql.execution.datasources.cadence

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.types.{IntegerType, StringType, StructType}
import org.apache.spark.unsafe.types.UTF8String

class CadenceStatsMergerSuite extends SparkFunSuite {

  private val schema = new StructType().add("id", IntegerType)

  private def statsOf(ids: Range): CadenceTableStats = {
    val acc = new CadenceColumnStatsAccumulator(schema, Array(0), lgK = 12)
    ids.foreach(i => acc.update(new GenericInternalRow(Array[Any](i))))
    CadenceTableStats(acc.rowsSeen, acc.result(), updatedAtMillis = 0L, lastWriteOp = "Append")
  }

  test("append merge sums row counts and unions NDV rather than summing it") {
    // Two batches with a deliberate 500-value overlap: 0-1999 and 1500-3499.
    val first = statsOf(0 until 2000)
    val second = statsOf(1500 until 3500)

    val merged = CadenceStatsMerger.merge(
      Some(first), second, CadenceWriteOp.Append, schema, lgK = 12)

    assert(merged.rowCount === first.rowCount + second.rowCount)
    // True distinct count is 3500. Summing the two per-batch NDVs (~2000 + ~2000 = ~4000) would
    // overcount by roughly the 500-value overlap; the union must not.
    val ndv = merged.columns("id").ndv
    assert(ndv > 3000 && ndv < 4000, s"expected NDV close to 3500 (union), got $ndv")
    assert(ndv < first.columns("id").ndv + second.columns("id").ndv - 200,
      s"union NDV ($ndv) should be meaningfully less than the naive sum of per-batch NDVs")

    assert(merged.columns("id").min.contains("0"))
    assert(merged.columns("id").max.contains("3499"))
  }

  test("full overwrite replaces stored statistics outright") {
    val old = statsOf(0 until 1000)
    val fresh = statsOf(5000 until 5010)

    val merged = CadenceStatsMerger.merge(
      Some(old), fresh, CadenceWriteOp.OverwriteTable, schema, lgK = 12)

    assert(merged.rowCount === fresh.rowCount)
    assert(merged.columns("id").min.contains("5000"))
    assert(merged.columns("id").max.contains("5009"))
  }

  test("append with no prior stats takes the new observation as-is") {
    val fresh = statsOf(0 until 10)
    val merged = CadenceStatsMerger.merge(None, fresh, CadenceWriteOp.Append, schema, lgK = 12)
    assert(merged === fresh)
  }
  test("combineAll over many observations equals the pairwise reduce") {
    val wide = new StructType().add("id", IntegerType).add("name", StringType)
    def obs(ids: Range, withName: Boolean = true): CadenceTableStats = {
      val acc = new CadenceColumnStatsAccumulator(wide, if (withName) Array(0, 1) else Array(0),
        lgK = 12)
      ids.foreach { i =>
        val name = if (i % 7 == 0) null else UTF8String.fromString(s"n${i % 300}")
        acc.update(new GenericInternalRow(Array[Any](i, name)))
      }
      CadenceTableStats(acc.rowsSeen, acc.result(), updatedAtMillis = ids.start.toLong,
        lastWriteOp = "Append")
    }
    // 40 overlapping task-sized observations, below the sketch's exact-mode limit, so the union
    // is exact and grouping cannot matter.
    val tasks = (0 until 40).map(k => obs((k * 50) until (k * 50 + 120)))
    val pairwise = tasks.reduce(CadenceStatsMerger.combineTables(_, _, wide, 12))
    val all = CadenceStatsMerger.combineAll(tasks, wide, 12)
    assert(all.rowCount === pairwise.rowCount)
    assert(all.updatedAtMillis === pairwise.updatedAtMillis)
    assert(all.columns.keySet === Set("id", "name"))
    Seq("id", "name").foreach { c =>
      val (a, p) = (all.columns(c), pairwise.columns(c))
      assert(a.copy(sketchBase64 = "") === p.copy(sketchBase64 = ""), c)
    }
    assert(all.columns("id").ndv === 2070L)
    assert(all.columns("id").min.contains("0"))
    assert(all.columns("id").max.contains("2069"))
    // Strings keep no min/max (as ANALYZE), but their NDV and null counts combine.
    assert(all.columns("name").min.isEmpty && all.columns("name").max.isEmpty)
    assert(all.columns("name").ndv === 300L)

    // A column one observation lacks is dropped, as in the pairwise reduce.
    val mixed = tasks.take(3) :+ obs(0 until 10, withName = false)
    assert(CadenceStatsMerger.combineAll(mixed, wide, 12).columns.keySet === Set("id"))

    // Estimation mode (far more distinct values than the sketch keeps): within sketch error.
    val big = (0 until 20).map(k => obs((k * 10000) until (k * 10000 + 15000)))
    val bigAll = CadenceStatsMerger.combineAll(big, wide, 12).columns("id").ndv
    val bigPair = big.reduce(CadenceStatsMerger.combineTables(_, _, wide, 12)).columns("id").ndv
    val exact = 19 * 10000 + 15000
    assert(math.abs(bigAll - exact) < exact * 0.05, s"$bigAll vs $exact")
    assert(math.abs(bigAll - bigPair) < exact * 0.02, s"$bigAll vs pairwise $bigPair")
  }
  test("column groups: tuple sketches union across observations, nulls skipped") {
    val schema = new StructType().add("a", IntegerType).add("b", StringType)
    val group = CadenceColumnGroup("a+b", Array(0, 1))
    def obs(rows: Seq[(Int, String)], withGroup: Boolean = true): CadenceTableStats = {
      val u = new CadenceGroupUpdater(schema, group, lgK = 12)
      rows.foreach { case (a, b) =>
        u.update(new GenericInternalRow(Array[Any](a, Option(b).map(UTF8String.fromString).orNull)))
      }
      CadenceTableStats(rows.size, Map.empty, 0L, "Append",
        columnGroups = if (withGroup) Map("a+b" -> u.result()) else Map.empty)
    }
    // (i % 5, "s" + i % 3) has 15 distinct pairs; a null b is not a pair.
    val t1 = obs((0 until 30).map(i => (i % 5, s"s${i % 3}")) :+ ((1, null)))
    assert(t1.columnGroups("a+b").ndv === 15L)
    // The same pairs again plus 4 new ones.
    val t2 = obs((0 until 30).map(i => (i % 5, s"s${i % 3}")) ++ (0 until 4).map(i => (9, s"x$i")))
    assert(CadenceStatsMerger.combineAll(Seq(t1, t2), schema, 12).columnGroups("a+b").ndv === 19L)
    assert(CadenceStatsMerger.combineTables(t1, t2, schema, 12).columnGroups("a+b").ndv === 19L)
    // Equal values encode identically whatever the row's other contents: one distinct pair.
    val same = obs(Seq((7, "abc"), (7, "abc")))
    assert(same.columnGroups("a+b").ndv === 1L)
    // A group one observation lacks is dropped.
    val noGroup = obs(Seq((1, "z")), withGroup = false)
    assert(CadenceStatsMerger.combineAll(Seq(t1, noGroup), schema, 12).columnGroups.isEmpty)
  }

  test("a task over its sketch budget shrinks its sketches instead of failing the write") {
    val wide = new StructType().add("a", IntegerType).add("b", IntegerType)
    val acc = new CadenceColumnStatsAccumulator(wide, Array(0, 1), lgK = 12)
    (0 until 50000).foreach(i => acc.update(new GenericInternalRow(Array[Any](i, i % 1000))))
    val task = CadenceWriteTaskStats(acc.rowsSeen, acc.result())
    def bytes(t: CadenceWriteTaskStats): Long = t.columns.values.map(_.sketchBase64.length).sum
    assert(bytes(task) > 16 * 1024)

    val fitted = CadenceStatsMerger.fitSketchBudget(task, 16 * 1024, lgK = 12)
    assert(bytes(fitted) <= 16 * 1024)
    // Everything but the sketches is unchanged, and the shrunken sketches still estimate NDV.
    assert(fitted.rowCount === task.rowCount)
    assert(fitted.columns("a").min === task.columns("a").min)
    assert(math.abs(fitted.columns("a").ndv - 50000) < 50000 * 0.25)
    assert(math.abs(fitted.columns("b").ndv - 1000) < 1000 * 0.25)
    // They union with full-size sketches from other tasks.
    val other = CadenceTableStats(task.rowCount, task.columns, 0L, "Append")
    val combined = CadenceStatsMerger.combineAll(
      Seq(CadenceTableStats(fitted.rowCount, fitted.columns, 0L, "Append"), other), wide, 12)
    assert(math.abs(combined.columns("a").ndv - 50000) < 50000 * 0.25)
    // Within budget: untouched.
    assert(CadenceStatsMerger.fitSketchBudget(task, Long.MaxValue, lgK = 12) eq task)
  }
}
