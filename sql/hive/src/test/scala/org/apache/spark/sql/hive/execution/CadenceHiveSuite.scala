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

package org.apache.spark.sql.hive.execution

import java.io.File

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogStatistics
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SQLTestUtils

/**
 * Cadence on Hive serde tables, which write through `InsertIntoHiveTable`: a staging directory,
 * then `loadTable`/`loadPartition`, then `CommandUtils.updateTableStats`. TEXTFILE keeps these
 * writes off the `convertMetastoreParquet/Orc` path, which would turn them into datasource writes.
 */
class CadenceHiveSuite extends QueryTest with SQLTestUtils with TestHiveSingleton {

  private def stats(table: String): Option[CatalogStatistics] =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).stats

  private def rowCount(table: String): Option[BigInt] = stats(table).flatMap(_.rowCount)

  private def withCadence(body: File => Unit): Unit = {
    withTempDir { dir =>
      withSQLConf(
          SQLConf.CADENCE_STATS_ENABLED.key -> "true",
          SQLConf.CADENCE_STATS_STORE_ROOT.key -> dir.getAbsolutePath) {
        body(dir)
      }
    }
  }

  test("Hive table: appends merge, full overwrite replaces, size is measured") {
    withCadence { _ =>
      withTable("cadence_h") {
        sql("CREATE TABLE cadence_h (id INT, s STRING) STORED AS TEXTFILE")
        sql("INSERT INTO cadence_h SELECT id, cast(id as string) FROM range(100)")
        assert(rowCount("cadence_h").contains(BigInt(100)))
        sql("INSERT INTO cadence_h SELECT id, cast(id as string) FROM range(25)")
        assert(rowCount("cadence_h").contains(BigInt(125)))
        assert(stats("cadence_h").get.colStats("id").avgLen.contains(4L))

        val size = stats("cadence_h").get.sizeInBytes
        sql("ANALYZE TABLE cadence_h COMPUTE STATISTICS NOSCAN")
        assert(stats("cadence_h").get.sizeInBytes == size)

        sql("INSERT OVERWRITE TABLE cadence_h SELECT id, 'a' FROM range(4)")
        assert(rowCount("cadence_h").contains(BigInt(4)))
      }
    }
  }

  test("Hive partitioned table: static-partition appends merge, partition overwrite drops") {
    withCadence { dir =>
      withTable("cadence_hp") {
        sql("CREATE TABLE cadence_hp (id INT) PARTITIONED BY (p INT) STORED AS TEXTFILE")
        sql("INSERT INTO cadence_hp PARTITION (p = 1) SELECT id FROM range(30)")
        sql("INSERT INTO cadence_hp PARTITION (p = 2) SELECT id FROM range(12)")
        assert(rowCount("cadence_hp").contains(BigInt(42)))
        // Static partition values never reach the Hive writer; they are passed in separately.
        val p = stats("cadence_hp").get.colStats("p")
        assert(p.distinctCount.contains(BigInt(2)) && p.nullCount.contains(BigInt(0)))
        assert(p.min.contains("1") && p.max.contains("2"))

        sql("INSERT OVERWRITE TABLE cadence_hp PARTITION (p = 1) SELECT id FROM range(3)")
        assert(!new File(dir, "default/cadence_hp/stats.json").exists())
        sql("INSERT INTO cadence_hp PARTITION (p = 3) SELECT id FROM range(5)")
        assert(!rowCount("cadence_hp").contains(BigInt(47)))
      }
    }
  }

  test("Hive partitioned table: dynamic partition columns match ANALYZE") {
    withCadence { _ =>
      withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
        withTable("cadence_hd") {
          sql("CREATE TABLE cadence_hd (id INT) PARTITIONED BY (d INT, s STRING) " +
            "STORED AS TEXTFILE")
          sql("INSERT INTO cadence_hd PARTITION (d, s) SELECT id, cast(id % 3 as int), " +
            "repeat('v', cast(id % 2 + 1 as int)) FROM range(60)")
          sql("INSERT INTO cadence_hd PARTITION (d = 9, s) SELECT id, 'tail' FROM range(6)")
          assert(rowCount("cadence_hd").contains(BigInt(66)))
          val cadence = stats("cadence_hd").get.colStats
          sql("ANALYZE TABLE cadence_hd COMPUTE STATISTICS FOR ALL COLUMNS")
          val analyzed = stats("cadence_hd").get.colStats
          for (c <- Seq("id", "d", "s")) {
            val exact = sql(s"SELECT count(DISTINCT $c) FROM cadence_hd").head().getLong(0)
            assert(cadence(c).distinctCount.contains(BigInt(exact)), s"ndv of $c")
            assert(cadence(c).nullCount == analyzed(c).nullCount, s"nullCount of $c")
            assert(cadence(c).min == analyzed(c).min, s"min of $c")
            assert(cadence(c).max == analyzed(c).max, s"max of $c")
            assert(cadence(c).avgLen == analyzed(c).avgLen, s"avgLen of $c")
            assert(cadence(c).maxLen == analyzed(c).maxLen, s"maxLen of $c")
          }
        }
      }
    }
  }
  test("Hive metastore: column-group NDV round-trips through table properties") {
    withCadence { _ =>
      withTable("cadence_hg") {
        sql("CREATE TABLE cadence_hg (a INT, b INT) STORED AS TEXTFILE")
        withSQLConf(SQLConf.CADENCE_STATS_COLUMN_GROUPS.key -> "a+b") {
          sql("INSERT INTO cadence_hg SELECT cast(id % 4 as int), cast(id % 6 as int) " +
            "FROM range(100)")
          sql("INSERT INTO cadence_hg SELECT 99, 99 FROM range(3)")
        }
        spark.sessionState.catalog.invalidateAllCachedTables()
        // (id % 4, id % 6) has lcm(4, 6) = 12 distinct pairs, plus (99, 99).
        assert(stats("cadence_hg").get.columnGroupNdv == Map(Seq("a", "b") -> BigInt(13)))
        assert(rowCount("cadence_hg").contains(BigInt(103)))
        // The statistics property is not exposed as a user-visible table property.
        val props = spark.sessionState.catalog.getTableMetadata(TableIdentifier("cadence_hg"))
          .properties
        assert(!props.keys.exists(_.contains("colGroupNdv")))
      }
    }
  }

  test("Hive metastore: malformed column-group properties are skipped, not fatal") {
    import org.apache.spark.sql.hive.HiveExternalCatalog
    assert(HiveExternalCatalog.decodeColumnGroup(
      HiveExternalCatalog.encodeColumnGroup(Seq("a,b", "c+d", "e%f"))) == Seq("a,b", "c+d", "e%f"))
    withCadence { _ =>
      withTable("cadence_hg") {
        sql("CREATE TABLE cadence_hg (a INT, b INT) STORED AS TEXTFILE")
        sql("INSERT INTO cadence_hg SELECT cast(id % 4 as int), 1 FROM range(10)")
        val client = spark.sharedState.externalCatalog.unwrapped
          .asInstanceOf[HiveExternalCatalog].client
        val raw = client.getRawHiveTable("default", "cadence_hg")
        val prefix = HiveExternalCatalog.STATISTICS_COL_GROUP_NDV_PREFIX
        client.alterTableProps(raw, raw.hiveTableProps() ++ Map(
          prefix + "a,b" -> "not a number",
          prefix + "a" -> "5",
          prefix + "b,a" -> "-3"))
        spark.sessionState.catalog.invalidateAllCachedTables()
        // The table is still readable, its other statistics intact, the bad entries ignored.
        assert(rowCount("cadence_hg").contains(BigInt(10)))
        assert(stats("cadence_hg").get.columnGroupNdv.isEmpty)
        checkAnswer(sql("SELECT count(*) FROM cadence_hg"), Seq(org.apache.spark.sql.Row(10)))
      }
    }
  }
}
