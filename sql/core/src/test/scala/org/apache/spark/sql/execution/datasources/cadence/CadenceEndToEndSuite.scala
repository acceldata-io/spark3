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

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogStatistics
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, StructType}

/**
 * A minimal end-to-end check that the pieces are actually wired together on real `INSERT INTO` /
 * `INSERT OVERWRITE` statements against a `USING parquet` (V1 datasource) table - not just that
 * the merge math is correct in isolation (see [[CadenceStatsMergerSuite]]).
 *
 * Note: in a checkout whose absolute path contains a space, every `SparkSession` test that writes
 * files - including stock, unmodified Spark suites - aborts with
 * `Mkdirs failed ... exists=false`, a pre-existing Hadoop `LocalFileSystem` URI-encoding quirk
 * unrelated to Cadence. Run this suite from a checkout path with no spaces.
 */
class CadenceEndToEndSuite extends SharedSparkSession {

  private def stats(table: String): Option[CatalogStatistics] =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).stats

  private def rowCount(table: String): Option[BigInt] = stats(table).flatMap(_.rowCount)

  private def sidecar(storeRoot: File, table: String): File =
    new File(storeRoot, s"default/$table/stats.json")

  /** Sum of the visible data files under the table's location, the way ANALYZE counts them. */
  private def dataBytesOnDisk(table: String): Long = {
    val root = new File(spark.sessionState.catalog.getTableMetadata(TableIdentifier(table))
      .location)
    def walk(f: File): Long =
      if (f.isDirectory) {
        f.listFiles().filterNot(c => c.getName.startsWith("_") || c.getName.startsWith("."))
          .map(walk).sum
      } else {
        f.length()
      }
    walk(root)
  }

  /** Runs `body` with Cadence on, storing sidecars under a fresh temp directory. */
  private def withCadence(body: File => Unit): Unit = {
    withTempDir { dir =>
      withSQLConf(
          SQLConf.CADENCE_STATS_ENABLED.key -> "true",
          SQLConf.CADENCE_STATS_STORE_ROOT.key -> dir.getAbsolutePath) {
        body(dir)
      }
    }
  }

  test("append insert merges into the sidecar and mirrors row count to the catalog") {
    withTempDir { dir =>
      withSQLConf(
          SQLConf.CADENCE_STATS_ENABLED.key -> "true",
          SQLConf.CADENCE_STATS_STORE_ROOT.key -> dir.getAbsolutePath) {
        withTable("cadence_t") {
          sql("CREATE TABLE cadence_t (id INT, name STRING) USING parquet")

          sql("INSERT INTO cadence_t SELECT id, cast(id as string) FROM range(100)")
          assert(rowCount("cadence_t").contains(BigInt(100)))
          assert(new java.io.File(dir, "default/cadence_t/stats.json").exists())

          sql("INSERT INTO cadence_t SELECT id, cast(id as string) FROM range(100, 150)")
          assert(rowCount("cadence_t").contains(BigInt(150)))
        }
      }
    }
  }

  test("insert overwrite of the whole table replaces stats rather than merging them") {
    withTempDir { dir =>
      withSQLConf(
          SQLConf.CADENCE_STATS_ENABLED.key -> "true",
          SQLConf.CADENCE_STATS_STORE_ROOT.key -> dir.getAbsolutePath) {
        withTable("cadence_t") {
          sql("CREATE TABLE cadence_t (id INT) USING parquet")
          sql("INSERT INTO cadence_t SELECT id FROM range(100)")
          assert(rowCount("cadence_t").contains(BigInt(100)))

          sql("INSERT OVERWRITE TABLE cadence_t SELECT id FROM range(10)")
          assert(rowCount("cadence_t").contains(BigInt(10)))
        }
      }
    }
  }

  test("disabled by default: no sidecar file, no behavior change") {
    withTempDir { dir =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (id INT) USING parquet")
        sql("INSERT INTO cadence_t SELECT id FROM range(10)")
        assert(!new java.io.File(dir, "default/cadence_t/stats.json").exists())
      }
    }
  }

  // POC defect 1: fixed-width avgLen/maxLen were mirrored as 0, so CBO estimated rows ~10x
  // too small. They must match what ANALYZE writes.
  test("mirrored column widths match ANALYZE for fixed- and variable-width columns") {
    withCadence { _ =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (i INT, l BIGINT, d DOUBLE, s STRING, n STRING) " +
          "USING parquet")
        sql("INSERT INTO cadence_t SELECT id, id, id, repeat('x', cast(id % 3 + 1 as int)), " +
          "cast(null as string) FROM range(30)")
        val cadence = stats("cadence_t").get.colStats

        sql("ANALYZE TABLE cadence_t COMPUTE STATISTICS FOR ALL COLUMNS")
        val analyzed = stats("cadence_t").get.colStats

        for (c <- Seq("i", "l", "d", "s", "n")) {
          assert(cadence(c).avgLen == analyzed(c).avgLen, s"avgLen of $c")
          assert(cadence(c).maxLen == analyzed(c).maxLen, s"maxLen of $c")
          assert(cadence(c).nullCount == analyzed(c).nullCount, s"nullCount of $c")
        }
        assert(cadence("i").avgLen.contains(4L))
        assert(cadence("l").avgLen.contains(8L))
        assert(cadence("s").avgLen.contains(2L)) // lengths 1, 2, 3 -> average 2
        assert(cadence("s").maxLen.contains(3L))
        assert(cadence("n").distinctCount.contains(BigInt(0)))
      }
    }
  }

  // POC defect 2: the first Cadence append to a populated table mirrored the increment as the
  // whole table.
  test("first contact with a populated table does not mirror the increment as the table") {
    withCadence { dir =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (id INT) USING parquet")
        withSQLConf(SQLConf.CADENCE_STATS_ENABLED.key -> "false") {
          sql("INSERT INTO cadence_t SELECT id FROM range(100)")
        }
        sql("INSERT INTO cadence_t SELECT id FROM range(10)")
        assert(!rowCount("cadence_t").contains(BigInt(10)))
        assert(rowCount("cadence_t").isEmpty)
        assert(!sidecar(dir, "cadence_t").exists())

        // A full overwrite sets an exact base again.
        sql("INSERT OVERWRITE TABLE cadence_t SELECT id FROM range(7)")
        assert(rowCount("cadence_t").contains(BigInt(7)))
      }
    }
  }

  // POC defect 3: writes Cadence did not see left the stored base in place, so the next append
  // resurrected it.
  test("TRUNCATE followed by an append does not resurrect the old base") {
    withCadence { _ =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (id INT) USING parquet")
        sql("INSERT INTO cadence_t SELECT id FROM range(100)")
        sql("TRUNCATE TABLE cadence_t")
        sql("INSERT INTO cadence_t SELECT id FROM range(10)")
        assert(rowCount("cadence_t").contains(BigInt(10)))
      }
    }
  }

  test("a write with Cadence disabled invalidates the stored base") {
    withCadence { dir =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (id INT) USING parquet")
        sql("INSERT INTO cadence_t SELECT id FROM range(100)")
        withSQLConf(SQLConf.CADENCE_STATS_ENABLED.key -> "false") {
          sql("INSERT INTO cadence_t SELECT id FROM range(50)")
        }
        sql("INSERT INTO cadence_t SELECT id FROM range(10)")
        assert(!rowCount("cadence_t").contains(BigInt(110)))
        assert(rowCount("cadence_t").isEmpty)
        assert(!sidecar(dir, "cadence_t").exists())
      }
    }
  }

  test("drop and recreate under the same name does not inherit the old statistics") {
    withCadence { _ =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (id INT) USING parquet")
        sql("INSERT INTO cadence_t SELECT id FROM range(100)")
        sql("DROP TABLE cadence_t")
        sql("CREATE TABLE cadence_t (id INT) USING parquet")
        sql("INSERT INTO cadence_t SELECT id FROM range(10)")
        assert(rowCount("cadence_t").contains(BigInt(10)))
      }
    }
  }

  test("a partition overwrite drops the stored base, and later appends do not reuse it") {
    withCadence { dir =>
      withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic") {
        withTable("cadence_p") {
          sql("CREATE TABLE cadence_p (id INT, p INT) USING parquet PARTITIONED BY (p)")
          sql("INSERT INTO cadence_p SELECT id, id % 3 FROM range(90)")
          assert(rowCount("cadence_p").contains(BigInt(90)))
          assert(sidecar(dir, "cadence_p").exists())

          sql("INSERT OVERWRITE TABLE cadence_p SELECT id, 0 FROM range(5)")
          assert(!sidecar(dir, "cadence_p").exists())

          sql("INSERT INTO cadence_p SELECT id, 1 FROM range(10)")
          assert(!rowCount("cadence_p").contains(BigInt(100)))
          assert(!sidecar(dir, "cadence_p").exists())
        }
      }
    }
  }

  // POC defect 4: sizeInBytes was carried forward, or set to the 8 EB default.
  test("sizeInBytes is the table's real size after every write") {
    withCadence { _ =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (id INT, s STRING) USING parquet")
        sql("INSERT INTO cadence_t SELECT id, cast(id as string) FROM range(1000)")
        val first = stats("cadence_t").get.sizeInBytes
        assert(first == BigInt(dataBytesOnDisk("cadence_t")))
        assert(first > 0 && first < BigInt(1L << 30))

        sql("INSERT INTO cadence_t SELECT id, cast(id as string) FROM range(500)")
        assert(stats("cadence_t").get.sizeInBytes == BigInt(dataBytesOnDisk("cadence_t")))
        assert(stats("cadence_t").get.sizeInBytes > first)

        sql("INSERT OVERWRITE TABLE cadence_t SELECT id, 'a' FROM range(3)")
        assert(stats("cadence_t").get.sizeInBytes == BigInt(dataBytesOnDisk("cadence_t")))
      }
    }
  }

  test("appends to a partitioned table merge, with partitions tracked in the catalog") {
    withCadence { _ =>
      withTable("cadence_p") {
        sql("CREATE TABLE cadence_p (id INT, p INT) USING parquet PARTITIONED BY (p)")
        sql("INSERT INTO cadence_p SELECT id, id % 3 FROM range(90)")
        // Adds partitions p=3 and p=4, which runs AlterTableAddPartitionCommand in the same
        // execution. Its own stats update must not consume this write's staged statistics.
        sql("INSERT INTO cadence_p SELECT id, id % 5 FROM range(20)")
        assert(rowCount("cadence_p").contains(BigInt(110)))
        assert(stats("cadence_p").get.sizeInBytes == BigInt(dataBytesOnDisk("cadence_p")))
      }
    }
  }

  test("full static overwrite of a partitioned table replaces stats despite nested DROP") {
    withCadence { _ =>
      withTable("cadence_p") {
        sql("CREATE TABLE cadence_p (id INT, p INT) USING parquet PARTITIONED BY (p)")
        sql("INSERT INTO cadence_p SELECT id, id % 3 FROM range(90)")
        // Static mode, no PARTITION clause: replaces the whole table and drops p=0..2 through
        // AlterTableDropPartitionCommand in the same execution.
        sql("INSERT OVERWRITE TABLE cadence_p SELECT id, 7 FROM range(4)")
        assert(rowCount("cadence_p").contains(BigInt(4)))
        assert(stats("cadence_p").get.sizeInBytes == BigInt(dataBytesOnDisk("cadence_p")))
      }
    }
  }

  test("maxColumns = 0 still maintains row count and size") {
    withCadence { _ =>
      withSQLConf(SQLConf.CADENCE_STATS_MAX_COLUMNS.key -> "0") {
        withTable("cadence_t") {
          sql("CREATE TABLE cadence_t (id INT) USING parquet")
          sql("INSERT INTO cadence_t SELECT id FROM range(40)")
          sql("INSERT INTO cadence_t SELECT id FROM range(2)")
          assert(rowCount("cadence_t").contains(BigInt(42)))
          assert(stats("cadence_t").get.colStats.isEmpty)
        }
      }
    }
  }

  /**
   * Every column statistic Cadence mirrored for `cols` equals what ANALYZE writes, except NDV,
   * which is compared with the exact count: ANALYZE's HLL++ is approximate even on tiny inputs,
   * while a theta sketch is exact below its nominal entries.
   */
  private def assertMatchesAnalyze(table: String, cols: Seq[String]): Unit = {
    val cadence = stats(table).get.colStats
    sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR ALL COLUMNS")
    val analyzed = stats(table).get.colStats
    for (c <- cols) {
      assert(cadence.contains(c), s"Cadence has no statistics for $c")
      val (x, y) = (cadence(c), analyzed(c))
      val exact = sql(s"SELECT count(DISTINCT $c) FROM $table").head().getLong(0)
      assert(x.distinctCount.contains(BigInt(exact)), s"distinctCount of $c")
      assert(x.nullCount == y.nullCount, s"nullCount of $c")
      assert(x.min == y.min, s"min of $c")
      assert(x.max == y.max, s"max of $c")
      assert(x.avgLen == y.avgLen, s"avgLen of $c")
      assert(x.maxLen == y.maxLen, s"maxLen of $c")
    }
  }

  // POC defect 5: partition columns had no statistics, so CBO could not estimate any join or
  // filter on them (every TPC-DS fact table joins date_dim on its partition column).
  test("partition columns get exact statistics across overwrite and appends") {
    withCadence { _ =>
      withTable("cadence_p") {
        sql("CREATE TABLE cadence_p (id INT, d INT, s STRING) USING parquet " +
          "PARTITIONED BY (d, s)")
        sql("INSERT OVERWRITE TABLE cadence_p SELECT id, cast(id % 7 as int), " +
          "CASE WHEN id % 5 = 0 THEN NULL ELSE repeat('k', cast(id % 3 + 1 as int)) END " +
          "FROM range(200)")
        sql("INSERT INTO cadence_p SELECT id, 100 + cast(id % 2 as int), 'zz' FROM range(30)")
        // Static partition values are projected into the rows for datasource tables.
        sql("INSERT INTO cadence_p PARTITION (d = 500, s = 'static') SELECT id FROM range(4)")
        assert(rowCount("cadence_p").contains(BigInt(234)))
        assertMatchesAnalyze("cadence_p", Seq("id", "d", "s"))
      }
    }
  }

  test("partition columns get statistics even when no data column is selected") {
    withCadence { _ =>
      withSQLConf(SQLConf.CADENCE_STATS_COLUMNS.key -> "nonexistent") {
        withTable("cadence_p") {
          sql("CREATE TABLE cadence_p (id INT, d INT) USING parquet PARTITIONED BY (d)")
          sql("INSERT INTO cadence_p SELECT id, cast(id % 4 as int) FROM range(40)")
          val cols = stats("cadence_p").get.colStats
          assert(cols.keySet == Set("d"))
          assert(cols("d").distinctCount.contains(BigInt(4)))
        }
      }
    }
  }

  test("writeStats.columns limits data-column statistics to the listed columns") {
    withCadence { _ =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (a INT, b INT, c STRING) USING parquet")
        withSQLConf(SQLConf.CADENCE_STATS_COLUMNS.key -> " A , c") {
          sql("INSERT INTO cadence_t SELECT id, id, 'x' FROM range(10)")
          assert(stats("cadence_t").get.colStats.keySet == Set("a", "c"))
        }
        // The next append tracks fewer columns. A column the delta lacks would describe only
        // the old rows, so it is dropped instead of carried forward.
        withSQLConf(SQLConf.CADENCE_STATS_COLUMNS.key -> "a") {
          sql("INSERT INTO cadence_t SELECT id, id, 'x' FROM range(5)")
          assert(rowCount("cadence_t").contains(BigInt(15)))
          assert(stats("cadence_t").get.colStats.keySet == Set("a"))
          assert(stats("cadence_t").get.colStats("a").nullCount.contains(BigInt(0)))
        }
      }
    }
  }

  test("a stored base with a different sketch spec is not merged onto") {
    withCadence { dir =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (id INT) USING parquet")
        sql("INSERT INTO cadence_t SELECT id FROM range(10)")
        val store = new CadenceStatsStore(dir.getAbsolutePath,
          spark.sessionState.newHadoopConf())
        val id = CadenceTableId("default", "cadence_t")
        // A POC-era sidecar: same token, but sketches hashed from toString.
        store.write(id, store.read(id).get.copy(sketchSpec = ""))
        sql("INSERT INTO cadence_t SELECT id FROM range(5)")
        assert(rowCount("cadence_t").isEmpty)
        assert(!sidecar(dir, "cadence_t").exists())
      }
    }
  }
  test("column groups: joint NDV across appends, with a partition column, reaches the planner") {
    withCadence { _ =>
      withTable("cadence_g") {
        sql("CREATE TABLE cadence_g (a INT, b INT, c STRING, d INT) USING parquet " +
          "PARTITIONED BY (d)")
        // "a+zz" names a missing column and is ignored; "B+a" is matched case-insensitively.
        withSQLConf(SQLConf.CADENCE_STATS_COLUMN_GROUPS.key -> "B+a, a+d, a+zz") {
          sql("INSERT OVERWRITE TABLE cadence_g SELECT cast(id % 10 as int), " +
            "CASE WHEN id % 50 = 0 THEN NULL ELSE cast(id % 20 as int) END, 'x', " +
            "cast(id % 7 as int) FROM range(200)")
          sql("INSERT INTO cadence_g SELECT cast(id % 13 as int), cast(id % 3 as int), 'y', " +
            "cast(100 + id % 2 as int) FROM range(60)")
        }
        def exact(cols: String): Long = sql(s"SELECT COUNT(DISTINCT $cols) FROM cadence_g " +
          s"WHERE ${cols.split(",").map(_ + " IS NOT NULL").mkString(" AND ")}").head().getLong(0)
        val groups = stats("cadence_g").get.columnGroupNdv
        assert(groups.keySet == Set(Seq("b", "a"), Seq("a", "d")))
        // Theta sketches are exact below their nominal entry count.
        assert(groups(Seq("b", "a")) == BigInt(exact("a,b")))
        assert(groups(Seq("a", "d")) == BigInt(exact("a,d")))

        withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
          val leaf = spark.table("cadence_g").queryExecution.optimizedPlan.collectLeaves().head
          val planGroups = leaf.stats.columnGroupNdv.map { case (attrs, n) =>
            attrs.toSeq.map(_.name).toSet -> n
          }.toMap
          assert(planGroups(Set("a", "b")) == BigInt(exact("a,b")))
        }

        // An append without the groups configured drops them: they would describe only the
        // old rows.
        sql("INSERT INTO cadence_g SELECT 1, 1, 'z', 1 FROM range(3)")
        assert(stats("cadence_g").get.columnGroupNdv.isEmpty)
      }
    }
  }

  test("statistics that fail after the data commit never fail the write") {
    withCadence { dir =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (id INT) USING parquet")
        sql("INSERT INTO cadence_t SELECT id FROM range(10)")
        assert(sidecar(dir, "cadence_t").exists())

        val schema = new StructType().add("id", IntegerType)
        val tracker = new CadenceWriteJobStatsTracker(CadenceTableId("default", "cadence_t"),
          schema, CadenceWriteOp.Append, Array(0), 12, CadencePartitionColumns.None, null)
        def column(min: String): CadenceColumnStats =
          CadenceColumnStats(0L, Some(min), Some("9"), 4L, 1L, 4L, 1L, "")
        val sc = spark.sparkContext
        val previous = sc.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
        sc.setLocalProperty(SQLExecution.EXECUTION_ID_KEY, "cadence-test")
        try {
          // A value that cannot be parsed back makes combining the tasks throw; a task that
          // failed to collect reports it. Neither escapes processStats.
          tracker.processStats(Seq(
            CadenceWriteTaskStats(1L, Map("id" -> column("not a number"))),
            CadenceWriteTaskStats(1L, Map("id" -> column("1")))), 0L)
          assert(CadenceWriteCoordinator.take("cadence-test").exists(_.failure.isDefined))
          tracker.processStats(Seq(
            CadenceWriteTaskStats(0L, Map.empty, Map.empty, Some("boom"))), 0L)

          // The commit point declines, drops the stored base and falls back to stock Spark.
          val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("cadence_t"))
          assert(!CadenceHooks.tryCommitStagedStats(spark, table))
          assert(!sidecar(dir, "cadence_t").exists())
        } finally {
          sc.setLocalProperty(SQLExecution.EXECUTION_ID_KEY, previous)
        }
      }
    }
  }

  test("strings under a non-binary collation get no statistics; the write is unaffected") {
    withCadence { _ =>
      withTable("cadence_t") {
        sql("CREATE TABLE cadence_t (s STRING COLLATE UTF8_LCASE, id INT) USING parquet")
        sql("INSERT INTO cadence_t VALUES ('a', 1), ('A', 2), ('b', 3)")
        assert(rowCount("cadence_t").contains(BigInt(3)))
        val colStats = stats("cadence_t").get.colStats
        assert(!colStats.contains("s"))
        assert(colStats("id").distinctCount.contains(BigInt(3)))
      }
    }
  }
}
