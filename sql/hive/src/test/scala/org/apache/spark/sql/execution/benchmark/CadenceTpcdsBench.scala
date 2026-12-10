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

package org.apache.spark.sql.execution.benchmark

import java.io.{File, PrintWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.{Base64, Locale}
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import scala.concurrent.{Future, TimeoutException}
import scala.concurrent.duration._
import scala.io.Source
import scala.util.control.NonFatal

import org.apache.hadoop.fs.Path

import org.apache.spark.internal.Logging
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.{Row, TPCDSSchema}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, ExprId}
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LogicalPlan, Project}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.{FileSourceScanLike, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.cadence.{CadenceStatsStore, CadenceTableId}
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.joins._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.ThreadUtils

/**
 * Laptop benchmark for Cadence (design v2 section 16, items 1-4), at TPC-DS SF5.
 *
 * Phases, run in order with `--phases all` or individually (state lives in a persistent Derby
 * metastore and warehouse under `--root`, so phases can be re-run separately):
 *
 *  - `load`: loads every TPC-DS table into `cadence_bench` through Cadence-tracked writes. Fact
 *    tables get one full `INSERT OVERWRITE` of everything except their last `--appendDays`
 *    partitions, then one `INSERT INTO` per remaining day, so arm 4's statistics are built
 *    incrementally, the way a daily ETL would build them.
 *  - `register`: `plain_bench`, `analyzed_bench` and `analyzed_sel_bench` are catalog tables
 *    over the *same files* as `cadence_bench`. The arms therefore differ only in statistics.
 *  - `analyze`: `ANALYZE TABLE ... FOR ALL COLUMNS` on `analyzed_bench`, and ANALYZE on the
 *    columns Cadence tracks on `analyzed_sel_bench`, timed per table.
 *  - `statsdiff`: Cadence's incremental statistics against `ANALYZE` and exact values.
 *  - `queries`: TPC-DS v1.4 queries on the five arms, with AQE on and off. Records times,
 *    result checksums (all arms must return the same answer), and plan signatures (join order
 *    and strategy) for the plan diff.
 *  - `estimates` (not in `all`): with AQE off, runs each query once per `--estimateArms` arm and
 *    records, for every operator of the executed plan, the optimizer's row-count estimate next to
 *    the actual row count, plus shuffle/broadcast sizes. Locates the join where CBO goes wrong.
 *  - `overhead`: marginal write cost of Cadence on a narrow and a wide (200+ column) table:
 *    off / scalars only / selected columns / all columns at lgK 12 and 10. Records wall-clock,
 *    executor CPU and sketch bytes.
 *
 * Run it with plain `java` on the exported test classpath rather than `sbt runMain`, because
 * the sbt test fork sets SPARK_TESTING, `-ea` and `spark.memory.debugFill`, which change timings.
 * See `CADENCE_BENCHMARK_PLAN.md`.
 */
object CadenceTpcdsBench extends TPCDSSchema with Logging {

  // `--dbSuffix` keeps the databases apart in a shared metastore (e.g. `_sf10` on a cluster).
  private def CadenceDb = "cadence_bench" + opts.dbSuffix
  private def PlainDb = "plain_bench" + opts.dbSuffix
  private def AnalyzedDb = "analyzed_bench" + opts.dbSuffix
  // ANALYZE on exactly the columns Cadence tracks: separates "fewer columns have statistics"
  // from "Cadence's statistics differ from ANALYZE's" when arm 4's plans differ from arm 3's.
  private def AnalyzedSelDb = "analyzed_sel_bench" + opts.dbSuffix
  private def OverheadDb = "overhead_bench" + opts.dbSuffix

  case class Opts(
      root: String = "/tmp/cadence-bench",
      raw: String = "/tmp/cadence-bench/tpcds-sf5-raw",
      runId: String = LocalDateTime.now.format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")),
      phases: Seq[String] = Seq("all"),
      appendDays: Int = 5,
      iterations: Int = 3,
      queries: Seq[String] = Nil,
      // Which data columns Cadence collects statistics for: "workload" (the join and filter
      // columns of the selected queries, derived from their optimized plans), "all", or an
      // explicit comma-separated list. Partition columns always get statistics.
      statsColumns: String = "workload",
      // Column groups (joint NDV) Cadence collects: "workload" (one per side of every
      // multi-column equi-join whose keys on that side all come from one base table) or "none".
      columnGroups: String = "workload",
      aqeModes: Seq[Boolean] = Seq(true, false),
      // AQE off isolates CBO's static plan; comparing CBO off (arm1) with CBO + ANALYZE (arm3)
      // is enough for that, so the other arms only run with AQE on.
      aqeOffArms: Seq[String] = Seq("arm1_cbo_off", "arm3_cbo_analyze"),
      queryTimeoutSec: Int = 900,
      exactNdv: Boolean = true,
      overheadReps: Int = 3,
      wideCopies: Int = 10,
      master: String = "local[*]",
      // Cluster mode: a Hadoop URI (e.g. hdfs:///cadence-bench) for the warehouse, the Cadence
      // store and the auxiliary databases. The master then comes from spark-submit and the
      // metastore from hive-site.xml; `root` only holds the results on the driver host.
      dataRoot: Option[String] = None,
      dbSuffix: String = "",
      // Arms the `estimates` phase runs (AQE off): CBO off for the plan CBO replaces, and the
      // CBO arms whose estimates are being checked.
      estimateArms: Seq[String] = Seq("arm1_cbo_off", "arm3_cbo_analyze", "arm4_cbo_cadence")) {
    def resultsDir: String = s"$root/results/$runId"
    def cluster: Boolean = dataRoot.isDefined
    def dataDir: String = dataRoot.getOrElse(s"file://$root")
    def storeRoot: String = s"$dataDir/cadence-store"
    def warehouse: String = dataRoot.map(_ + "/warehouse").getOrElse(s"$root/warehouse")
    def dbLocation(db: String): String = s"$warehouse/$db.db"
  }

  // The 24 tables in a fixed order: fact tables last, so dimensions exist before facts.
  private lazy val tables: Seq[String] = {
    val facts = tablePartitionColumns.keySet
    tableColumns.keys.toSeq.sorted.sortBy(t => facts.contains(t))
  }

  /**
   * The 15 queries whose plans CBO with statistics changes most, by diffing Spark's TPC-DS
   * plan-stability golden plans without statistics (`approved-plans-v1_4/qN`) against the
   * plans with SF100 statistics, CBO and join reordering (`qN.sf100`). Ranked by changed join
   * order first, then join count and join-strategy changes, with near-duplicate templates
   * dropped (q74 ~ q11, q24b ~ q24a, q87 ~ q38, q35/q69 ~ q10). 21 of the 103 queries do not
   * change at all, so running them only dilutes the comparison. `--queries all` runs all 103.
   */
  private val cboSensitiveQueries: Seq[String] = Seq(
    "q4", "q11", "q64", "q23a", "q23b", "q24a", "q31", "q17", "q25", "q29", "q72", "q10",
    "q18", "q85", "q81")

  private lazy val tpcdsQueries: Seq[String] = Seq(
    "q1", "q2", "q3", "q4", "q5", "q6", "q7", "q8", "q9", "q10", "q11",
    "q12", "q13", "q14a", "q14b", "q15", "q16", "q17", "q18", "q19", "q20",
    "q21", "q22", "q23a", "q23b", "q24a", "q24b", "q25", "q26", "q27", "q28", "q29", "q30",
    "q31", "q32", "q33", "q34", "q35", "q36", "q37", "q38", "q39a", "q39b", "q40",
    "q41", "q42", "q43", "q44", "q45", "q46", "q47", "q48", "q49", "q50",
    "q51", "q52", "q53", "q54", "q55", "q56", "q57", "q58", "q59", "q60",
    "q61", "q62", "q63", "q64", "q65", "q66", "q67", "q68", "q69", "q70",
    "q71", "q72", "q73", "q74", "q75", "q76", "q77", "q78", "q79", "q80",
    "q81", "q82", "q83", "q84", "q85", "q86", "q87", "q88", "q89", "q90",
    "q91", "q92", "q93", "q94", "q95", "q96", "q97", "q98", "q99")

  private var spark: SparkSession = _
  private var opts: Opts = _

  def main(args: Array[String]): Unit = {
    opts = parseArgs(args.toList, Opts())
    new File(opts.resultsDir).mkdirs()
    val builder = SparkSession.builder().appName(s"cadence-tpcds-bench-${opts.runId}")
    if (!opts.cluster) {
      builder.master(opts.master)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.local.dir", s"${opts.root}/spark-local")
        .config("spark.hadoop.javax.jdo.option.ConnectionURL",
          s"jdbc:derby:;databaseName=${opts.root}/metastore_db;create=true")
    }
    spark = builder
      .config("spark.sql.warehouse.dir", opts.warehouse)
      // Partition registration in the metastore is sequential and made loading take far longer
      // than writing the data. Every arm uses the same setting.
      .config("spark.sql.hive.manageFilesourcePartitions", "false")
      // Cadence collects no histograms, so ANALYZE must not either (design v2 section 2.2).
      .config(SQLConf.HISTOGRAM_ENABLED.key, "false")
      .config(SQLConf.CADENCE_STATS_STORE_ROOT.key, opts.storeRoot)
      .enableHiveSupport()
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.addSparkListener(CpuListener)

    val phases = if (opts.phases == Seq("all")) {
      Seq("load", "register", "analyze", "statsdiff", "queries", "overhead")
    } else {
      opts.phases
    }
    log(s"run ${opts.runId}, phases ${phases.mkString(",")}, results in ${opts.resultsDir}")
    writeEnvironment()
    try {
      phases.foreach {
        case "load" => load()
        // Derives and prints the column selection only (needs cadence_bench to exist).
        case "columns" => selectedColumns.foreach(_.toSeq.sortBy(_._1).foreach { case (t, cs) =>
          log(s"columns $t (${cs.size}): ${cs.mkString(", ")}")
        })
        case "register" => register()
        case "analyze" => analyze()
        case "statsdiff" => statsDiff()
        case "queries" => queries()
        case "overhead" => overhead()
        case "estimates" => estimates()
        case other => throw new IllegalArgumentException(s"unknown phase $other")
      }
    } finally {
      writeSummary()
      spark.stop()
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Phase: load
  // ---------------------------------------------------------------------------------------------

  private def load(): Unit = {
    val csv = new Csv("load.csv", "table,op,partition_value,ms,catalog_row_count")
    resetCadence(enabled = true)
    spark.conf.set(SQLConf.CADENCE_STATS_MAX_COLUMNS.key, "1000")
    spark.sql(s"DROP DATABASE IF EXISTS $CadenceDb CASCADE")
    deletePath(s"${opts.storeRoot}/$CadenceDb")
    spark.sql(s"CREATE DATABASE $CadenceDb LOCATION '${opts.dbLocation(CadenceDb)}'")

    tables.foreach { t =>
      spark.sql(s"CREATE TABLE $CadenceDb.$t (${tableColumns(t)}) USING parquet " +
        partitionColumn(t).map(c => s"PARTITIONED BY ($c)").getOrElse(""))
    }
    // Column selection is derived from the queries' plans, which needs the tables to exist.
    val selection = selectedColumns.map(_.values.flatten.toSeq.distinct.sorted)
    spark.conf.set(SQLConf.CADENCE_STATS_COLUMNS.key, selection.map(_.mkString(",")).getOrElse(""))
    val groups = selectedColumnGroups.map(_._2.mkString("+")).distinct
    spark.conf.set(SQLConf.CADENCE_STATS_COLUMN_GROUPS.key, groups.mkString(","))
    log(s"load: Cadence column statistics on " +
      selection.map(c => s"${c.size} selected data columns").getOrElse("all columns") +
      s" plus partition columns; ${groups.size} column groups: ${groups.mkString(", ")}")

    // Day 0: everything except the last `appendDays` partitions of each fact table.
    val appendValues = mutable.Map[String, Seq[Long]]()
    tables.foreach { t =>
      val where = partitionColumn(t).map { c =>
        val values = rawPartitionValues(t, c)
        val tail = values.takeRight(opts.appendDays)
        appendValues(t) = tail
        s"WHERE $c < ${tail.head}"
      }.getOrElse("")
      val ms = timed(spark.sql(insertSql(t, overwrite = true, where)))
      csv.row(t, "overwrite", "", ms, catalogRowCount(CadenceDb, t))
      log(f"load $t: $ms%,d ms")
    }
    // Days 1..appendDays: one append per fact table per day.
    (0 until opts.appendDays).foreach { day =>
      appendValues.toSeq.sortBy(_._1).foreach { case (t, values) =>
        val value = values(day)
        val ms = timed(spark.sql(
          insertSql(t, overwrite = false, s"WHERE ${partitionColumn(t).get} = $value")))
        csv.row(t, "append", value, ms, catalogRowCount(CadenceDb, t))
      }
      log(s"load append day ${day + 1} done")
    }
    csv.close()

    // The mirrored row counts must equal the real row counts after all the merges.
    val check = new Csv("load_check.csv", "table,catalog_row_count,actual_row_count,match")
    tables.foreach { t =>
      val catalog = catalogRowCount(CadenceDb, t)
      val actual = spark.table(s"$CadenceDb.$t").count()
      check.row(t, catalog, actual, catalog == actual.toString)
    }
    check.close()

    // Column-group NDVs as mirrored to the catalog vs exact distinct tuples (nulls excluded).
    val groupCheck = new Csv("column_groups_check.csv",
      "table,columns,catalog_ndv,exact_ndv,rel_error")
    selectedColumnGroups.foreach { case (t, cols) =>
      val stats = spark.sessionState.catalog
        .getTableMetadata(TableIdentifier(t, Some(CadenceDb))).stats
      val catalogNdv = stats.flatMap(_.columnGroupNdv.collectFirst {
        case (cs, n) if cs.map(_.toLowerCase(Locale.ROOT)) == cols.map(_.toLowerCase(Locale.ROOT))
          => n
      })
      val quoted = cols.map(c => s"`$c`")
      val exact = spark.sql(s"SELECT COUNT(DISTINCT ${quoted.mkString(", ")}) " +
        s"FROM $CadenceDb.$t WHERE ${quoted.map(_ + " IS NOT NULL").mkString(" AND ")}")
        .head().getLong(0)
      val err = catalogNdv.map(n => f"${math.abs(n.toDouble - exact) / math.max(exact, 1)}%.4f")
      groupCheck.row(t, cols.mkString("+"), catalogNdv.map(_.toString).getOrElse(""), exact,
        err.getOrElse(""))
      log(s"load: column group $t(${cols.mkString(",")}): catalog " +
        s"${catalogNdv.getOrElse("missing")}, exact $exact")
    }
    groupCheck.close()
    resetCadence(enabled = false)
  }

  private def insertSql(table: String, overwrite: Boolean, where: String): String = {
    // INSERT ... SELECT resolves by position, and a partitioned datasource table puts its
    // partition column last, so select in the table's physical column order.
    val cols = spark.table(s"$CadenceDb.$table").schema.fieldNames.map(c => s"`$c`")
    val verb = if (overwrite) "INSERT OVERWRITE TABLE" else "INSERT INTO"
    s"$verb $CadenceDb.$table SELECT ${cols.mkString(", ")} " +
      s"FROM parquet.`${opts.raw}/$table` $where"
  }

  private def rawPartitionValues(table: String, column: String): Seq[Long] = {
    val path = new Path(s"${opts.raw}/$table")
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    fs.listStatus(path).map(_.getPath.getName)
      .collect { case n if n.startsWith(s"$column=") => n.stripPrefix(s"$column=").toLong }
      .sorted.toSeq
  }

  // ---------------------------------------------------------------------------------------------
  // Phase: register
  // ---------------------------------------------------------------------------------------------

  private def register(): Unit = {
    resetCadence(enabled = false)
    val registerCsv = new Csv("register.csv", "db,table,size_in_bytes")
    Seq(PlainDb, AnalyzedDb, AnalyzedSelDb).foreach { db =>
      // Tables in these databases are EXTERNAL (explicit LOCATION), so dropping them never
      // deletes the shared files under cadence_bench.
      spark.sql(s"DROP DATABASE IF EXISTS $db CASCADE")
      spark.sql(s"CREATE DATABASE $db LOCATION '${opts.dbLocation(db)}'")
      tables.foreach { t =>
        val location = spark.sessionState.catalog
          .getTableMetadata(TableIdentifier(t, Some(CadenceDb))).location
        spark.sql(s"CREATE TABLE $db.$t (${tableColumns(t)}) USING parquet " +
          partitionColumn(t).map(c => s"PARTITIONED BY ($c) ").getOrElse("") +
          s"LOCATION '$location'")
        // The metastore records the files' total size for a table created over existing data
        // (Hive's basic stats), which Spark reads back as sizeInBytes. That is what a customer's
        // metastore does too, so it is the right "no statistics" baseline. Row counts and column
        // statistics must be absent.
        val st = spark.sessionState.catalog.getTableMetadata(TableIdentifier(t, Some(db))).stats
        require(st.forall(s => s.rowCount.isEmpty && s.colStats.isEmpty),
          s"$db.$t unexpectedly has row count or column statistics: $st")
        registerCsv.row(db, t, st.map(_.sizeInBytes.toString).getOrElse(""))
      }
      log(s"registered $db")
    }
    registerCsv.close()
  }

  // ---------------------------------------------------------------------------------------------
  // Phase: analyze
  // ---------------------------------------------------------------------------------------------

  private def analyze(): Unit = {
    resetCadence(enabled = false)
    val csv = new Csv("analyze.csv", "db,table,ms")
    tables.foreach { t =>
      val ms = timed(spark.sql(s"ANALYZE TABLE $AnalyzedDb.$t COMPUTE STATISTICS FOR ALL COLUMNS"))
      csv.row(AnalyzedDb, t, ms)
      log(f"analyze $t: $ms%,d ms")
    }
    // The same columns Cadence tracks: the selected data columns plus the partition column.
    tables.foreach { t =>
      val cols = selectedColumns match {
        case None => Seq("*")
        case Some(sel) => (sel.getOrElse(t, Nil) ++ partitionColumn(t)).distinct
      }
      val stmt = cols match {
        case Seq("*") => "COMPUTE STATISTICS FOR ALL COLUMNS"
        case Nil => "COMPUTE STATISTICS"
        case cs => s"COMPUTE STATISTICS FOR COLUMNS ${cs.map(c => s"`$c`").mkString(", ")}"
      }
      val ms = timed(spark.sql(s"ANALYZE TABLE $AnalyzedSelDb.$t $stmt"))
      csv.row(AnalyzedSelDb, t, ms)
    }
    csv.close()
  }

  // ---------------------------------------------------------------------------------------------
  // Phase: statsdiff
  // ---------------------------------------------------------------------------------------------

  private def statsDiff(): Unit = {
    resetCadence(enabled = false)
    val csv = new Csv("statsdiff.csv",
      "table,column,metric,analyze,cadence,exact,cadence_rel_err,analyze_rel_err")
    tables.foreach { t =>
      val a = spark.sessionState.catalog.getTableMetadata(TableIdentifier(t, Some(AnalyzedDb)))
        .stats.getOrElse(sys.error(s"$AnalyzedDb.$t has no stats; run the analyze phase"))
      val c = spark.sessionState.catalog.getTableMetadata(TableIdentifier(t, Some(CadenceDb)))
        .stats.getOrElse(sys.error(s"$CadenceDb.$t has no stats; Cadence did not maintain it"))
      csv.row(t, "", "rowCount", a.rowCount.getOrElse(""), c.rowCount.getOrElse(""), "", "", "")
      csv.row(t, "", "sizeInBytes", a.sizeInBytes, c.sizeInBytes, "", "", "")
      val df = spark.table(s"$CadenceDb.$t")
      df.schema.fieldNames.foreach { col =>
        val ac = a.colStats.get(col)
        val cc = c.colStats.get(col)
        val exactNdv = if (opts.exactNdv) {
          Some(df.selectExpr(s"count(DISTINCT `$col`)").head().getLong(0))
        } else {
          None
        }
        def num(o: Option[BigInt]): String = o.map(_.toString).getOrElse("")
        val aNdv = ac.flatMap(_.distinctCount)
        val cNdv = cc.flatMap(_.distinctCount)
        csv.row(t, col, "distinctCount", num(aNdv), num(cNdv), exactNdv.getOrElse(""),
          relErr(cNdv, exactNdv), relErr(aNdv, exactNdv))
        csv.row(t, col, "nullCount", num(ac.flatMap(_.nullCount)), num(cc.flatMap(_.nullCount)),
          "", "", "")
        csv.row(t, col, "min", ac.flatMap(_.min).getOrElse(""), cc.flatMap(_.min).getOrElse(""),
          "", "", "")
        csv.row(t, col, "max", ac.flatMap(_.max).getOrElse(""), cc.flatMap(_.max).getOrElse(""),
          "", "", "")
        csv.row(t, col, "avgLen", ac.flatMap(_.avgLen).getOrElse(""),
          cc.flatMap(_.avgLen).getOrElse(""), "", "", "")
        csv.row(t, col, "maxLen", ac.flatMap(_.maxLen).getOrElse(""),
          cc.flatMap(_.maxLen).getOrElse(""), "", "", "")
      }
      log(s"statsdiff $t done")
    }
    csv.close()
  }

  private def relErr(estimate: Option[BigInt], exact: Option[Long]): String =
    (estimate, exact) match {
      case (Some(e), Some(x)) => f"${math.abs(e.toDouble - x) / math.max(x.toDouble, 1.0)}%.4f"
      case _ => ""
    }

  // ---------------------------------------------------------------------------------------------
  // Phase: queries
  // ---------------------------------------------------------------------------------------------

  private case class Arm(name: String, db: String, cbo: Boolean)

  private lazy val arms = Seq(
    Arm("arm1_cbo_off", PlainDb, cbo = false),
    Arm("arm2_cbo_nostats", PlainDb, cbo = true),
    Arm("arm3_cbo_analyze", AnalyzedDb, cbo = true),
    Arm("arm4_cbo_cadence", CadenceDb, cbo = true),
    Arm("arm5_cbo_analyze_sel", AnalyzedSelDb, cbo = true))

  private def armsFor(aqe: Boolean): Seq[Arm] =
    if (aqe) arms else arms.filter(a => opts.aqeOffArms.contains(a.name))

  private def queries(): Unit = {
    resetCadence(enabled = false)
    val queryNames = selectedQueries
    val times = new Csv("queries.csv", "aqe,arm,query,iteration,ms,status")
    val results = new Csv("results.csv", "aqe,arm,query,rows,checksum")
    val plans = new Csv("plans.csv", "aqe,arm,query,bhj,smj,shj,bnlj,cartesian,signature")
    for (aqe <- opts.aqeModes; arm <- armsFor(aqe)) {
      log(s"queries: aqe=$aqe ${arm.name}")
      spark.catalog.clearCache()
      spark.sessionState.catalog.invalidateAllCachedTables()
      spark.sql(s"USE ${arm.db}")
      spark.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, aqe)
      spark.conf.set(SQLConf.CBO_ENABLED.key, arm.cbo)
      spark.conf.set(SQLConf.PLAN_STATS_ENABLED.key, arm.cbo)
      spark.conf.set(SQLConf.JOIN_REORDER_ENABLED.key, arm.cbo)
      queryNames.foreach { q =>
        val text = queryText(q)
        var failed = false
        (1 to opts.iterations).foreach { i =>
          if (!failed) {
            val df = spark.sql(text)
            val (ms, status, rows) = runWithTimeout(s"${arm.name}-$q-$i") { df.collect() }
            times.row(aqe, arm.name, q, i, ms, status)
            if (status != "ok") {
              failed = true
            } else if (i == opts.iterations) {
              results.row(aqe, arm.name, q, rows.length, checksum(rows))
              val plan = df.queryExecution.executedPlan
              val counts = joinCounts(plan)
              plans.row(aqe, arm.name, q, counts("BHJ"), counts("SMJ"), counts("SHJ"),
                counts("BNLJ"), counts("CART"), signature(plan))
              writePlanFile(aqe, arm.name, q, df.queryExecution.stringWithStats, plan)
            }
          }
        }
      }
    }
    Seq(times, results, plans).foreach(_.close())
  }

  private def selectedQueries: Seq[String] = opts.queries match {
    case Nil => cboSensitiveQueries
    case Seq("all") => tpcdsQueries
    case qs => qs
  }

  /**
   * Data columns to collect Cadence statistics for, per table, or None for all columns. For
   * "workload", the base-table columns referenced by any join condition or filter in the
   * selected queries' optimized plans (subqueries included), which is what usage-based column
   * selection (design v2 section 6.5) would pick from query telemetry. Written to columns.csv.
   */
  private lazy val selectedColumns: Option[Map[String, Seq[String]]] = opts.statsColumns match {
    case "all" => None
    case "workload" =>
      val used = workloadColumns(CadenceDb, selectedQueries)
      val csv = new Csv("columns.csv", "query,table,column,role")
      used.foreach { case (q, t, c, role) => csv.row(q, t, c, role) }
      csv.close()
      Some(used.map(u => u._2 -> u._3).distinct.groupBy(_._1).map { case (t, cs) =>
        t -> cs.map(_._2).sorted
      })
    case list =>
      val wanted = list.split(",").map(_.trim.toLowerCase(Locale.ROOT)).toSet
      Some(tables.map { t =>
        t -> spark.table(s"$CadenceDb.$t").schema.fieldNames.toSeq
          .filter(c => wanted.contains(c.toLowerCase(Locale.ROOT)))
      }.toMap)
  }

  /**
   * (table, columns) for every column group the selected queries join on: each side of a
   * multi-column equi-join whose keys on that side all resolve to columns of one base relation.
   * Written to column_groups.csv.
   *
   * Composite keys often exist only after CBO join reordering (q72's inventory joins on item in
   * the written query, and on (item, date) once reordered), so the CBO plans of the ANALYZE
   * database are read as well when it exists: the stand-in for executed-plan telemetry.
   */
  private lazy val selectedColumnGroups: Seq[(String, Seq[String])] = opts.columnGroups match {
    case "none" => Nil
    case "workload" =>
      val analyzed = spark.sessionState.catalog.databaseExists(AnalyzedDb)
      val used = (workloadColumnGroups(CadenceDb, selectedQueries, cbo = false).map(_ -> "cbo_off")
        ++ (if (analyzed) {
          workloadColumnGroups(AnalyzedDb, selectedQueries, cbo = true).map(_ -> "cbo_reordered")
        } else {
          Nil
        }))
      val csv = new Csv("column_groups.csv", "query,table,columns,source")
      used.foreach { case ((q, t, cs), src) => csv.row(q, t, cs.mkString("+"), src) }
      csv.close()
      used.map(u => u._1._2 -> u._1._3).distinct.sortBy(g => (g._1, g._2.mkString("+")))
    case other => throw new IllegalArgumentException(s"--columnGroups $other")
  }

  private def workloadColumnGroups(db: String, queryNames: Seq[String], cbo: Boolean)
      : Seq[(String, String, Seq[String])] = {
    spark.sql(s"USE $db")
    spark.conf.set(SQLConf.CBO_ENABLED.key, cbo)
    spark.conf.set(SQLConf.PLAN_STATS_ENABLED.key, cbo)
    spark.conf.set(SQLConf.JOIN_REORDER_ENABLED.key, cbo)
    try queryNames.flatMap { q =>
      val plan = spark.sql(queryText(q)).queryExecution.optimizedPlan
      val nodes = plan.collectWithSubqueries { case p: LogicalPlan => p }
      // exprId -> (relation instance, table, column)
      val base = mutable.Map[ExprId, (Int, String, String)]()
      val aliasOf = mutable.Map[ExprId, ExprId]()
      nodes.zipWithIndex.foreach {
        case (r: LogicalRelation, i) if r.catalogTable.isDefined =>
          r.output.foreach(a => base(a.exprId) = (i, r.catalogTable.get.identifier.table, a.name))
        case (r: HiveTableRelation, i) =>
          r.output.foreach(a => base(a.exprId) = (i, r.tableMeta.identifier.table, a.name))
        case (p: Project, _) =>
          p.projectList.foreach {
            case al @ Alias(a: Attribute, _) => aliasOf(al.exprId) = a.exprId
            case _ =>
          }
        case _ =>
      }
      def resolve(id: ExprId, depth: Int = 0): Option[(Int, String, String)] =
        base.get(id).orElse {
          if (depth > 50) None else aliasOf.get(id).flatMap(resolve(_, depth + 1))
        }
      def group(keys: Seq[org.apache.spark.sql.catalyst.expressions.Expression])
          : Option[(String, Seq[String])] = {
        val resolved = keys.map {
          case a: Attribute => resolve(a.exprId)
          case _ => None
        }
        if (resolved.size >= 2 && resolved.forall(_.isDefined) &&
            resolved.flatten.map(r => (r._1, r._2)).distinct.size == 1) {
          // A group is a set of columns: one canonical order, whatever the join's key order.
          val cols = resolved.flatten.map(_._3).distinct.sorted
          if (cols.size >= 2) Some(resolved.head.get._2 -> cols) else None
        } else {
          None
        }
      }
      // GROUP BY: the grouping columns of each base relation instance, when there are >= 2.
      def groupingGroups(keys: Seq[org.apache.spark.sql.catalyst.expressions.Expression])
          : Seq[(String, Seq[String])] = {
        keys.flatMap {
          case a: Attribute => resolve(a.exprId)
          case _ => None
        }.groupBy(r => (r._1, r._2)).toSeq.flatMap { case ((_, table), cols) =>
          val cs = cols.map(_._3).distinct.sorted
          if (cs.size >= 2) Some(table -> cs) else None
        }
      }
      nodes.flatMap {
        case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) =>
          Seq(group(leftKeys), group(rightKeys)).flatten
        case a: Aggregate => groupingGroups(a.groupingExpressions)
        case _ => Nil
      }.distinct.map { case (t, cs) => (q, t, cs) }
    } finally {
      Seq(SQLConf.CBO_ENABLED, SQLConf.PLAN_STATS_ENABLED, SQLConf.JOIN_REORDER_ENABLED)
        .foreach(c => spark.conf.unset(c.key))
      // Planning resolved and cached these relations, file listings included, possibly while
      // the load phase had the shared table directories empty. Never let a later phase reuse them.
      spark.sessionState.catalog.invalidateAllCachedTables()
    }
  }

  /** (query, table, column, "join" | "filter") for every base column a join or filter uses. */
  private def workloadColumns(db: String, queryNames: Seq[String])
      : Seq[(String, String, String, String)] = {
    spark.sql(s"USE $db")
    spark.conf.set(SQLConf.CBO_ENABLED.key, false)
    queryNames.flatMap { q =>
      val plan = spark.sql(queryText(q)).queryExecution.optimizedPlan
      val nodes = plan.collectWithSubqueries { case p: LogicalPlan => p }
      val base = mutable.Map[ExprId, (String, String)]()
      val aliasOf = mutable.Map[ExprId, ExprId]()
      nodes.foreach {
        case r: LogicalRelation if r.catalogTable.isDefined =>
          r.output.foreach(a => base(a.exprId) = (r.catalogTable.get.identifier.table, a.name))
        case r: HiveTableRelation =>
          r.output.foreach(a => base(a.exprId) = (r.tableMeta.identifier.table, a.name))
        case p: Project =>
          p.projectList.foreach {
            case al @ Alias(a: Attribute, _) => aliasOf(al.exprId) = a.exprId
            case _ =>
          }
        case a: Aggregate =>
          a.aggregateExpressions.foreach {
            case al @ Alias(x: Attribute, _) => aliasOf(al.exprId) = x.exprId
            case _ =>
          }
        case _ =>
      }
      def resolve(id: ExprId, depth: Int = 0): Option[(String, String)] = base.get(id).orElse {
        if (depth > 50) None else aliasOf.get(id).flatMap(resolve(_, depth + 1))
      }
      nodes.flatMap {
        case j: Join => j.condition.toSeq.flatMap(_.references).map(_ -> "join")
        case f: Filter => f.condition.references.toSeq.map(_ -> "filter")
        case _ => Nil
      }.flatMap { case (a, role) => resolve(a.exprId).map { case (t, c) => (q, t, c, role) } }
        .distinct
    }
  }

  private def queryText(q: String): String = {
    val in = Thread.currentThread().getContextClassLoader.getResourceAsStream(s"tpcds/$q.sql")
    require(in != null, s"tpcds/$q.sql not found on the classpath")
    try Source.fromInputStream(in, "UTF-8").mkString finally in.close()
  }

  /** Runs `body` in a job group and cancels it after the timeout. */
  private def runWithTimeout(group: String)(body: => Array[Row]): (Long, String, Array[Row]) = {
    implicit val ec: scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global
    val sc = spark.sparkContext
    val start = System.nanoTime()
    val f = Future {
      sc.setJobGroup(group, group, interruptOnCancel = true)
      try body finally sc.clearJobGroup()
    }
    try {
      val rows = ThreadUtils.awaitResult(f, opts.queryTimeoutSec.seconds)
      ((System.nanoTime() - start) / 1000000, "ok", rows)
    } catch {
      case _: TimeoutException =>
        sc.cancelJobGroup(group)
        Thread.sleep(2000)
        ((System.nanoTime() - start) / 1000000, "timeout", Array.empty)
      case NonFatal(e) =>
        logWarning(s"$group failed", e)
        ((System.nanoTime() - start) / 1000000, "error:" + e.getClass.getSimpleName, Array.empty)
    }
  }

  /**
   * Order-insensitive checksum of a result. Doubles and decimals are rounded to 2 places, since
   * different join and aggregation orders legitimately change floating-point rounding.
   */
  private def checksum(rows: Array[Row]): String = {
    def norm(v: Any): String = v match {
      case null => "null"
      case d: Double => f"$d%.2f"
      case f: Float => f"${f.toDouble}%.2f"
      case b: java.math.BigDecimal => b.setScale(2, java.math.RoundingMode.HALF_UP).toPlainString
      case other => other.toString
    }
    val h = rows.map(r => r.toSeq.map(norm).mkString("|").hashCode.toLong & 0xffffffffL).sum
    java.lang.Long.toHexString(h)
  }

  private def unwrap(plan: SparkPlan): SparkPlan = plan match {
    case a: AdaptiveSparkPlanExec => unwrap(a.executedPlan)
    case s: QueryStageExec => unwrap(s.plan)
    case r: ReusedExchangeExec => unwrap(r.child)
    case other => other
  }

  private def side(b: org.apache.spark.sql.catalyst.optimizer.BuildSide): String =
    b.toString.stripPrefix("Build")

  /** Join tree with strategy and build side, over scanned table names. */
  private def signature(plan: SparkPlan): String = unwrap(plan) match {
    case j: BroadcastHashJoinExec =>
      s"BHJ[${side(j.buildSide)}](${signature(j.left)},${signature(j.right)})"
    case j: SortMergeJoinExec => s"SMJ(${signature(j.left)},${signature(j.right)})"
    case j: ShuffledHashJoinExec =>
      s"SHJ[${side(j.buildSide)}](${signature(j.left)},${signature(j.right)})"
    case j: BroadcastNestedLoopJoinExec => s"BNLJ(${signature(j.left)},${signature(j.right)})"
    case j: CartesianProductExec => s"CART(${signature(j.left)},${signature(j.right)})"
    case s: FileSourceScanLike => s.tableIdentifier.map(_.table).getOrElse("scan")
    case p =>
      val parts = p.children.map(signature).filter(_.nonEmpty)
      if (parts.size <= 1) parts.mkString else parts.mkString("{", ",", "}")
  }

  private def joinCounts(plan: SparkPlan): Map[String, Int] = {
    val counts = mutable.Map[String, Int]().withDefaultValue(0)
    def walk(p: SparkPlan): Unit = {
      val u = unwrap(p)
      u match {
        case _: BroadcastHashJoinExec => counts("BHJ") += 1
        case _: SortMergeJoinExec => counts("SMJ") += 1
        case _: ShuffledHashJoinExec => counts("SHJ") += 1
        case _: BroadcastNestedLoopJoinExec => counts("BNLJ") += 1
        case _: CartesianProductExec => counts("CART") += 1
        case _ =>
      }
      u.children.foreach(walk)
    }
    walk(plan)
    counts.toMap.withDefaultValue(0)
  }

  private def writePlanFile(
      aqe: Boolean, arm: String, q: String, withStats: String, plan: SparkPlan): Unit = {
    val dir = new File(s"${opts.resultsDir}/plans/aqe=$aqe/$arm")
    dir.mkdirs()
    Files.write(Paths.get(dir.getPath, s"$q.txt"),
      (withStats + "\n\n== Executed plan ==\n" + unwrap(plan).treeString)
        .getBytes(StandardCharsets.UTF_8))
  }

  // ---------------------------------------------------------------------------------------------
  // Phase: estimates
  // ---------------------------------------------------------------------------------------------

  /**
   * Estimated vs actual rows per operator, AQE off, so the executed plan is the plan CBO chose.
   * The estimate is the optimizer's `stats.rowCount` for the operator's logical link (None when
   * CBO is off or a node has no row count); the actual is the `numOutputRows` SQL metric.
   * Writes `estimates.csv` and an annotated plan tree per query and arm under `estimates/`.
   */
  private def estimates(): Unit = {
    resetCadence(enabled = false)
    val csv = new Csv("estimates.csv", "arm,query,ms,node,depth,operator,est_rows,actual_rows," +
      "q_error,est_bytes,data_bytes,detail")
    val estArms = arms.filter(a => opts.estimateArms.contains(a.name))
    for (arm <- estArms) {
      log(s"estimates: ${arm.name}")
      spark.catalog.clearCache()
      spark.sessionState.catalog.invalidateAllCachedTables()
      spark.sql(s"USE ${arm.db}")
      spark.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, false)
      spark.conf.set(SQLConf.CBO_ENABLED.key, arm.cbo)
      spark.conf.set(SQLConf.PLAN_STATS_ENABLED.key, arm.cbo)
      spark.conf.set(SQLConf.JOIN_REORDER_ENABLED.key, arm.cbo)
      selectedQueries.foreach { q =>
        val df = spark.sql(queryText(q))
        val (ms, status, _) = runWithTimeout(s"est-${arm.name}-$q") { df.collect() }
        if (status != "ok") {
          csv.row(arm.name, q, ms, "", "", status, "", "", "", "", "", "")
        } else {
          val tree = new StringBuilder(s"$q ${arm.name} (AQE off): $ms ms\n\n")
          var nodeId = 0
          def walk(p: SparkPlan, depth: Int): Unit = p match {
            case w: org.apache.spark.sql.execution.WholeStageCodegenExec => walk(w.child, depth)
            case i: org.apache.spark.sql.execution.InputAdapter => walk(i.child, depth)
            case r: ReusedExchangeExec =>
              tree.append("  " * depth + s"ReusedExchange (see ${r.child.nodeName})\n")
            case _ =>
              nodeId += 1
              val actual = p.metrics.get("numOutputRows").map(_.value)
              val stats = p.logicalLink.flatMap(l => scala.util.Try(l.stats).toOption)
              val est = stats.flatMap(_.rowCount)
              val estBytes = stats.map(_.sizeInBytes)
              val dataBytes = p.metrics.get("dataSize").map(_.value)
              val qErr = (est, actual) match {
                case (Some(e), Some(a)) =>
                  val (x, y) = (math.max(e.toDouble, 1.0), math.max(a.toDouble, 1.0))
                  f"${math.max(x / y, y / x)}%.1f"
                case _ => ""
              }
              val detail = operatorDetail(p)
              csv.row(arm.name, q, ms, nodeId, depth, p.nodeName, est.getOrElse(""),
                actual.getOrElse(""), qErr, estBytes.getOrElse(""), dataBytes.getOrElse(""),
                detail)
              def fmt(v: Option[Any]): String = v.map {
                case b: BigInt => f"${b.toDouble}%.3g"
                case l: Long => f"${l.toDouble}%.3g"
                case o => o.toString
              }.getOrElse("-")
              tree.append("  " * depth + s"#$nodeId ${p.nodeName} est=${fmt(est)} " +
                s"act=${fmt(actual)}" + (if (qErr.nonEmpty) s" q=$qErr" else "") +
                dataBytes.map(b => f" data=${b / 1048576.0}%.1fMB").getOrElse("") +
                (if (detail.nonEmpty) s"  $detail" else "") + "\n")
              p.children.foreach(walk(_, depth + 1))
          }
          walk(df.queryExecution.executedPlan, 0)
          val dir = new File(s"${opts.resultsDir}/estimates/${arm.name}")
          dir.mkdirs()
          Files.write(Paths.get(dir.getPath, s"$q.txt"),
            tree.toString.getBytes(StandardCharsets.UTF_8))
        }
        log(s"estimates ${arm.name} $q: $ms ms ($status)")
      }
    }
    csv.close()
  }

  private def operatorDetail(p: SparkPlan): String = {
    def short(s: String): String = if (s.length > 120) s.take(117) + "..." else s
    p match {
      case j: BroadcastHashJoinExec =>
        s"${j.joinType} build=${side(j.buildSide)} keys=" +
          short(j.leftKeys.map(_.sql).mkString(",") + " = " + j.rightKeys.map(_.sql).mkString(","))
      case j: ShuffledHashJoinExec =>
        s"${j.joinType} build=${side(j.buildSide)} keys=" +
          short(j.leftKeys.map(_.sql).mkString(",") + " = " + j.rightKeys.map(_.sql).mkString(","))
      case j: SortMergeJoinExec =>
        s"${j.joinType} keys=" +
          short(j.leftKeys.map(_.sql).mkString(",") + " = " + j.rightKeys.map(_.sql).mkString(","))
      case j: BroadcastNestedLoopJoinExec => s"${j.joinType} cond=${short(j.condition.toString)}"
      case s: FileSourceScanLike => s.tableIdentifier.map(_.table).getOrElse("scan")
      case f: org.apache.spark.sql.execution.FilterExec => short(f.condition.sql)
      case _ => ""
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Phase: overhead
  // ---------------------------------------------------------------------------------------------

  private case class WriteConfig(name: String, enabled: Boolean, maxColumns: Int,
      columns: String, lgK: Int, groups: String = "")

  private def overhead(): Unit = {
    resetCadence(enabled = false)
    spark.sql(s"DROP DATABASE IF EXISTS $OverheadDb CASCADE")
    deletePath(s"${opts.storeRoot}/$OverheadDb")
    spark.sql(s"CREATE DATABASE $OverheadDb LOCATION '${opts.dbLocation(OverheadDb)}'")

    val ss = spark.read.parquet(s"${opts.raw}/store_sales")
    val dates = rawPartitionValues("store_sales", "ss_sold_date_sk")
    val tenth = dates(dates.size * 9 / 10)
    // Narrow: store_sales (23 columns, all numeric), the whole table, then a 10% slice appended.
    val narrowBase = ss.where(s"ss_sold_date_sk < $tenth")
    val narrowSlice = ss.where(s"ss_sold_date_sk >= $tenth")
    // Wide: `wideCopies` copies of store_sales' columns, every other copy cast to string, on a
    // ~third of the rows.
    val third = dates(dates.size / 3)
    val wideCols = (0 until opts.wideCopies).flatMap { k =>
      ss.columns.map { c =>
        if (k % 2 == 0) s"`$c` AS `${c}_$k`" else s"CAST(`$c` AS STRING) AS `${c}_$k`"
      }
    }
    val wideAll = ss.where(s"ss_sold_date_sk < $third").selectExpr(wideCols: _*)
    val wideBase = wideAll.where(s"ss_sold_date_sk_0 < ${dates(dates.size * 3 / 10)}")
    val wideSlice = wideAll.where(s"ss_sold_date_sk_0 >= ${dates(dates.size * 3 / 10)}")
    // Selected columns: store_sales' join and filter columns in the selected queries (or its
    // join keys if column selection is off), as usage-based selection would pick them.
    val ssSelected = selectedColumns.flatMap(_.get("store_sales")).filter(_.nonEmpty)
      .getOrElse(ss.columns.filter(_.endsWith("_sk")).toSeq)
    val narrowKeys = ssSelected.mkString(",")
    val wideKeys = ssSelected.map(c => s"${c}_0").mkString(",")
    // store_sales' workload column groups, which the selected configuration also collects.
    val ssGroups = selectedColumnGroups.filter(_._1 == "store_sales").map(_._2)
    val narrowGroups = ssGroups.map(_.mkString("+")).mkString(",")
    val wideGroups = ssGroups.map(_.map(c => s"${c}_0").mkString("+")).mkString(",")
    log(s"overhead: selected configuration column groups: $narrowGroups")

    val shapes = Seq(
      ("narrow", narrowBase, narrowSlice, narrowKeys, narrowGroups),
      ("wide", wideBase, wideSlice, wideKeys, wideGroups))
    val csv = new Csv("overhead.csv",
      "shape,config,rep,op,wall_ms,executor_cpu_ms,tracked_columns,sketch_bytes,sidecar_bytes," +
        "job_ms")
    shapes.foreach { case (shape, base, slice, keys, groups) =>
      val configs = Seq(
        WriteConfig("off", enabled = false, 1000, "", 12),
        WriteConfig("scalars_only", enabled = true, 0, "", 12),
        WriteConfig("selected_lgK12", enabled = true, 1000, keys, 12, groups),
        WriteConfig("all_lgK12", enabled = true, 1000, "", 12),
        WriteConfig("all_lgK10", enabled = true, 1000, "", 10))
      val table = s"$OverheadDb.${shape}_t"
      // Warm-up write so the first measured configuration doesn't pay JIT and file-cache costs.
      writeOnce(table, base, slice, configs.head)
      (1 to opts.overheadReps).foreach { rep =>
        // Rotate the order each repetition so drift over time doesn't favor one configuration.
        val ordered = configs.drop(rep % configs.size) ++ configs.take(rep % configs.size)
        ordered.foreach { cfg =>
          val r = writeOnce(table, base, slice, cfg)
          csv.row(shape, cfg.name, rep, "overwrite", r.overwriteMs, r.overwriteCpuMs,
            r.trackedColumns, r.sketchBytes, r.sidecarBytes, r.overwriteJobMs)
          csv.row(shape, cfg.name, rep, "append", r.appendMs, r.appendCpuMs,
            r.trackedColumns, r.sketchBytes, r.sidecarBytes, r.appendJobMs)
          log(s"overhead $shape ${cfg.name} rep $rep: overwrite ${r.overwriteMs} ms, " +
            s"append ${r.appendMs} ms")
        }
      }
    }
    csv.close()
    resetCadence(enabled = false)
  }

  private case class WriteResult(overwriteMs: Long, overwriteCpuMs: Long, appendMs: Long,
      appendCpuMs: Long, trackedColumns: Int, sketchBytes: Long, sidecarBytes: Long,
      overwriteJobMs: Long, appendJobMs: Long)

  private def writeOnce(
      table: String,
      base: org.apache.spark.sql.DataFrame,
      slice: org.apache.spark.sql.DataFrame,
      cfg: WriteConfig): WriteResult = {
    resetCadence(enabled = false)
    spark.sql(s"DROP TABLE IF EXISTS $table")
    val ident = spark.sessionState.sqlParser.parseTableIdentifier(table)
    deletePath(s"${opts.storeRoot}/${ident.database.get}/${ident.table}")
    spark.sql(s"CREATE TABLE $table (${base.schema.toDDL}) USING parquet")
    resetCadence(enabled = cfg.enabled)
    spark.conf.set(SQLConf.CADENCE_STATS_MAX_COLUMNS.key, cfg.maxColumns.toString)
    spark.conf.set(SQLConf.CADENCE_STATS_COLUMNS.key, cfg.columns)
    spark.conf.set(SQLConf.CADENCE_STATS_NDV_LG_K.key, cfg.lgK.toString)
    spark.conf.set(SQLConf.CADENCE_STATS_COLUMN_GROUPS.key, cfg.groups)
    base.createOrReplaceTempView("cadence_overhead_base")
    slice.createOrReplaceTempView("cadence_overhead_slice")
    val (owMs, owCpu, owJob) = timedCpuJobs(
      spark.sql(s"INSERT OVERWRITE TABLE $table SELECT * FROM cadence_overhead_base"))
    val (apMs, apCpu, apJob) = timedCpuJobs(
      spark.sql(s"INSERT INTO $table SELECT * FROM cadence_overhead_slice"))
    val store = new CadenceStatsStore(opts.storeRoot, spark.sessionState.newHadoopConf())
    val stats = store.read(CadenceTableId(ident.database.get, ident.table))
    val sketchBytes = stats.map(s => (s.columns.values.map(_.sketchBase64) ++
      s.columnGroups.values.map(_.sketchBase64)).map { b64 =>
      if (b64.isEmpty) 0L else Base64.getDecoder.decode(b64).length.toLong
    }.sum).getOrElse(0L)
    val sidecar = new Path(s"${opts.storeRoot}/${ident.database.get}/${ident.table}/stats.json")
    val sidecarFs = sidecar.getFileSystem(spark.sessionState.newHadoopConf())
    if (cfg.enabled) {
      require(stats.isDefined, s"Cadence did not maintain $table under ${cfg.name}")
    }
    resetCadence(enabled = false)
    WriteResult(owMs, owCpu, apMs, apCpu, stats.map(_.columns.size).getOrElse(0), sketchBytes,
      if (sidecarFs.exists(sidecar)) sidecarFs.getFileStatus(sidecar).getLen else 0L,
      owJob, apJob)
  }

  // ---------------------------------------------------------------------------------------------
  // Summary
  // ---------------------------------------------------------------------------------------------

  private def writeSummary(): Unit = {
    val out = new StringBuilder
    out ++= s"# Cadence TPC-DS laptop benchmark, run ${opts.runId}\n\n"
    out ++= readText("environment.txt").map(e => s"```\n$e```\n\n").getOrElse("")
    readCsv("load.csv").foreach { rows =>
      val overwrite = rows.filter(_("op") == "overwrite").map(_("ms").toLong).sum
      val appends = rows.filter(_("op") == "append")
      val tracked = readCsv("columns.csv").map(_.map(r => s"${r("table")}.${r("column")}")
        .distinct.size)
      out ++= "## Load (Cadence on, lgK 12, " + tracked.map(n => s"$n workload-selected data " +
        "columns plus partition columns)").getOrElse("all supported columns)") + "\n\n"
      out ++= f"- Initial load (24 tables, INSERT OVERWRITE): $overwrite%,d ms\n"
      out ++= f"- Daily appends: ${appends.size} statements over ${opts.appendDays} days, " +
        f"${appends.map(_("ms").toLong).sum}%,d ms total\n"
      readCsv("load_check.csv").foreach { c =>
        val bad = c.filterNot(_("match") == "true")
        out ++= s"- Mirrored row count equals count(*): ${c.size - bad.size}/${c.size} tables" +
          (if (bad.nonEmpty) s" (MISMATCH: ${bad.map(_("table")).mkString(", ")})" else "") +
          "\n"
      }
      out ++= "\n(Load wall-clock includes writing the data. It is not Cadence's overhead; " +
        "see the overhead section.)\n\n"
    }
    readCsv("analyze.csv").foreach { rows =>
      def total(db: String): Long = rows.filter(_.get("db").forall(_ == db)).map(_("ms").toLong).sum
      out ++= "## ANALYZE (arms 3 and 5)\n\n"
      out ++= f"- FOR ALL COLUMNS, 24 tables: ${total(AnalyzedDb)}%,d ms\n"
      out ++= f"- FOR the columns Cadence tracks, 24 tables: ${total(AnalyzedSelDb)}%,d ms\n"
      out ++= "- This cost recurs every time statistics are refreshed; Cadence's is paid inside " +
        "each write.\n\n"
    }
    readCsv("statsdiff.csv").foreach(rows => out ++= statsDiffSummary(rows))
    readCsv("queries.csv").foreach(rows => out ++= querySummary(rows))
    readCsv("overhead.csv").foreach(rows => out ++= overheadSummary(rows))
    Files.write(Paths.get(opts.resultsDir, "summary.md"),
      out.toString.getBytes(StandardCharsets.UTF_8))
    log(s"summary written to ${opts.resultsDir}/summary.md")
  }

  private def statsDiffSummary(rows: Seq[Map[String, String]]): String = {
    val sb = new StringBuilder("## Cadence statistics vs ANALYZE vs exact\n\n")
    val rc = rows.filter(_("metric") == "rowCount")
    val rcMatch = rc.count(r => r("analyze") == r("cadence"))
    sb ++= s"- Row count equal to ANALYZE: $rcMatch/${rc.size} tables\n"
    val tracked = rows.filter(r => r("metric") == "nullCount" && r("cadence").nonEmpty)
    sb ++= s"- Columns with Cadence statistics: ${tracked.size}/" +
      s"${rows.count(_("metric") == "nullCount")}\n"
    val ndv = rows.filter(r => r("metric") == "distinctCount" && r("exact").nonEmpty)
    def stats(col: String): String = {
      val errs = ndv.map(_(col)).filter(_.nonEmpty).map(_.toDouble).sorted
      if (errs.isEmpty) {
        "n/a"
      } else {
        val p = (q: Double) => errs(math.min(errs.size - 1, (q * errs.size).toInt))
        f"median ${p(0.5) * 100}%.2f%%, p95 ${p(0.95) * 100}%.2f%%, max ${errs.last * 100}%.2f%%" +
          f", >10%%: ${errs.count(_ > 0.10)}/${errs.size}"
      }
    }
    sb ++= s"- NDV relative error vs exact, Cadence (theta lgK 12): ${stats("cadence_rel_err")}\n"
    sb ++= s"- NDV relative error vs exact, ANALYZE (HLL++): ${stats("analyze_rel_err")}\n"
    Seq("nullCount", "min", "max", "avgLen", "maxLen").foreach { m =>
      val both = rows.filter(r => r("metric") == m && r("analyze").nonEmpty &&
        r("cadence").nonEmpty)
      val diff = both.filterNot(r => r("analyze") == r("cadence"))
      sb ++= s"- $m equal to ANALYZE: ${both.size - diff.size}/${both.size}" +
        (if (diff.nonEmpty) {
          " (differ: " + diff.take(6).map(r =>
            s"${r("table")}.${r("column")} ${r("analyze")} vs ${r("cadence")}").mkString("; ") +
            (if (diff.size > 6) "; ..." else "") + ")"
        } else "") + "\n"
    }
    sb ++= "\n"
    sb.toString
  }

  private def querySummary(rows: Seq[Map[String, String]]): String = {
    val sb = new StringBuilder("## Read side: all arms, same files\n\n")
    val best = rows.groupBy(r => (r("aqe"), r("arm"), r("query"))).map { case (k, rs) =>
      val ok = rs.filter(_("status") == "ok").map(_("ms").toLong)
      k -> (if (ok.nonEmpty) Some(ok.min) else None)
    }
    val results = readCsv("results.csv").getOrElse(Nil)
      .map(r => (r("aqe"), r("arm"), r("query")) -> r("checksum")).toMap
    val plans = readCsv("plans.csv").getOrElse(Nil)
      .map(r => (r("aqe"), r("arm"), r("query")) -> r("signature")).toMap
    val queriesRun = rows.map(_("query")).distinct
    rows.map(_("aqe")).distinct.sorted.reverse.foreach { aqe =>
      val armNames = armsFor(aqe == "true").map(_.name)
      val complete = queriesRun.filter(q => armNames.forall(a => best.get((aqe, a, q))
        .exists(_.isDefined)))
      sb ++= s"### AQE ${if (aqe == "true") "on" else "off"}\n\n"
      sb ++= s"Queries completed by all arms run (${armNames.mkString(", ")}): " +
        s"${complete.size}/${queriesRun.size}. " +
        "Times are best of the iterations, in ms.\n\n"
      sb ++= "| Arm | Total (ms) | Geomean (ms) | Faster than arm1 by >10% | " +
        "Slower than arm1 by >10% | Plan differs from arm3 | Result differs from arm1 |\n"
      sb ++= "|---|---|---|---|---|---|---|\n"
      armNames.foreach { a =>
        val ts = complete.map(q => best((aqe, a, q)).get.toDouble)
        val total = ts.sum.toLong
        val geo = if (ts.isEmpty) 0.0 else math.exp(ts.map(t => math.log(math.max(t, 1))).sum /
          ts.size)
        val base = complete.map(q => best((aqe, armNames.head, q)).get.toDouble)
        val faster = ts.zip(base).count { case (t, b) => t < b * 0.9 }
        val slower = ts.zip(base).count { case (t, b) => t > b * 1.1 }
        val planDiff = complete.count(q =>
          plans.get((aqe, a, q)) != plans.get((aqe, "arm3_cbo_analyze", q)))
        val resultDiff = complete.count(q =>
          results.get((aqe, a, q)) != results.get((aqe, armNames.head, q)))
        sb ++= f"| $a | $total%,d | $geo%.0f | $faster | $slower | $planDiff | $resultDiff |\n"
      }
      val failures = rows.filter(r => r("aqe") == aqe && r("status") != "ok")
      if (failures.nonEmpty) {
        sb ++= "\nFailures: " + failures.map(r => s"${r("arm")}/${r("query")} ${r("status")}")
          .distinct.mkString(", ") + "\n"
      }
      // AQE-off passes may run a subset of arms; sort by arm3 when present, else the last arm.
      val sortArm = if (armNames.contains("arm3_cbo_analyze")) "arm3_cbo_analyze" else armNames.last
      sb ++= s"\nPer query (ms), sorted by $sortArm vs ${armNames.head} change:\n\n"
      val hasArm4 = armNames.contains("arm4_cbo_cadence")
      val hasArm5 = armNames.contains("arm5_cbo_analyze_sel")
      sb ++= s"| Query | ${armNames.mkString(" | ")} |" +
        (if (hasArm4) " arm4 plan = arm3 plan |" else "") +
        (if (hasArm4 && hasArm5) " arm4 plan = arm5 plan |" else "") + "\n"
      sb ++= "|---" * (armNames.size + 1 + (if (hasArm4) 1 else 0) +
        (if (hasArm4 && hasArm5) 1 else 0)) + "|\n"
      complete.sortBy(q => best((aqe, sortArm, q)).get.toDouble /
        math.max(best((aqe, armNames.head, q)).get, 1)).foreach { q =>
        val cells = armNames.map(a => f"${best((aqe, a, q)).get}%,d")
        val same = plans.get((aqe, "arm4_cbo_cadence", q)) ==
          plans.get((aqe, "arm3_cbo_analyze", q))
        val same5 = plans.get((aqe, "arm4_cbo_cadence", q)) ==
          plans.get((aqe, "arm5_cbo_analyze_sel", q))
        sb ++= s"| $q | ${cells.mkString(" | ")} |" +
          (if (hasArm4) s" ${if (same) "yes" else "**no**"} |" else "") +
          (if (hasArm4 && hasArm5) s" ${if (same5) "yes" else "**no**"} |" else "") + "\n"
      }
      sb ++= "\n"
    }
    sb.toString
  }

  private def overheadSummary(rows: Seq[Map[String, String]]): String = {
    val sb = new StringBuilder("## Write overhead (Cadence on vs off, same write)\n\n")
    sb ++= "Median of the repetitions. Overhead is relative to `off` for the same shape and " +
      "operation. Budget: 5% default, 10% hard ceiling (design v2 section 2.3). Append includes " +
      "the table listing for the change token.\n\n"
    sb ++= "| Shape | Op | Config | Tracked cols | Wall (ms) | Wall overhead | " +
      "Executor CPU (ms) | CPU overhead | Job (ms) | Driver after jobs (ms) | Sketch bytes | " +
      "Sidecar bytes |\n"
    sb ++= "|---|---|---|---|---|---|---|---|---|---|---|---|\n"
    def median(xs: Seq[Long]): Long = {
      val s = xs.sorted
      if (s.isEmpty) 0L else s(s.size / 2)
    }
    rows.groupBy(r => (r("shape"), r("op"))).toSeq.sortBy(_._1).foreach { case ((shape, op), rs) =>
      val byCfg = rs.groupBy(_("config"))
      val offWall = median(byCfg.getOrElse("off", Nil).map(_("wall_ms").toLong))
      val offCpu = median(byCfg.getOrElse("off", Nil).map(_("executor_cpu_ms").toLong))
      Seq("off", "scalars_only", "selected_lgK12", "all_lgK12", "all_lgK10").foreach { c =>
        byCfg.get(c).foreach { xs =>
          val wall = median(xs.map(_("wall_ms").toLong))
          val cpu = median(xs.map(_("executor_cpu_ms").toLong))
          // Older runs have no job_ms column.
          val jobs = xs.flatMap(_.get("job_ms")).filter(_.nonEmpty).map(_.toLong)
          val job = if (jobs.isEmpty) "" else f"${median(jobs)}%,d"
          val driver = if (jobs.isEmpty) {
            ""
          } else {
            f"${median(xs.map(x => x("wall_ms").toLong - x("job_ms").toLong))}%,d"
          }
          def pct(v: Long, b: Long): String =
            if (b <= 0 || c == "off") "" else f"${(v - b) * 100.0 / b}%+.1f%%"
          sb ++= f"| $shape | $op | $c | ${xs.head("tracked_columns")} | $wall%,d | " +
            s"${pct(wall, offWall)} | " + f"$cpu%,d | ${pct(cpu, offCpu)} | $job | $driver | " +
            s"${xs.head("sketch_bytes")} | ${xs.head("sidecar_bytes")} |\n"
        }
      }
    }
    sb ++= "\n"
    sb.toString
  }

  // ---------------------------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------------------------

  private def partitionColumn(table: String): Option[String] =
    tablePartitionColumns.get(table).flatMap(_.headOption).map(_.stripPrefix("`")
      .stripSuffix("`"))

  private def catalogRowCount(db: String, table: String): String =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(table, Some(db)))
      .stats.flatMap(_.rowCount).map(_.toString).getOrElse("")

  private def resetCadence(enabled: Boolean): Unit = {
    spark.conf.set(SQLConf.CADENCE_STATS_ENABLED.key, enabled)
    spark.conf.set(SQLConf.CADENCE_STATS_MAX_COLUMNS.key, "1000")
    spark.conf.set(SQLConf.CADENCE_STATS_COLUMNS.key, "")
    spark.conf.set(SQLConf.CADENCE_STATS_COLUMN_GROUPS.key, "")
    spark.conf.set(SQLConf.CADENCE_STATS_NDV_LG_K.key, "12")
  }

  private def timed(body: => Any): Long = {
    val start = System.nanoTime()
    body
    (System.nanoTime() - start) / 1000000
  }

  private object CpuListener extends SparkListener {
    val cpuNs = new AtomicLong()
    // Summed wall time of Spark jobs, so a write's driver-side time (planning, commit, Cadence's
    // combine and commit) is wall minus this. Writes run their jobs one at a time.
    val jobMs = new AtomicLong()
    private val jobStart = new java.util.concurrent.ConcurrentHashMap[Int, Long]()
    override def onTaskEnd(e: SparkListenerTaskEnd): Unit = {
      if (e.taskMetrics != null) cpuNs.addAndGet(e.taskMetrics.executorCpuTime)
    }
    override def onJobStart(e: org.apache.spark.scheduler.SparkListenerJobStart): Unit =
      jobStart.put(e.jobId, e.time)
    override def onJobEnd(e: org.apache.spark.scheduler.SparkListenerJobEnd): Unit =
      Option(jobStart.remove(e.jobId)).foreach(s => jobMs.addAndGet(e.time - s))
  }

  /** Wall-clock, executor CPU (summed over tasks) and Spark job time of `body`. */
  private def timedCpu(body: => Any): (Long, Long) = {
    val (ms, cpu, _) = timedCpuJobs(body)
    (ms, cpu)
  }

  private def timedCpuJobs(body: => Any): (Long, Long, Long) = {
    spark.sparkContext.listenerBus.waitUntilEmpty()
    CpuListener.cpuNs.set(0)
    CpuListener.jobMs.set(0)
    val ms = timed(body)
    spark.sparkContext.listenerBus.waitUntilEmpty()
    (ms, CpuListener.cpuNs.get() / 1000000, CpuListener.jobMs.get())
  }

  private def deletePath(path: String): Unit = {
    val p = new Path(path)
    p.getFileSystem(spark.sessionState.newHadoopConf()).delete(p, true)
  }

  private def writeEnvironment(): Unit = {
    val rt = Runtime.getRuntime
    val env =
      s"""run id:        ${opts.runId}
         |master:        ${spark.sparkContext.master} (driver ${rt.availableProcessors()} cores)
         |executors:     ${spark.sparkContext.getExecutorMemoryStatus.size - 1} registered,
         |               ${spark.conf.getOption("spark.executor.instances").getOrElse("?")} x
         |               ${spark.conf.getOption("spark.executor.cores").getOrElse("?")} cores x
         |               ${spark.conf.getOption("spark.executor.memory").getOrElse("?")}
         |driver heap:   ${rt.maxMemory() / (1L << 20)} MB
         |java:          ${System.getProperty("java.version")}
         |spark:         ${org.apache.spark.SPARK_VERSION}
         |data:          ${opts.raw}
         |SPARK_TESTING: ${sys.env.getOrElse("SPARK_TESTING", "unset")}
         |options:       $opts
         |""".stripMargin
    Files.write(Paths.get(opts.resultsDir, "environment.txt"),
      env.getBytes(StandardCharsets.UTF_8))
  }

  private def log(msg: String): Unit = {
    // scalastyle:off println
    println(s"[cadence-bench ${LocalDateTime.now.format(DateTimeFormatter.ISO_LOCAL_TIME)}] $msg")
    // scalastyle:on println
  }

  // scalastyle:off println
  /** Append-only CSV in the results directory. Values are quoted when needed. */
  private class Csv(name: String, header: String) {
    private val file = new File(opts.resultsDir, name)
    private val w = new PrintWriter(file, "UTF-8")
    w.println(header)
    w.flush()
    def row(values: Any*): Unit = {
      w.println(values.map { v =>
        val s = String.valueOf(v)
        if (s.exists(c => c == ',' || c == '"' || c == '\n')) {
          "\"" + s.replace("\"", "\"\"") + "\""
        } else {
          s
        }
      }.mkString(","))
      w.flush()
    }
    def close(): Unit = w.close()
  }
  // scalastyle:on println

  private def readText(name: String): Option[String] = {
    val f = new File(opts.resultsDir, name)
    if (f.exists()) Some(new String(Files.readAllBytes(f.toPath), StandardCharsets.UTF_8))
    else None
  }

  private def readCsv(name: String): Option[Seq[Map[String, String]]] = readText(name).map {
    text =>
      val lines = parseCsv(text)
      val header = lines.head
      lines.tail.filter(_.size == header.size).map(l => header.zip(l).toMap)
  }

  private def parseCsv(text: String): Seq[Seq[String]] = {
    val rows = mutable.ArrayBuffer[Seq[String]]()
    var row = mutable.ArrayBuffer[String]()
    val cell = new StringBuilder
    var inQuotes = false
    var i = 0
    while (i < text.length) {
      val c = text.charAt(i)
      if (inQuotes) {
        if (c == '"' && i + 1 < text.length && text.charAt(i + 1) == '"') {
          cell += '"'
          i += 1
        } else if (c == '"') {
          inQuotes = false
        } else {
          cell += c
        }
      } else {
        c match {
          case '"' => inQuotes = true
          case ',' => row += cell.toString; cell.clear()
          case '\n' =>
            row += cell.toString; cell.clear()
            rows += row.toSeq; row = mutable.ArrayBuffer[String]()
          case _ => cell += c
        }
      }
      i += 1
    }
    if (cell.nonEmpty || row.nonEmpty) {
      row += cell.toString
      rows += row.toSeq
    }
    rows.toSeq
  }

  @scala.annotation.tailrec
  private def parseArgs(args: List[String], o: Opts): Opts = args match {
    case Nil => o
    case "--root" :: v :: t => parseArgs(t, o.copy(root = v))
    case "--raw" :: v :: t => parseArgs(t, o.copy(raw = v))
    case "--runId" :: v :: t => parseArgs(t, o.copy(runId = v))
    case "--phases" :: v :: t => parseArgs(t, o.copy(phases = v.split(",").toSeq))
    case "--appendDays" :: v :: t => parseArgs(t, o.copy(appendDays = v.toInt))
    case "--iterations" :: v :: t => parseArgs(t, o.copy(iterations = v.toInt))
    case "--aqeModes" :: v :: t =>
      parseArgs(t, o.copy(aqeModes = v.split(",").map(_.toBoolean).toSeq))
    case "--queries" :: v :: t => parseArgs(t, o.copy(queries = v.split(",").toSeq))
    case "--statsColumns" :: v :: t => parseArgs(t, o.copy(statsColumns = v))
    case "--columnGroups" :: v :: t => parseArgs(t, o.copy(columnGroups = v))
    case "--aqe" :: v :: t =>
      parseArgs(t, o.copy(aqeModes = v.split(",").toSeq.map(_.toLowerCase(Locale.ROOT) match {
        case "on" | "true" => true
        case _ => false
      })))
    case "--aqeOffArms" :: v :: t => parseArgs(t, o.copy(aqeOffArms = v.split(",").toSeq))
    case "--timeoutSec" :: v :: t => parseArgs(t, o.copy(queryTimeoutSec = v.toInt))
    case "--exactNdv" :: v :: t => parseArgs(t, o.copy(exactNdv = v.toBoolean))
    case "--overheadReps" :: v :: t => parseArgs(t, o.copy(overheadReps = v.toInt))
    case "--wideCopies" :: v :: t => parseArgs(t, o.copy(wideCopies = v.toInt))
    case "--master" :: v :: t => parseArgs(t, o.copy(master = v))
    case "--dataRoot" :: v :: t => parseArgs(t, o.copy(dataRoot = Some(v.stripSuffix("/"))))
    case "--dbSuffix" :: v :: t => parseArgs(t, o.copy(dbSuffix = v))
    case "--estimateArms" :: v :: t => parseArgs(t, o.copy(estimateArms = v.split(",").toSeq))
    case other :: _ => throw new IllegalArgumentException(s"unknown argument $other")
  }
}
