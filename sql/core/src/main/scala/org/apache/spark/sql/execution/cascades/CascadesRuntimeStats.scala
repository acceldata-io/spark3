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

import java.util.IdentityHashMap
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

import org.apache.spark.internal.Logging
import org.apache.spark.scheduler.{SparkListener, SparkListenerApplicationEnd}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, Literal, PredicateHelper}
import org.apache.spark.sql.catalyst.optimizer.cascades.CascadesObservedStats
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.TreePattern
import org.apache.spark.sql.connector.read.SupportsReportStatistics
import org.apache.spark.sql.execution.adaptive.QueryStageExec
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.internal.SQLConf

/**
 * Driver-local history of AQE stage output (row count and bytes), keyed by a logical shape.
 *
 * The shape names tables, filters, and join keys, and ignores expression ids. A scan key also
 * includes a data version: Parquet file size, Hive stats plus partition spec, or the Iceberg
 * table version and snapshot. A new version does not reuse the old count. Plans that contain
 * LIMIT are not stored, so a one-row probe cannot overwrite the card for the real query.
 *
 * Cascades reads the values through [[CascadesObservedStats]] on the next compile.
 * When [[SQLConf.CASCADES_RUNTIME_STATS_PATH]] is set, the same map is loaded from that
 * directory on the first lookup and new samples are written as one file when the
 * application stops. Lookups do not read the filesystem.
 */
object CascadesRuntimeStats extends PredicateHelper with Logging {

  private val MaxSamples = 8

  private val store = new ConcurrentHashMap[String, Samples]()
  // sizeInBytes lists every data file. Join reorder looks a shape up many times,
  // so each scan's file size is computed once per driver.
  private val scanBytesCache = new ConcurrentHashMap[String, java.lang.Long]()
  private val scanSigCache = new ConcurrentHashMap[String, String]()
  private val signatureCache = new IdentityHashMap[LogicalPlan, String]()
  private val loaded = new AtomicBoolean(false)
  private val listenerRegistered = new AtomicBoolean(false)
  private val json = new ObjectMapper()
  @volatile private var savedPath: String = _
  @volatile private var savedConf: Configuration = _
  @volatile private var savedAppId: String = _

  /** Registers the applier and the shape lookup with Catalyst. Idempotent. */
  def ensureInstalled(): Unit = {
    CascadesObservedStats.install(applyObserved)
    CascadesObservedStats.installLookup(lookupObserved)
  }

  ensureInstalled()

  /**
   * Records the output of a materialized AQE stage. Failures are ignored so a stats bookkeeping
   * error cannot fail the query.
   */
  def recordStage(stage: QueryStageExec): Unit = {
    try {
      if (!enabled) {
        return
      }
      stage.logicalLink.foreach { logical =>
        record(logical, stage.getRuntimeStatistics)
      }
    } catch {
      case NonFatal(e) =>
        logDebug(s"Cascades skipped runtime stats: ${e.getMessage}")
    }
  }

  /** Stores `stats` for `plan` when the shape is eligible. Visible to tests. */
  private[sql] def record(plan: LogicalPlan, stats: Statistics): Unit = {
    if (!enabled || plan.containsPattern(TreePattern.LIMIT)) {
      return
    }
    ensureLoaded()
    val rows = stats.rowCount match {
      case Some(rowCount) if rowCount >= 0 && rowCount.isValidLong => rowCount.toLong
      case _ => return
    }
    if (!stats.sizeInBytes.isValidLong || stats.sizeInBytes < 0) {
      return
    }
    val bytes = stats.sizeInBytes.toLong
    // Statistics.DUMMY uses Long.MaxValue and must not become a real size.
    if (bytes == Long.MaxValue) {
      return
    }
    val key = signature(plan)
    store.computeIfAbsent(key, _ => new Samples()).add(rows, math.max(1L, bytes))
    logDebug(s"Cascades recorded runtime stats $key rows=$rows bytes=$bytes")
  }

  /**
   * Observed stats for `plan`'s shape. Used by [[LogicalPlan.stats]] so a copied node still
   * reports the cardinality recorded for that shape.
   */
  private[sql] def lookupObserved(plan: LogicalPlan): Option[Statistics] = {
    // The first compile has an empty store. Skip the shape walk so planning cost is unchanged
    // until a stage has actually been recorded.
    if (!enabled || plan.containsPattern(TreePattern.LIMIT)) {
      None
    } else {
      ensureLoaded()
      if (store.isEmpty) {
        None
      } else {
        val samples = store.get(signature(plan))
        if (samples == null) None else Some(samples.toStats)
      }
    }
  }

  /** Tags operators in `plan` whose shape was observed on an earlier query. */
  private[sql] def applyObserved(plan: LogicalPlan): Unit = {
    if (!enabled) {
      return
    }
    ensureLoaded()
    if (store.isEmpty) {
      return
    }
    // Earlier optimizer batches may have cached file-size estimates on these nodes.
    plan.invalidateStatsCache()
    plan.foreach { node =>
      lookupObserved(node).foreach { stats =>
        node.setTagValue(CascadesObservedStats.TAG, stats)
      }
    }
  }

  private[sql] def clear(): Unit = {
    store.clear()
    scanBytesCache.clear()
    scanSigCache.clear()
    signatureCache.synchronized { signatureCache.clear() }
    loaded.set(false)
  }

  /** Writes samples recorded in this process. Called at application end and from tests. */
  private[sql] def flush(): Unit = {
    val session = SparkSession.getActiveSession.orNull
    if (session == null) {
      return
    }
    val path = session.sessionState.conf.cascadesRuntimeStatsPath
    if (path == null || path.isEmpty) {
      return
    }
    val sc = session.sparkContext
    writeNewSamples(path, sc.hadoopConfiguration, sc.applicationId)
  }

  private[sql] def numEntries: Int = store.size()

  private[sql] def signatureOf(plan: LogicalPlan): String = signature(plan)

  private def enabled: Boolean = {
    val conf = SQLConf.get
    conf.cascadesOptimizerEnabled && conf.cascadesRuntimeStatsEnabled
  }

  /**
   * Loads the shared directory once per driver and registers a flush on application end.
   * A missing directory or a read error leaves the in-memory map unchanged.
   */
  private def ensureLoaded(): Unit = {
    val session = SparkSession.getActiveSession.orNull
    if (session == null) {
      return
    }
    val path = session.sessionState.conf.cascadesRuntimeStatsPath
    if (path == null || path.isEmpty) {
      return
    }
    val sc = session.sparkContext
    if (listenerRegistered.compareAndSet(false, true)) {
      savedPath = path
      savedConf = new Configuration(sc.hadoopConfiguration)
      savedAppId = sc.applicationId
      sc.addSparkListener(new SparkListener {
        override def onApplicationEnd(applicationEnd: SparkListenerApplicationEnd): Unit = {
          try {
            writeNewSamples(savedPath, savedConf, savedAppId)
          } catch {
            case NonFatal(e) =>
              logWarning(s"Cascades could not write runtime stats to $savedPath", e)
          }
        }
      })
    }
    if (!loaded.compareAndSet(false, true)) {
      return
    }
    try {
      readSamples(path, sc.hadoopConfiguration)
    } catch {
      case NonFatal(e) =>
        logWarning(s"Cascades could not read runtime stats from $path", e)
    }
  }

  private def readSamples(dir: String, conf: Configuration): Unit = {
    val path = new Path(dir)
    val fs = path.getFileSystem(conf)
    if (!fs.exists(path)) {
      return
    }
    val files = fs.listStatus(path).filter { status =>
      status.isFile && status.getPath.getName.endsWith(".json")
    }.sortBy(_.getPath.getName)
    files.foreach { status =>
      val stream = fs.open(status.getPath)
      try {
        val source = scala.io.Source.fromInputStream(stream, "UTF-8")
        try {
          source.getLines().foreach(parseLine)
        } finally {
          source.close()
        }
      } finally {
        stream.close()
      }
    }
  }

  private def parseLine(line: String): Unit = {
    val trimmed = line.trim
    if (trimmed.isEmpty) {
      return
    }
    val node = json.readTree(trimmed)
    val key = text(node, "k")
    if (key == null || key.isEmpty) {
      return
    }
    val rows = longs(node.get("rows"))
    val bytes = longs(node.get("bytes"))
    val n = math.min(rows.length, bytes.length)
    if (n == 0) {
      return
    }
    val samples = store.computeIfAbsent(key, _ => new Samples())
    var i = 0
    while (i < n) {
      samples.add(rows(i), math.max(1L, bytes(i)), persisted = true)
      i += 1
    }
  }

  private def text(node: JsonNode, field: String): String = {
    val value = node.get(field)
    if (value == null || value.isNull) null else value.asText()
  }

  private def longs(node: JsonNode): Array[Long] = {
    if (node == null || !node.isArray) {
      return Array.empty
    }
    val values = new Array[Long](node.size())
    var i = 0
    while (i < node.size()) {
      values(i) = node.get(i).asLong()
      i += 1
    }
    values
  }

  private def writeNewSamples(dir: String, conf: Configuration, appId: String): Unit = {
    val lines = new ArrayBuffer[String]()
    val pending = new ArrayBuffer[(Samples, Int)]()
    val it = store.entrySet().iterator()
    while (it.hasNext) {
      val entry = it.next()
      val (count, pairs) = entry.getValue.peekFresh()
      if (count > 0) {
        val node = json.createObjectNode()
        node.put("k", entry.getKey)
        val rows = node.putArray("rows")
        val bytes = node.putArray("bytes")
        pairs.foreach { case (rowCount, sizeInBytes) =>
          rows.add(rowCount)
          bytes.add(sizeInBytes)
        }
        lines += json.writeValueAsString(node)
        pending += ((entry.getValue, count))
      }
    }
    if (lines.isEmpty) {
      return
    }
    val path = new Path(dir)
    val fs = path.getFileSystem(conf)
    fs.mkdirs(path)
    val safeApp = appId.replaceAll("[^A-Za-z0-9_.-]", "_")
    val name = s"${System.currentTimeMillis()}-$safeApp.json"
    val tmp = new Path(path, name + ".tmp")
    val dest = new Path(path, name)
    val out = fs.create(tmp, false)
    try {
      lines.foreach { line =>
        out.write(line.getBytes("UTF-8"))
        out.write('\n')
      }
      out.hflush()
    } finally {
      out.close()
    }
    if (!fs.rename(tmp, dest)) {
      fs.delete(tmp, false)
      throw new java.io.IOException(s"Could not rename runtime stats file to $dest")
    }
    pending.foreach { case (samples, count) => samples.commitFresh(count) }
  }

  /**
   * Cardinality-preserving wrappers share the child's key, so a project or sort is recorded
   * as the filter or join that actually produced the rows.
   */
  private def signature(plan: LogicalPlan): String = signatureCache.synchronized {
    val hit = signatureCache.get(plan)
    if (hit != null) {
      hit
    } else {
      val built = uncachedSignature(plan)
      signatureCache.put(plan, built)
      built
    }
  }

  private def uncachedSignature(plan: LogicalPlan): String = plan match {
    case s: SubqueryAlias => signature(s.child)
    case p: Project => signature(p.child)
    case s: Sort => signature(s.child)
    case r: RepartitionOperation => signature(r.child)
    case stage: LogicalQueryStage => signature(stage.logicalPlan)
    case f: Filter =>
      s"Filter(${predSig(f.condition)})[${signature(f.child)}]"
    case j: Join =>
      val cond = j.condition.map(predSig).getOrElse("")
      s"Join(${j.joinType.sql},$cond)[${signature(j.left)}|${signature(j.right)}]"
    case a: Aggregate =>
      val groups = a.groupingExpressions.map(exprSig).sorted.mkString(",")
      s"Agg($groups)[${signature(a.child)}]"
    case other => leafSignature(other)
  }

  private def cachedScanBytes(name: String)(compute: => Long): Long = {
    val hit = scanBytesCache.get(name)
    if (hit != null) {
      hit.longValue()
    } else {
      val computed = scanBytesCache.computeIfAbsent(name, (_: String) => {
        java.lang.Long.valueOf(compute)
      })
      computed.longValue()
    }
  }

  private def leafSignature(plan: LogicalPlan): String = plan match {
    case relation: LogicalRelation =>
      val name = relation.catalogTable.map(_.identifier.unquotedString).getOrElse {
        relation.relation match {
          case hadoop: HadoopFsRelation =>
            hadoop.location.rootPaths.map(_.toString).sorted.mkString(",")
          case other => other.toString
        }
      }
      val cached = scanSigCache.get(name)
      if (cached != null) {
        cached
      } else {
        val bytes = cachedScanBytes(name)(relation.relation.sizeInBytes)
        val sig = s"scan:$name#$bytes"
        scanSigCache.put(name, sig)
        sig
      }

    case hive: HiveTableRelation =>
      val name = hive.tableMeta.identifier.unquotedString
      val parts = hive.prunedPartitions.map { partitions =>
        partitions.map { part =>
          part.spec.toSeq.sortBy(_._1).map { case (k, v) => s"$k=$v" }.mkString(",")
        }.sorted.mkString(";")
      }.getOrElse("*")
      val version = hive.tableMeta.stats.map { stats =>
        s"${stats.sizeInBytes}:${stats.rowCount.getOrElse(-1)}"
      }.orElse(hive.tableStats.map(stats => s"${stats.sizeInBytes}")).getOrElse("0")
      s"hive:$name#$parts#$version"

    case v2: DataSourceV2ScanRelation =>
      val name = v2.relation.name
      val travel = v2.relation.timeTravelSpec.map(_.toString).getOrElse("")
      val version = Option(v2.relation.table.version()).getOrElse("")
      val reported = v2.scan match {
        case reporter: SupportsReportStatistics =>
          val stats = reporter.estimateStatistics()
          val size = if (stats.sizeInBytes().isPresent) stats.sizeInBytes().getAsLong else -1L
          val rows = if (stats.numRows().isPresent) stats.numRows().getAsLong else -1L
          s"$size:$rows"
        case _ =>
          "na"
      }
      s"v2:$name#$travel#$version#$reported"

    case leaf: LeafNode =>
      val cols = leaf.output.map(attrName).mkString(",")
      s"leaf:${leaf.nodeName}:$cols"

    case other =>
      val children = other.children.map(signature).mkString("|")
      s"${other.nodeName}($children)"
  }

  private def predSig(expression: Expression): String = {
    splitConjunctivePredicates(expression).map(exprSig).sorted.mkString(" AND ")
  }

  private def exprSig(expression: Expression): String = expression match {
    case attribute: Attribute => attrName(attribute)
    case literal: Literal => "lit:" + String.valueOf(literal.value)
    case other =>
      other.nodeName + other.children.map(exprSig).mkString("(", ",", ")")
  }

  private def attrName(attribute: Attribute): String = {
    val qualifier = attribute.qualifier.map(_.toLowerCase(java.util.Locale.ROOT)).mkString(".")
    val name = attribute.name.toLowerCase(java.util.Locale.ROOT)
    if (qualifier.isEmpty) name else s"$qualifier.$name"
  }

  private def median(values: Seq[Long]): Long = {
    val sorted = values.sorted
    sorted(sorted.length / 2)
  }

  private final class Samples {
    private val rows = new ArrayBuffer[Long]
    private val bytes = new ArrayBuffer[Long]
    // How many of the newest samples were recorded in this process and not yet written.
    private var fresh: Int = 0

    def add(rowCount: Long, sizeInBytes: Long, persisted: Boolean = false): Unit = synchronized {
      if (rows.size == MaxSamples) {
        val droppingFresh = fresh == rows.size
        rows.remove(0)
        bytes.remove(0)
        if (droppingFresh) {
          fresh -= 1
        }
      }
      rows += rowCount
      bytes += sizeInBytes
      if (!persisted) {
        fresh += 1
      }
    }

    def peekFresh(): (Int, Seq[(Long, Long)]) = synchronized {
      if (fresh <= 0) {
        (0, Nil)
      } else {
        val n = math.min(fresh, rows.size)
        val start = rows.size - n
        (n, (start until rows.size).map(i => (rows(i), bytes(i))))
      }
    }

    def commitFresh(count: Int): Unit = synchronized {
      fresh = math.max(0, fresh - count)
    }

    def toStats: Statistics = synchronized {
      Statistics(
        sizeInBytes = median(bytes.toSeq),
        rowCount = Some(median(rows.toSeq)),
        isRuntime = true)
    }
  }
}
