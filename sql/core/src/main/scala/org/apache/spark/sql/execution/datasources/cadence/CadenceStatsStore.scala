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

import java.io.{FileNotFoundException, IOException}
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.security.UserGroupInformation
import org.json4s.{Formats, NoTypeHints}
import org.json4s.jackson.Serialization

import org.apache.spark.internal.Logging

/**
 * The Cadence sidecar store (design section 8), reduced to what a POC needs: one small JSON file
 * per table holding the scalar statistics and the NDV sketches together, no generations, no
 * manifest, no `CURRENT` pointer and no rollback. `root` accepts any scheme Hadoop's FileSystem
 * API understands (`file://`, `hdfs://`, `s3a://`, ...), so the same code path works whether the
 * sidecar lives on a laptop or in a cluster's HDFS.
 *
 * Layout:
 * {{{
 *   <root>/<database>/<table>/stats.json
 * }}}
 *
 * A real implementation adds immutable generations plus an atomic `CURRENT` pointer so a reader
 * never observes a half-written update (design 8.2/8.3); this POC writes to a temp file and
 * renames over the target, which is good enough to avoid a reader seeing a truncated file but
 * is not a substitute for that design.
 */
class CadenceStatsStore(root: String, hadoopConf: Configuration) extends Logging {

  /** Milliseconds the last [[write]] spent in create/write/close, delete and rename. */
  @volatile var lastWriteTimings: (Long, Long, Long) = (0L, 0L, 0L)

  private implicit val formats: Formats = Serialization.formats(NoTypeHints)

  private def tablePath(tableId: CadenceTableId): Path =
    new Path(new Path(new Path(root, tableId.database), tableId.table), "stats.json")

  /**
   * The stored statistics, or `None` if there are none or they cannot be read. An unreadable
   * sidecar (corrupt, from an incompatible version, or deleted between the existence check and
   * the open by a concurrent writer) is treated as absent: the caller then declines to merge,
   * which is always safe.
   */
  def read(tableId: CadenceTableId): Option[CadenceTableStats] = {
    val path = tablePath(tableId)
    try {
      val fs = CadenceStatsStore.fileSystem(path, hadoopConf)
      if (!fs.exists(path)) {
        None
      } else {
        val in = fs.open(path)
        try {
          val json = new String(in.readAllBytes(), StandardCharsets.UTF_8)
          Some(Serialization.read[CadenceTableStats](json))
        } finally {
          in.close()
        }
      }
    } catch {
      case _: FileNotFoundException => None
      case NonFatal(e) =>
        logWarning(s"Cadence: failed to read stats sidecar at $path, treating as absent", e)
        None
    }
  }

  def write(tableId: CadenceTableId, stats: CadenceTableStats): Unit = {
    val path = tablePath(tableId)
    val fs = CadenceStatsStore.fileSystem(path, hadoopConf)
    fs.mkdirs(path.getParent)
    val tmpPath = new Path(path.getParent, s".stats.json.tmp.${java.util.UUID.randomUUID()}")
    val t0 = System.nanoTime()
    val out = fs.create(tmpPath, true)
    try {
      out.write(Serialization.write(stats).getBytes(StandardCharsets.UTF_8))
    } finally {
      out.close()
    }
    val t1 = System.nanoTime()
    var t2 = t1
    try {
      fs.delete(path, false)
      t2 = System.nanoTime()
      if (!fs.rename(tmpPath, path)) {
        throw new IOException(s"Cadence: rename $tmpPath -> $path failed")
      }
    } finally {
      fs.delete(tmpPath, false)
    }
    lastWriteTimings =
      ((t1 - t0) / 1000000, (t2 - t1) / 1000000, (System.nanoTime() - t2) / 1000000)
  }

  def delete(tableId: CadenceTableId): Unit = {
    val path = tablePath(tableId)
    val fs = CadenceStatsStore.fileSystem(path, hadoopConf)
    fs.delete(path, false)
  }
}

object CadenceStatsStore {

  /**
   * HDFS client settings for the store's own small files. An HDFS `close()` asks the NameNode to
   * complete the file; if the DataNode has not reported the block yet, the client sleeps
   * `locateFollowingBlock.initial.delay.ms` (default 400 ms) before asking again, doubling each
   * time. For a sidecar of a few hundred KB that sleep is most of the write, and it lands on the
   * user's commit path, so retry sooner and more often. Total patience stays similar
   * (20 ms doubling over 10 tries is about 20 s; the default is 400 ms over 5 tries, about 12 s).
   */
  private[cadence] val ClientOverrides: Map[String, String] = Map(
    "dfs.client.block.write.locateFollowingBlock.initial.delay.ms" -> "20",
    "dfs.client.block.write.locateFollowingBlock.retries" -> "10")

  private val cache = new ConcurrentHashMap[(String, UserGroupInformation), FileSystem]()

  /**
   * A FileSystem with [[ClientOverrides]] applied, one per scheme, authority and user. A
   * dedicated instance is needed because `Path.getFileSystem` returns the process-wide cached
   * client, whose configuration was fixed by whoever created it first.
   *
   * Keyed like Hadoop's own FileSystem cache: by the caller's `UserGroupInformation` (equal when
   * it wraps the same login or proxy subject), not just the user name, so a session acting as
   * another user, or one whose credentials were renewed, never reuses a client created for a
   * different subject.
   */
  private[cadence] def fileSystem(path: Path, hadoopConf: Configuration): FileSystem = {
    val uri = path.getFileSystem(hadoopConf).getUri
    val key = (s"${uri.getScheme}://${uri.getAuthority}", UserGroupInformation.getCurrentUser)
    cache.computeIfAbsent(key, _ => {
      val conf = new Configuration(hadoopConf)
      ClientOverrides.foreach { case (k, v) => conf.set(k, v) }
      FileSystem.newInstance(uri, conf)
    })
  }
}
