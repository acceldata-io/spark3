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

import java.util.concurrent.ConcurrentHashMap

import scala.jdk.CollectionConverters._
import scala.language.existentials
import scala.util.control.NonFatal

import org.apache.hadoop.fs.FileStatus
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData
import org.apache.parquet.hadoop.util.HadoopInputFile

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap}
import org.apache.spark.sql.catalyst.plans.logical.{ColumnStat, LogicalPlan, Statistics}
import org.apache.spark.sql.execution.datasources.{
  HadoopFsRelation,
  LogicalRelation,
  PartitioningAwareFileIndex
}
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFileFormat, ParquetFooterReader}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.ThreadUtils

/**
 * Fills missing Parquet scan statistics before Cascades plans a join.
 *
 * Catalog `ANALYZE` already stores a HyperLogLog distinct count. This reader does not scan
 * column values to build another sketch. It reads footers only: the row count, and for an
 * integer column whose min/max domain is no larger than the row count, that domain as a
 * distinct-count stand-in. A sparse column (domain bigger than the number of rows) is left
 * without a distinct count so the join estimator does not treat max-min as NDV.
 */
object CascadesRelationStats extends Logging {

  private case class ColDomain(min: Long, max: Long, nulls: Long)
  private case class FileFooter(rows: Long, columns: Map[String, ColDomain])

  private val footerCache = new ConcurrentHashMap[String, FileFooter]()

  /** Attaches footer statistics onto Parquet [[LogicalRelation]]s that have no row count. */
  def attach(plan: LogicalPlan): LogicalPlan = {
    val conf = SQLConf.get
    if (!conf.cascadesOptimizerEnabled || !conf.cascadesParquetFooterStatsEnabled) {
      return plan
    }
    plan.foreach {
      case relation @ LogicalRelation(fs: HadoopFsRelation, _, _, _, _)
          if relation.stats.rowCount.isEmpty &&
            fs.fileFormat.isInstanceOf[ParquetFileFormat] =>
        try {
          read(fs, relation.output, conf).foreach { stats =>
            relation.setTagValue(LogicalRelation.CASCADES_RELATION_STATS, stats)
            relation.invalidateStatsCache()
          }
        } catch {
          case NonFatal(e) =>
            logWarning(
              s"Cascades skipped Parquet footer stats for ${fs.location.rootPaths}: " +
                e.getMessage)
        }
      case _ =>
    }
    plan
  }

  private def read(
      relation: HadoopFsRelation,
      output: Seq[Attribute],
      conf: SQLConf): Option[Statistics] = {
    val files = dataFiles(relation).filter(f => f.isFile && f.getLen > 0)
    if (files.isEmpty) {
      return None
    }
    val sample = sampleFiles(files, conf.cascadesParquetFooterStatsMaxFiles)
    val hadoopConf = relation.sparkSession.sessionState.newHadoopConf()
    val footers = ThreadUtils.parmap(sample, "cascades-parquet-footer", 8) { status =>
      readOne(status, hadoopConf)
    }.flatten
    if (footers.isEmpty) {
      return None
    }
    val sampleRows = footers.map(_.rows).sum
    val sampleBytes = sample.map(_.getLen).sum
    val totalBytes = files.map(_.getLen).sum
    val scale = if (sampleBytes <= 0) 1.0 else totalBytes.toDouble / sampleBytes.toDouble
    val rows = math.max(1L, (sampleRows.toDouble * scale).toLong)
    val columns = mergeColumns(footers.map(_.columns))
    val caseSensitive = conf.caseSensitiveAnalysis
    val attrStats = output.flatMap { attr =>
      columns.collectFirst {
        case (name, domain) if namesMatch(attr.name, name, caseSensitive) =>
          columnStat(attr.dataType, domain, rows, scale)
      }.flatten.map(attr -> _)
    }
    logDebug(s"Cascades Parquet footer stats: rows=$rows files=${files.size} " +
      s"sampled=${sample.size} columns=${attrStats.size}")
    Some(Statistics(
      sizeInBytes = relation.sizeInBytes,
      rowCount = Some(rows),
      attributeStats = AttributeMap(attrStats)))
  }

  private def dataFiles(relation: HadoopFsRelation): Seq[FileStatus] = {
    relation.location match {
      case index: PartitioningAwareFileIndex =>
        index.allFiles()
      case other =>
        other.listFiles(Nil, Nil).flatMap(_.files).map(_.fileStatus)
    }
  }

  private def sampleFiles(files: Seq[FileStatus], maxFiles: Int): Seq[FileStatus] = {
    if (files.size <= maxFiles) {
      files
    } else {
      val step = files.size.toDouble / maxFiles
      (0 until maxFiles).map(i => files(math.min(files.size - 1, (i * step).toInt)))
    }
  }

  private def readOne(
      status: FileStatus,
      hadoopConf: org.apache.hadoop.conf.Configuration): Option[FileFooter] = {
    val key = status.getPath.toString + ":" + status.getLen + ":" + status.getModificationTime
    val cached = footerCache.get(key)
    if (cached != null) {
      return Some(cached)
    }
    try {
      val input = HadoopInputFile.fromStatus(status, hadoopConf)
      val meta = ParquetFooterReader.readFooter(input, ParquetMetadataConverter.NO_FILTER)
      var rows = 0L
      val columns = scala.collection.mutable.HashMap.empty[String, ColDomain]
      meta.getBlocks.asScala.foreach { block =>
        rows += block.getRowCount
        block.getColumns.asScala.foreach { column =>
          domainOf(column).foreach { domain =>
            val name = column.getPath.toArray.headOption.getOrElse("")
            if (name.nonEmpty && column.getPath.toArray.length == 1) {
              columns.update(name, mergeDomain(columns.get(name), domain))
            }
          }
        }
      }
      val footer = FileFooter(rows, columns.toMap)
      footerCache.put(key, footer)
      Some(footer)
    } catch {
      case NonFatal(e) =>
        logDebug(s"Cascades could not read Parquet footer ${status.getPath}: ${e.getMessage}")
        None
    }
  }

  private def domainOf(column: ColumnChunkMetaData): Option[ColDomain] = {
    val stats = column.getStatistics
    if (stats == null || stats.isEmpty || !stats.hasNonNullValue) {
      return None
    }
    try {
      val min = asLong(stats.genericGetMin)
      val max = asLong(stats.genericGetMax)
      (min, max) match {
        case (Some(lo), Some(hi)) if hi >= lo =>
          val nulls = if (stats.isNumNullsSet) stats.getNumNulls else 0L
          Some(ColDomain(lo, hi, nulls))
        case _ => None
      }
    } catch {
      case NonFatal(_) => None
    }
  }

  private def asLong(value: Any): Option[Long] = value match {
    case v: java.lang.Integer => Some(v.longValue)
    case v: java.lang.Long => Some(v)
    case v: java.lang.Short => Some(v.longValue)
    case v: java.lang.Byte => Some(v.longValue)
    case _ => None
  }

  private def mergeColumns(parts: Seq[Map[String, ColDomain]]): Map[String, ColDomain] = {
    val merged = scala.collection.mutable.HashMap.empty[String, ColDomain]
    parts.foreach { columns =>
      columns.foreach { case (name, domain) =>
        merged.update(name, mergeDomain(merged.get(name), domain))
      }
    }
    merged.toMap
  }

  private def mergeDomain(existing: Option[ColDomain], next: ColDomain): ColDomain = {
    existing match {
      case Some(prev) =>
        ColDomain(
          math.min(prev.min, next.min),
          math.max(prev.max, next.max),
          prev.nulls + next.nulls)
      case None => next
    }
  }

  private def namesMatch(attr: String, column: String, caseSensitive: Boolean): Boolean = {
    if (caseSensitive) attr == column else attr.equalsIgnoreCase(column)
  }

  /**
   * Integer min/max is a distinct count only when the domain fits in the type and is not
   * larger than the table. A timestamp-like sparse key fails that test and is omitted.
   */
  private def columnStat(
      dataType: DataType,
      domain: ColDomain,
      rows: Long,
      scale: Double): Option[ColumnStat] = {
    val span = domain.max.toDouble - domain.min.toDouble + 1.0
    if (span <= 0 || span > rows.toDouble) {
      return None
    }
    val (minValue, maxValue) = dataType match {
      case IntegerType | DateType
          if domain.min >= Int.MinValue && domain.max <= Int.MaxValue =>
        (domain.min.toInt, domain.max.toInt)
      case LongType =>
        (domain.min, domain.max)
      case ShortType if domain.min >= Short.MinValue && domain.max <= Short.MaxValue =>
        (domain.min.toShort, domain.max.toShort)
      case ByteType if domain.min >= Byte.MinValue && domain.max <= Byte.MaxValue =>
        (domain.min.toByte, domain.max.toByte)
      case _ =>
        return None
    }
    val nulls = math.max(0L, (domain.nulls.toDouble * scale).toLong)
    val width = dataType.defaultSize.toLong
    Some(ColumnStat(
      distinctCount = Some(span.toLong),
      min = Some(minValue),
      max = Some(maxValue),
      nullCount = Some(math.min(rows, nulls)),
      avgLen = Some(width),
      maxLen = Some(width)))
  }
}
