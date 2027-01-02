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

package org.apache.kyuubi.spark.connector.hive.write

import java.util.Locale

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.hive.conf.HiveConf
import org.apache.spark.internal.Logging
import org.apache.spark.internal.io.FileCommitProtocol
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog._
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.connector.write.{BatchWrite, DataWriterFactory, PhysicalWriteInfo, WriterCommitMessage}
import org.apache.spark.sql.execution.datasources.{WriteJobDescription, WriteTaskResult}
import org.apache.spark.sql.execution.datasources.v2.FileBatchWrite
import org.apache.spark.sql.hive.kyuubi.connector.HiveBridgeHelper.toSQLValue
import org.apache.spark.sql.types.StringType

import org.apache.kyuubi.spark.connector.hive.{HiveConnectorUtils, HiveTableCatalog, KyuubiHiveConnectorException}
import org.apache.kyuubi.spark.connector.hive.write.HiveWriteHelper.HiveStagingPaths

class HiveBatchWrite(
    sparkSession: SparkSession,
    table: CatalogTable,
    hiveTableCatalog: HiveTableCatalog,
    stagingPaths: HiveStagingPaths,
    dynamicPartition: Map[String, Option[String]],
    overwrite: Boolean,
    hadoopConf: Configuration,
    fileBatchWrite: FileBatchWrite,
    externalCatalog: ExternalCatalog,
    description: WriteJobDescription,
    committer: FileCommitProtocol) extends BatchWrite with Logging {

  override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory = {
    FileWriterFactory(description, committer)
  }

  override def commit(messages: Array[WriterCommitMessage]): Unit = {
    // If the file commit fails, Spark calls abort. Keep staging intact for the committer to use
    // during rollback before we remove it in abort's finally block.
    fileBatchWrite.commit(messages)

    val results = messages.map(_.asInstanceOf[WriteTaskResult])
    val writtenPaths: Set[String] =
      results.map(_.summary.updatedPartitions).reduceOption(_ ++ _).getOrElse(Set.empty)

    try {
      commitToMetastore(writtenPaths)
    } finally {
      deleteStagingDir()
    }

    // un-cache this table.
    hiveTableCatalog.catalog.invalidateCachedTable(table.identifier)

    val catalog = hiveTableCatalog.catalog
    if (sparkSession.sessionState.conf.autoSizeUpdateEnabled) {
      val newTable = catalog.getTableMetadata(table.identifier)
      val (newSize, _) =
        HiveConnectorUtils.calculateTotalSize(sparkSession, newTable, hiveTableCatalog)
      val newStats = CatalogStatistics(sizeInBytes = newSize)
      catalog.alterTableStats(table.identifier, Some(newStats))
    } else if (table.stats.nonEmpty) {
      catalog.alterTableStats(table.identifier, None)
    } else {
      // In other cases, we still need to invalidate the table relation cache.
      catalog.refreshTable(table.identifier)
    }

  }

  override def abort(messages: Array[WriterCommitMessage]): Unit = {
    try {
      fileBatchWrite.abort(messages)
    } finally {
      deleteStagingDir()
    }
  }

  override def useCommitCoordinator(): Boolean = fileBatchWrite.useCommitCoordinator()

  private def deleteStagingDir(): Unit = {
    val path = stagingPaths.stagingDir
    try {
      val fs = path.getFileSystem(hadoopConf)
      // Keep deleteOnExit as a fallback unless the staging directory is already gone.
      if (fs.delete(path, true) || !fs.exists(path)) {
        fs.cancelDeleteOnExit(path)
      } else {
        logWarning(s"Unable to delete staging directory: $path")
      }
    } catch {
      case NonFatal(e) => logWarning(s"Unable to delete staging directory: $path", e)
    }
  }

  private def commitToMetastore(writtenParts: Set[String]): Unit = {
    val numDynamicPartitions = table.partitionColumnNames.size
    val partitionSpec = table.partitionColumnNames.map(colName => colName -> "").toMap

    if (dynamicPartition.isEmpty) {
      externalCatalog.loadTable(
        table.database,
        table.identifier.table,
        stagingPaths.externalTmpPath.toString, // TODO: URI
        overwrite,
        isSrcLocal = false)
      return
    }

    if (overwrite && table.tableType == CatalogTableType.EXTERNAL) {
      val numWrittenParts = writtenParts.size
      val maxDynamicPartitionsKey = HiveConf.ConfVars.DYNAMICPARTITIONMAXPARTS.varname
      val maxDynamicPartitions = hadoopConf.getInt(
        maxDynamicPartitionsKey,
        HiveConf.ConfVars.DYNAMICPARTITIONMAXPARTS.defaultIntVal)
      if (numWrittenParts > maxDynamicPartitions) {
        throw KyuubiHiveConnectorException(
          s"Number of dynamic partitions created is $numWrittenParts, " +
            s"which is more than $maxDynamicPartitions. " +
            s"To solve this try to set $maxDynamicPartitionsKey " +
            s"to at least $numWrittenParts.")
      }
      // SPARK-29295: When insert overwrite to a Hive external table partition, if the
      // partition does not exist, Hive will not check if the external partition directory
      // exists or not before copying files. So if users drop the partition, and then do
      // insert overwrite to the same partition, the partition will have both old and new
      // data. We construct partition path. If the path exists, we delete it manually.
      writtenParts.foreach { partPath =>
        val dpMap = partPath.split("/").map { part =>
          val splitPart = part.split("=")
          assert(splitPart.size == 2, s"Invalid written partition path: $part")
          ExternalCatalogUtils.unescapePathName(splitPart(0)) ->
            ExternalCatalogUtils.unescapePathName(splitPart(1))
        }.toMap

        val caseInsensitiveDpMap = CaseInsensitiveMap(dpMap)

        // Lower-case the partition column names when reconstructing the path: the written
        // directory is lower-cased while the restored table.partitionColumnNames may keep the
        // original case, which would miss the directory on a case-sensitive FS. This alignment is
        // not observable with bundled Hive 2.3.10 (moveFile(replace=true) already deletes the
        // destination), so it is not covered by a test. See KYUUBI #6403.
        val updatedPartitionSpec = dynamicPartition.map {
          case (key, Some(null)) =>
            key.toLowerCase(Locale.ROOT) -> ExternalCatalogUtils.DEFAULT_PARTITION_NAME
          case (key, Some(value)) => key.toLowerCase(Locale.ROOT) -> value
          case (key, None) if caseInsensitiveDpMap.contains(key) =>
            key.toLowerCase(Locale.ROOT) -> caseInsensitiveDpMap(key)
          case (key, _) =>
            throw KyuubiHiveConnectorException(
              s"Dynamic partition key ${toSQLValue(key, StringType)} " +
                "is not among written partition paths.")
        }
        val partitionColumnNames = table.partitionColumnNames.map(_.toLowerCase(Locale.ROOT))
        val tablePath = new Path(table.location)
        val partitionPath = ExternalCatalogUtils.generatePartitionPath(
          updatedPartitionSpec,
          partitionColumnNames,
          tablePath)

        val fs = partitionPath.getFileSystem(hadoopConf)
        if (fs.exists(partitionPath)) {
          if (!fs.delete(partitionPath, true)) {
            throw KyuubiHiveConnectorException(s"Cannot remove partition directory " +
              s"'$partitionPath'")
          }
        }
      }
    }

    externalCatalog.loadDynamicPartitions(
      db = table.database,
      table = table.identifier.table,
      stagingPaths.externalTmpPath.toString,
      partitionSpec,
      overwrite,
      numDynamicPartitions)
  }
}
