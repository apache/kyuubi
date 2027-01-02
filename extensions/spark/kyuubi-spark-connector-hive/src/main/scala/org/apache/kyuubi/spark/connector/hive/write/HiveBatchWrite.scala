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

class HiveBatchWrite(
    sparkSession: SparkSession,
    table: CatalogTable,
    hiveTableCatalog: HiveTableCatalog,
    tmpLocation: Option[Path],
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
    fileBatchWrite.commit(messages)

    val results = messages.map(_.asInstanceOf[WriteTaskResult])
    val writtenPaths: Set[String] =
      results.map(_.summary.updatedPartitions).reduceOption(_ ++ _).getOrElse(Set.empty)

    try {
      commitToMetastore(writtenPaths)
    } finally {
      // Attempt to delete the staging directory and the inclusive files. If failed, the files are
      // expected to be dropped at the normal termination of VM since deleteOnExit is used.
      deleteExternalTmpPath(hadoopConf)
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
    fileBatchWrite.abort(messages)
  }

  override def useCommitCoordinator(): Boolean = fileBatchWrite.useCommitCoordinator()

  protected def deleteExternalTmpPath(hadoopConf: Configuration): Unit = {
    // Attempt to delete the staging directory and the inclusive files. If failed, the files are
    // expected to be dropped at the normal termination of VM since deleteOnExit is used.
    try {
      tmpLocation.foreach { path =>
        val fs = path.getFileSystem(hadoopConf)
        if (fs.delete(path, true)) {
          // If we successfully delete the staging directory, remove it from FileSystem's cache.
          fs.cancelDeleteOnExit(path)
        }
      }
    } catch {
      case NonFatal(e) =>
        val stagingDir = hadoopConf.get("hive.exec.stagingdir", ".hive-staging")
        logWarning(s"Unable to delete staging directory: $stagingDir.\n" + e)
    }
  }

  private def commitToMetastore(writtenParts: Set[String]): Unit = {
    val numDynamicPartitions = table.partitionColumnNames.size
    val partitionSpec = table.partitionColumnNames.map(colName => colName -> "").toMap

    if (dynamicPartition.isEmpty) {
      externalCatalog.loadTable(
        table.database,
        table.identifier.table,
        tmpLocation.get.toString, // TODO: URI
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
        // A registered partition is overwritten by Hive at its registered location, which may be
        // a custom location rather than the default path constructed below. Delete the default
        // path only when the partition is not registered.
        val existingPartition = externalCatalog.getPartitionOption(
          table.database,
          table.identifier.table,
          updatedPartitionSpec)
        if (existingPartition.isEmpty) {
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
    }

    externalCatalog.loadDynamicPartitions(
      db = table.database,
      table = table.identifier.table,
      tmpLocation.get.toString,
      partitionSpec,
      overwrite,
      numDynamicPartitions)
  }
}
