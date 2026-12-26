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

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, ExternalCatalogUtils}
import org.apache.spark.sql.catalyst.catalog.CatalogTypes.TablePartitionSpec
import org.apache.spark.sql.connector.write._
import org.apache.spark.sql.sources.{AlwaysTrue, EqualNullSafe, Filter}

import org.apache.kyuubi.spark.connector.hive.{HiveTableCatalog, KyuubiHiveConnectorException}

case class HiveWriteBuilder(
    sparkSession: SparkSession,
    catalogTable: CatalogTable,
    info: LogicalWriteInfo,
    hiveTableCatalog: HiveTableCatalog) extends WriteBuilder with SupportsOverwrite
  with SupportsDynamicOverwrite {

  private var forceOverwrite = false
  private var overwriteSpec: Option[TablePartitionSpec] = None
  private val parts = catalogTable.partitionColumnNames

  override def build(): Write = {
    HiveWrite(
      sparkSession,
      catalogTable,
      info,
      hiveTableCatalog,
      forceOverwrite,
      dynamicPartitionSpec(),
      overwriteSpec)
  }

  // Spark uses null-safe equality for each static key in INSERT OVERWRITE ... PARTITION.
  // Hive Load cannot replace individual rows within a partition.
  private def partitionSpec(filters: Array[Filter]): Option[TablePartitionSpec] = {
    if (filters.length == 1 && filters.head == AlwaysTrue) return Some(Map.empty)
    if (parts.isEmpty || filters.isEmpty) return None

    val resolver = sparkSession.sessionState.conf.resolver
    val spec = filters.collect {
      case EqualNullSafe(key, value) if parts.exists(resolver(_, key)) =>
        val partValue = Option(value).map(_.toString).filter(_.nonEmpty)
        key.toLowerCase(Locale.ROOT) ->
          partValue.getOrElse(ExternalCatalogUtils.DEFAULT_PARTITION_NAME)
    }.toMap
    if (spec.size == filters.length) Some(spec) else None
  }

  override def canOverwrite(filters: Array[Filter]): Boolean = partitionSpec(filters).isDefined

  override def overwrite(filters: Array[Filter]): WriteBuilder = {
    val spec = partitionSpec(filters)
    if (spec.isEmpty) {
      throw KyuubiHiveConnectorException("Hive does not support overwrite by this expression.")
    }
    overwriteSpec = spec
    forceOverwrite = true
    this
  }

  override def overwriteDynamicPartitions(): WriteBuilder = {
    overwriteSpec = None
    forceOverwrite = true
    this
  }

  private def dynamicPartitionSpec(): Map[String, Option[String]] = {
    var partSpec = Map.empty[String, Option[String]]
    parts.foreach(p => partSpec = partSpec.updated(p, None))
    partSpec
  }
}
