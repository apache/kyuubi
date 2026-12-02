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
package org.apache.kyuubi.plugin.spark.authz.rule.rowfilter

import org.apache.hadoop.security.UserGroupInformation
import org.apache.spark.SparkContext
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.execution.{LeafExecNode, SparkPlan}
import org.apache.spark.sql.execution.datasources.v2.V2CommandExec

import org.apache.kyuubi.plugin.spark.authz.{ObjectType, OperationType}
import org.apache.kyuubi.plugin.spark.authz.ranger.{AccessRequest, AccessResource, AccessType, SparkRangerAdminPlugin}
import org.apache.kyuubi.plugin.spark.authz.util.AuthZUtils

trait FilteredShowObjectsExec extends V2CommandExec with LeafExecNode {
  def result: Array[InternalRow]
}

trait FilteredShowObjectsCheck {

  /**
   * The request to check for a row, or None if the row is shown without a check.
   */
  def toAccessRequest(r: InternalRow, ugi: UserGroupInformation): Option[AccessRequest]

  def filter(rows: Array[InternalRow], sc: SparkContext): Array[InternalRow] = {
    val ugi = AuthZUtils.getAuthzUgi(sc)
    FilteredShowObjects.filter(rows.toSeq, (r: InternalRow) => toAccessRequest(r, ugi)).toArray
  }
}

case class FilteredShowNamespaceExec(result: Array[InternalRow], output: Seq[Attribute])
  extends FilteredShowObjectsExec {
  override protected def run(): Seq[InternalRow] = result
}

object FilteredShowNamespaceExec extends FilteredShowObjectsCheck {
  def apply(delegated: SparkPlan, sc: SparkContext): FilteredShowNamespaceExec = {
    new FilteredShowNamespaceExec(filter(delegated.executeCollect(), sc), delegated.output)
  }

  override def toAccessRequest(
      r: InternalRow,
      ugi: UserGroupInformation): Option[AccessRequest] = {
    val database = r.getString(0)
    val resource = AccessResource(ObjectType.DATABASE, database, null, null)
    Some(AccessRequest(resource, ugi, OperationType.SHOWDATABASES, AccessType.USE))
  }
}

case class FilteredShowTablesExec(result: Array[InternalRow], output: Seq[Attribute])
  extends FilteredShowObjectsExec {
  override protected def run(): Seq[InternalRow] = result
}

object FilteredShowTablesExec extends FilteredShowObjectsCheck {
  def apply(delegated: SparkPlan, sc: SparkContext): FilteredShowNamespaceExec = {
    new FilteredShowNamespaceExec(filter(delegated.executeCollect(), sc), delegated.output)
  }

  override def toAccessRequest(
      r: InternalRow,
      ugi: UserGroupInformation): Option[AccessRequest] = {
    val database = r.getString(0)
    val table = r.getString(1)
    val isTemp = r.getBoolean(2)
    if (FilteredShowTables.isLocalTempView(database, isTemp)) {
      return None
    }
    val objectType = if (isTemp) ObjectType.VIEW else ObjectType.TABLE
    val resource = AccessResource(objectType, database, table, null)
    Some(AccessRequest(resource, ugi, OperationType.SHOWTABLES, AccessType.USE))
  }
}

private[rowfilter] object FilteredShowTables {

  /**
   * A local temporary view belongs to the current session and has no database, which
   * only policies on all databases match, so it is listed without a check, as dropping
   * or renaming it is not checked either. Queries on it are still checked against the
   * tables it reads. A global temporary view has a database and is still checked.
   */
  def isLocalTempView(database: String, isTemp: Boolean): Boolean =
    isTemp && (database == null || database.isEmpty)
}

private[rowfilter] object FilteredShowObjects {

  /**
   * Keeps the rows that are shown without a check or are allowed. The rows are checked
   * together, so that a listing does not make a call per row in Ranger PDP mode.
   */
  def filter[T](rows: Seq[T], toAccessRequest: T => Option[AccessRequest]): Seq[T] = {
    val checked = rows.map(toAccessRequest).zipWithIndex.collect {
      case (Some(request), idx) => (request, idx)
    }
    val allowed = SparkRangerAdminPlugin.isAccessAllowed(checked.map(_._1))
    val denied = checked.map(_._2).zip(allowed).collect { case (idx, false) => idx }.toSet
    rows.zipWithIndex.collect { case (row, idx) if !denied(idx) => row }
  }
}
