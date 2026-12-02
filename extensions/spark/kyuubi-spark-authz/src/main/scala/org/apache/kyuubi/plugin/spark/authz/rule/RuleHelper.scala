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

package org.apache.kyuubi.plugin.spark.authz.rule

import scala.collection.mutable
import scala.ref.WeakReference

import org.apache.hadoop.security.UserGroupInformation
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.AnalysisContext
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule

import org.apache.kyuubi.plugin.spark.authz.ranger.AccessRequest
import org.apache.kyuubi.plugin.spark.authz.serde.{getTableCommandSpec, isKnownTableCommand}
import org.apache.kyuubi.plugin.spark.authz.util.AuthZUtils

trait RuleHelper extends Rule[LogicalPlan] {

  def spark: SparkSession

  final protected val parse: String => Expression = spark.sessionState.sqlParser.parseExpression _

  protected def mapChildren(plan: LogicalPlan)(f: LogicalPlan => LogicalPlan): LogicalPlan = {
    val newChildren = plan match {
      case cmd if isKnownTableCommand(cmd) =>
        val tableCommandSpec = getTableCommandSpec(cmd)
        val queries = tableCommandSpec.queries(cmd)
        cmd.children.map {
          case c if queries.contains(c) => f(c)
          case other => other
        }
      case _ =>
        plan.children.map(f)
    }
    plan.withNewChildren(newChildren)
  }

  def ugi: UserGroupInformation = AuthZUtils.getAuthzUgi(spark.sparkContext)

}

/**
 * Per-analysis lookup cache keyed by the identity of Spark's current
 * `AnalysisContext.get.relationCache`. Spark allocates a fresh `relationCache` for each
 * top-level `Analyzer.execute` call and shares it across nested views and subqueries within
 * that analysis, so caching row-filter and data-mask lookups here avoids repeated Ranger
 * calls across Spark's fixed-point resolution iterations (and repeated scans of the same
 * table in one query) without mutating shared catalog nodes or wrapping unmodified scans in
 * marker nodes that break downstream format rules (e.g. Delta/Hudi post-hoc resolution).
 * The cache is not cleared by a post-hoc resolution rule, because nested views and
 * subqueries run those rules too; a new analysis replaces it instead.
 */
private[authz] object RuleHelper {
  final private class AnalysisCache(
      tokenRef: WeakReference[AnyRef],
      val filterExprs: mutable.HashMap[AccessRequest, Option[String]] = mutable.HashMap.empty,
      val maskExprs: mutable.HashMap[AccessRequest, Map[String, String]] = mutable.HashMap.empty) {
    def matches(token: AnyRef): Boolean = tokenRef.get.exists(_ eq token)
  }

  private val analysisCache = new ThreadLocal[AnalysisCache]()

  private def currentCache(): AnalysisCache = {
    val token: AnyRef = AnalysisContext.get.relationCache
    val existing = analysisCache.get()
    if (existing != null && existing.matches(token)) {
      existing
    } else {
      val created = new AnalysisCache(WeakReference(token))
      analysisCache.set(created)
      created
    }
  }

  def getOrComputeFilterExpr(req: AccessRequest)(compute: => Option[String]): Option[String] =
    currentCache().filterExprs.getOrElseUpdate(req, compute)

  def getOrComputeMaskingExprs(
      req: AccessRequest)(compute: => Map[String, String]): Map[String, String] =
    currentCache().maskExprs.getOrElseUpdate(req, compute)
}
