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

package org.apache.kyuubi.plugin.spark.authz.rule.datamasking

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Alias
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}

import org.apache.kyuubi.plugin.spark.authz.OperationType.QUERY
import org.apache.kyuubi.plugin.spark.authz.ranger._
import org.apache.kyuubi.plugin.spark.authz.rule.RuleHelper
import org.apache.kyuubi.plugin.spark.authz.serde._

/**
 * The full data masking rule contains two separate stages.
 *
 * Step1: RuleApplyDataMaskingStage0
 *   - lookup the full plan for supported scans
 *   - once found, get masker configurations for all output columns of the table in one batch call
 *   - use spark sql parser to generate an unresolved expression for each masker
 *   - add a projection with new output on the right top of the original scan if the output has
 *     changed
 *   - Add DataMaskingStage0Marker to track the original expression and its masker expression.
 *
 * Step2: Spark native rules will resolve our newly added maskers
 *
 * Step3: [[RuleApplyDataMaskingStage1]]
 */
case class RuleApplyDataMaskingStage0(spark: SparkSession) extends RuleHelper {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val newPlan = mapChildren(plan) {
      case p: DataMaskingStage0Marker => p
      case p: DataMaskingStage1Marker => p
      case scan if isKnownScan(scan) && scan.resolved =>
        val tables = getScanSpec(scan).tables(scan, spark)
        tables.headOption.map(applyMasking(scan, _)).getOrElse(scan)
      case other => apply(other)
    }
    newPlan
  }

  private def applyMasking(
      plan: LogicalPlan,
      table: Table): LogicalPlan = {
    if (plan.output.isEmpty) {
      return plan
    }
    val are = AccessResource.forColumns(
      table.database.orNull,
      table.table,
      plan.output.map(_.name))
    val art = AccessRequest(are, ugi, QUERY, AccessType.SELECT)
    val maskExprs =
      RuleHelper.getOrComputeMaskingExprs(art)(SparkRangerAdminPlugin.getMaskingExprs(art))
    val newOutput = plan.output.map { attr =>
      maskExprs.get(attr.name).map(parse).map(Alias(_, attr.name)()).getOrElse(attr)
    }
    if (newOutput == plan.output) {
      plan
    } else {
      DataMaskingStage0Marker(Project(newOutput, plan), plan)
    }
  }
}
