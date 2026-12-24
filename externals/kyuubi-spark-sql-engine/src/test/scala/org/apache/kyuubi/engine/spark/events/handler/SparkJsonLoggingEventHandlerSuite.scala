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

package org.apache.kyuubi.engine.spark.events.handler

import java.nio.file.Paths
import java.util.UUID

import org.apache.spark.kyuubi.SparkUtilsHelper
import org.scalatest.time.SpanSugar._

import org.apache.kyuubi.{TestUtils, Utils}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.engine.spark.{KyuubiSparkUtil, WithSparkSQLEngine}
import org.apache.kyuubi.engine.spark.events.{EngineEvent, SessionEvent}
import org.apache.kyuubi.events.EventLoggerType._
import org.apache.kyuubi.events.JsonProtocol
import org.apache.kyuubi.operation.{HiveJDBCTestHelper, OperationHandle}
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.TExecuteStatementReq
import org.apache.kyuubi.util.command.CommandLineUtils.REDACTION_REPLACEMENT_TEXT

class SparkJsonLoggingEventHandlerSuite extends WithSparkSQLEngine with HiveJDBCTestHelper {

  private val marker = UUID.randomUUID().toString
  private val logRoot = "file://" + Utils.createTempDir().toString

  override def withKyuubiConf: Map[String, String] = Map(
    KyuubiConf.ENGINE_SPARK_EVENT_LOGGERS.key -> s"$JSON",
    KyuubiConf.ENGINE_EVENT_JSON_LOG_PATH.key -> logRoot,
    "spark.test.password" -> marker,
    "kyuubi.test.description" -> s"token=$marker",
    "spark.eventLog.enabled" -> "true",
    "spark.eventLog.dir" -> logRoot)

  override protected def jdbcUrl: String = getJdbcUrl

  test("redaction uses the active Spark configuration even when settings contain another regex") {
    val sparkConf = spark.sparkContext.getConf
    val regexKey = "spark.redaction.regex"
    sparkConf.set(regexKey, sparkConf.get(regexKey) + "|private[.]option")
    val settings = Map(
      regexKey -> "password",
      "spark.test.private.option" -> marker,
      "kyuubi.ha.zookeeper.auth.digest" -> marker)

    val redacted = SparkUtilsHelper.redact(sparkConf, settings)
    assert(redacted("spark.test.private.option") === REDACTION_REPLACEMENT_TEXT)
    assert(redacted("kyuubi.ha.zookeeper.auth.digest") === REDACTION_REPLACEMENT_TEXT)
  }

  test("EngineEvent can be logged when the dynamic allocation flag is redacted") {
    val event = EngineEvent(engine)
    def summary(enabled: String): String = event.copy(settings = Map(
      "spark.dynamicAllocation.enabled" -> enabled,
      "spark.dynamicAllocation.maxExecutors" -> "10",
      "spark.executor.instances" -> "2")).toString

    assert(summary("true").contains("maxNum: 10"))
    assert(summary("false").contains("maxNum: 2"))
    assert(summary(REDACTION_REPLACEMENT_TEXT).contains("maxNum: 2"))
  }

  test("round-trip for event logging service") {
    val sessionEventPath = Paths.get(logRoot, "session")
    val engineEvents = TestUtils.readEventLines(
      logRoot,
      s"engine/day=*/${KyuubiSparkUtil.engineId}.json")
    assert(engineEvents.nonEmpty)
    engineEvents.foreach { json =>
      val containsMarker = json.contains(marker)
      assert(!containsMarker, "EngineEvent JSON contains a sensitive marker")
      val event = JsonProtocol.jsonToEvent(json, classOf[EngineEvent]).asInstanceOf[EngineEvent]
      assert(event.settings("spark.test.password") === REDACTION_REPLACEMENT_TEXT)
      assert(event.settings("kyuubi.test.description") === REDACTION_REPLACEMENT_TEXT)
      assert(event.settings("spark.eventLog.enabled") === "true")
    }
    assert(spark.sparkContext.getConf.get("spark.test.password") === marker)
    assert(kyuubiConf.getOption("kyuubi.test.description").contains(s"token=$marker"))

    withJdbcStatement() { statement =>
      val table = Paths.get(logRoot, "engine")
      val resultSet = statement.executeQuery(s"SELECT * FROM `json`.`$table`")
      while (resultSet.next()) {
        assert(resultSet.getString("Event") === classOf[EngineEvent].getCanonicalName)
        assert(resultSet.getString("applicationId") === spark.sparkContext.applicationId)
        assert(resultSet.getString("master") === spark.sparkContext.master)
      }
      val rs2 = statement.executeQuery(s"SELECT * FROM `json`.`$table`" +
        s" where Event = '${classOf[EngineEvent].getCanonicalName}'")
      while (rs2.next()) {
        assert(rs2.getString("Event") === classOf[EngineEvent].getCanonicalName)
        assert(rs2.getString("applicationId") === spark.sparkContext.applicationId)
        assert(rs2.getString("master") === spark.sparkContext.master)
      }

      val rs3 = statement.executeQuery(s"SELECT * FROM `json`.`$sessionEventPath`")
      while (rs3.next()) {
        assert(rs3.getString("Event") === classOf[SessionEvent].getCanonicalName)
        assert(rs3.getString("username") === Utils.currentUser)
        assert(rs3.getString("engineId") === spark.sparkContext.applicationId)
        assert(
          rs3.getInt("totalOperations") === 0,
          "update num of operations after session close as statement event will track these")
      }
    }

    withJdbcStatement() { statement =>
      val rs = statement.executeQuery(s"SELECT * FROM `json`.`$sessionEventPath`" +
        " where totalOperations > 0")
      assert(rs.next())
      // there 3 statements executed above
      assert(rs.getInt("totalOperations") === 3)
    }
  }

  test("statementEvent: generate, dump and query") {
    val statementEventPath = Paths.get(logRoot, "spark_operation")
    val sql = "select timestamp'2021-09-01';"
    withSessionHandle { (client, handle) =>
      val table = statementEventPath
      val req = new TExecuteStatementReq()
      req.setSessionHandle(handle)
      req.setStatement(sql)
      val tExecuteStatementResp = client.ExecuteStatement(req)
      val opHandle = tExecuteStatementResp.getOperationHandle
      val statementId = OperationHandle(opHandle).identifier.toString

      eventually(timeout(60.seconds), interval(5.seconds)) {
        val result = spark.sql(s"select * from `json`.`$table`")
          .where(s"statementId = '$statementId'")

        assert(result.select("statementId").first().get(0) === statementId)
        assert(result.count() >= 1)
        assert(result.select("statement").first().get(0) === sql)
      }
    }
  }
}
