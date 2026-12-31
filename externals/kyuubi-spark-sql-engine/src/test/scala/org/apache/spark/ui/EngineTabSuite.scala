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

package org.apache.spark.ui

import org.apache.http.client.methods.HttpGet
import org.apache.http.impl.client.HttpClients
import org.apache.http.util.EntityUtils
import org.scalatest.time.SpanSugar._

import org.apache.kyuubi.engine.spark.WithSparkSQLEngine
import org.apache.kyuubi.operation.HiveJDBCTestHelper
import org.apache.kyuubi.service.ServiceState
import org.apache.kyuubi.session.SessionHandle

class EngineTabSuite extends WithSparkSQLEngine with HiveJDBCTestHelper {
  override def withKyuubiConf: Map[String, String] = Map(
    "spark.ui.enabled" -> "true",
    "spark.ui.port" -> "0",
    "spark.sql.redaction.string.regex" -> "(?i)url|access|secret|password")

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    startSparkEngine()
  }

  override protected def afterEach(): Unit = {
    super.afterEach()
    stopSparkEngine()
  }

  test("basic stats for engine tab") {
    assert(spark.sparkContext.ui.nonEmpty)
    val client = HttpClients.createDefault()
    val req = new HttpGet(spark.sparkContext.uiWebUrl.get + "/kyuubi/")
    val response = client.execute(req)
    assert(response.getStatusLine.getStatusCode === 200)
    val resp = EntityUtils.toString(response.getEntity)
    assert(resp.contains("<strong>Background execution pool threads alive: </strong>"))
    assert(resp.contains("0 session(s) are online,"))
    withJdbcStatement() { statement =>
      statement.execute(
        """
          |SELECT
          |  l.id % 100 k,
          |  sum(l.id) sum,
          |  count(l.id) cnt,
          |  avg(l.id) avg,
          |  min(l.id) min,
          |  max(l.id) max
          |from range(0, 100000L, 1, 100) l
          |  left join range(0, 100000L, 2, 100) r ON l.id = r.id
          |GROUP BY 1""".stripMargin)
      val response = client.execute(req)
      assert(response.getStatusLine.getStatusCode === 200)
      val resp = EntityUtils.toString(response.getEntity)
      assert(resp.contains("1 session(s) are online,"))
    }
  }

  test("session stats for engine tab") {
    assert(spark.sparkContext.ui.nonEmpty)
    val client = HttpClients.createDefault()
    val req = new HttpGet(spark.sparkContext.uiWebUrl.get + "/kyuubi/")
    val response = client.execute(req)
    assert(response.getStatusLine.getStatusCode === 200)
    val resp = EntityUtils.toString(response.getEntity)
    assert(resp.contains("0 session(s) are online,"))
    withJdbcStatement() { statement =>
      statement.execute(
        """
          |SELECT
          |  l.id % 100 k,
          |  sum(l.id) sum,
          |  count(l.id) cnt,
          |  avg(l.id) avg,
          |  min(l.id) min,
          |  max(l.id) max
          |from range(0, 100000L, 1, 100) l
          |  left join range(0, 100000L, 2, 100) r ON l.id = r.id
          |GROUP BY 1""".stripMargin)
      val response = client.execute(req)
      assert(response.getStatusLine.getStatusCode === 200)
      val resp = EntityUtils.toString(response.getEntity)

      // check session section
      assert(resp.contains("Online Session Statistics"))

      // check session stats table id
      assert(resp.contains("onlineSessionstat"))

      // check session stats table title
      assert(resp.contains("Total Statements"))
    }
  }

  test("statement stats for engine tab") {
    assert(spark.sparkContext.ui.nonEmpty)
    val client = HttpClients.createDefault()
    val req = new HttpGet(spark.sparkContext.uiWebUrl.get + "/kyuubi/")
    var response = client.execute(req)
    assert(response.getStatusLine.getStatusCode === 200)
    var resp = EntityUtils.toString(response.getEntity)
    assert(resp.contains("0 session(s) are online,"))
    assert(!resp.contains("Statement Statistics"))
    withJdbcStatement() { statement =>
      statement.execute(
        """
          |SELECT
          |  l.id % 100 k,
          |  sum(l.id) sum,
          |  count(l.id) cnt,
          |  avg(l.id) avg,
          |  min(l.id) min,
          |  max(l.id) max
          |from range(0, 100000L, 1, 100) l
          |  left join range(0, 100000L, 2, 100) r ON l.id = r.id
          |GROUP BY 1""".stripMargin)
      val response = client.execute(req)
      assert(response.getStatusLine.getStatusCode === 200)
      val resp = EntityUtils.toString(response.getEntity)

      // check session section
      assert(resp.contains("Statement Statistics"))
      assert(!resp.contains("Failed Statement Statistics"))

      // check sql stats table id
      assert(resp.contains("runningSqlstat") || resp.contains("completedSqlstat"))

      assert(resp.contains("1 session(s) are online,"))

      // check sql stats table title
      assert(resp.contains("Query Details"))
    }
    response = client.execute(req)
    assert(response.getStatusLine.getStatusCode === 200)
    resp = EntityUtils.toString(response.getEntity)
    assert(resp.contains("0 session(s) are online,"))
    assert(resp.contains("running 0 operation(s)"))
    assert(resp.contains("completedSqlstat"))
    assert(resp.contains("Completed Statement Statistics"))
  }

  test("multi-line statement keeps original format in engine tab") {
    assert(spark.sparkContext.ui.nonEmpty)
    val client = HttpClients.createDefault()
    val req = new HttpGet(spark.sparkContext.uiWebUrl.get + "/kyuubi/")
    val multiLineStatement =
      "SELECT\n  id,\n  id * 2 AS doubled\nFROM range(10)"
    // only surrounding line breaks, should be treated as a single-line statement
    val singleLineStatement = "\nSELECT 1\n"
    withJdbcStatement() { statement =>
      statement.execute(multiLineStatement)
      statement.execute(singleLineStatement)
      val response = client.execute(req)
      assert(response.getStatusLine.getStatusCode === 200)
      val resp = EntityUtils.toString(response.getEntity)
      assert(resp.contains(s"""<span class="description-input">$multiLineStatement</span>"""))
      assert(resp.contains(s"<pre>$multiLineStatement</pre>"))
      assert(resp.contains(s"""<span class="description-input">$singleLineStatement</span>"""))
      assert(!resp.contains(s"<pre>$singleLineStatement</pre>"))
    }
  }

  test("statement redact for engine tab") {
    assert(spark.sparkContext.ui.nonEmpty)
    val client = HttpClients.createDefault()
    val req = new HttpGet(spark.sparkContext.uiWebUrl.get + "/kyuubi/")
    val response = client.execute(req)
    assert(response.getStatusLine.getStatusCode === 200)
    val resp = EntityUtils.toString(response.getEntity)
    assert(resp.contains("0 session(s) are online,"))
    withJdbcStatement() { statement =>
      statement.execute(
        """
          |SET
          |  fs.s3a.access.key=testkey
        """.stripMargin)
      val response = client.execute(req)
      assert(response.getStatusLine.getStatusCode === 200)
      val resp = EntityUtils.toString(response.getEntity)

      // check redacted sql
      assert(resp.contains("redacted"))
    }
  }

  test("session properties for engine tab") {
    assert(spark.sparkContext.ui.nonEmpty)
    val redactKey = "kyuubi.test.password"
    val redactValue = "testPassword"
    val testKey = "kyuubi.test.key"
    val testValue = "testValue"
    withSessionConf(Map(
      redactKey -> redactValue,
      testKey -> testValue))(Map.empty)(Map.empty) {
      withSessionHandle { (_, handle) =>
        val kyuubiHandle = SessionHandle(handle)
        val httpClient = HttpClients.createDefault()
        val req = new HttpGet(spark.sparkContext.uiWebUrl.get +
          s"/kyuubi/session/?id=${kyuubiHandle.identifier}")
        val response = httpClient.execute(req)
        assert(response.getStatusLine.getStatusCode === 200)
        val resp = EntityUtils.toString(response.getEntity)
        assert(resp.contains("Session Properties"))
        assert(resp.contains(redactKey))
        assert(!resp.contains(redactValue))
        assert(resp.contains(testKey))
        assert(resp.contains(testValue))
      }
    }
  }

  test("stop and gracefulstop handlers in engine tab") {
    assert(spark.sparkContext.ui.nonEmpty)
    val client = HttpClients.custom().disableRedirectHandling().build()
    try {
      val stopReq = new HttpGet(spark.sparkContext.uiWebUrl.get + "/kyuubi/stop/")
      val stopResp = client.execute(stopReq)
      try {
        assert(stopResp.getStatusLine.getStatusCode === 302)
        assert(engine.getServiceState === ServiceState.STOPPED)
      } finally {
        stopResp.close()
      }
    } finally {
      client.close()
    }

    stopSparkEngine()
    startSparkEngine()
    val client2 = HttpClients.custom().disableRedirectHandling().build()
    try {
      val gracefulStopReq = new HttpGet(spark.sparkContext.uiWebUrl.get + "/kyuubi/gracefulstop/")
      val gracefulStopResp = client2.execute(gracefulStopReq)
      try {
        assert(gracefulStopResp.getStatusLine.getStatusCode === 302)
        eventually(timeout(10.seconds))(assert(engine.getServiceState === ServiceState.STOPPED))
      } finally {
        gracefulStopResp.close()
      }
    } finally {
      client2.close()
    }
  }

  override protected def jdbcUrl: String = getJdbcUrl
}
