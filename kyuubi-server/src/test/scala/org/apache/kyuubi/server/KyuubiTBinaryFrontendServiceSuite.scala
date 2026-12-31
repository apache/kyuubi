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

package org.apache.kyuubi.server

import scala.collection.JavaConverters._

import org.scalatest.time.SpanSugar.convertIntToGrainOfTime

import org.apache.kyuubi.{KyuubiFunSuite, Utils, WithKyuubiServer}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.metrics.{MetricsConstants, MetricsSystem}
import org.apache.kyuubi.operation.TClientTestUtils
import org.apache.kyuubi.session.{KyuubiSessionImpl, SessionHandle}
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.{TOpenSessionReq, TSessionHandle, TStatusCode}

class KyuubiTBinaryFrontendServiceSuite extends WithKyuubiServer with KyuubiFunSuite {

  override protected val conf: KyuubiConf = KyuubiConf()
    .set(KyuubiConf.KYUUBI_SERVER_THRIFT_RESULTSET_DEFAULT_FETCH_SIZE, 500)
    .set(KyuubiConf.ENGINE_SHARE_LEVEL, "SERVER")
    .set("___keep_open_user___.kyuubi.session.close.on.disconnect", "false")

  test("connection metrics") {
    val totalConnections =
      MetricsSystem.counterValue(MetricsConstants.THRIFT_BINARY_CONN_TOTAL).getOrElse(0L)
    val openConnections =
      MetricsSystem.counterValue(MetricsConstants.THRIFT_BINARY_CONN_OPEN).getOrElse(0L)

    TClientTestUtils.withThriftClient(server.frontendServices.head) {
      client =>
        val req = new TOpenSessionReq()
        req.setUsername(Utils.currentUser)
        req.setPassword("anonymous")
        client.OpenSession(req)

        assert(MetricsSystem.counterValue(
          MetricsConstants.THRIFT_BINARY_CONN_TOTAL).getOrElse(0L) - totalConnections === 1)
        assert(MetricsSystem.counterValue(
          MetricsConstants.THRIFT_BINARY_CONN_OPEN).getOrElse(0L) - openConnections === 1)

        TClientTestUtils.withThriftClient(server.frontendServices.head) {
          client =>
            val req = new TOpenSessionReq()
            req.setUsername(Utils.currentUser)
            req.setPassword("anonymous")
            client.OpenSession(req)

            assert(MetricsSystem.counterValue(
              MetricsConstants.THRIFT_BINARY_CONN_TOTAL).getOrElse(0L) - totalConnections
              === 2)
            assert(MetricsSystem.counterValue(
              MetricsConstants.THRIFT_BINARY_CONN_OPEN).getOrElse(0L) - openConnections
              === 2)
        }

        eventually(timeout(1.seconds), interval(200.milliseconds)) {
          assert(MetricsSystem.counterValue(
            MetricsConstants.THRIFT_BINARY_CONN_TOTAL).getOrElse(0L) - totalConnections
            === 2)
          assert(MetricsSystem.counterValue(
            MetricsConstants.THRIFT_BINARY_CONN_OPEN).getOrElse(0L) - openConnections === 1)
        }
    }

    eventually(timeout(1.seconds), interval(200.milliseconds)) {
      assert(MetricsSystem.counterValue(
        MetricsConstants.THRIFT_BINARY_CONN_TOTAL).getOrElse(0L) - totalConnections
        === 2)
      assert(MetricsSystem.counterValue(
        MetricsConstants.THRIFT_BINARY_CONN_OPEN).getOrElse(0L) - openConnections === 0)
    }
  }

  test("do not close session when disconnect") {
    val sessionCount = server.backendService.sessionManager.allSessions().size
    var handle: TSessionHandle = null
    TClientTestUtils.withThriftClient(server.frontendServices.head) {
      client =>
        val req = new TOpenSessionReq()
        req.setUsername(Utils.currentUser)
        req.setPassword("anonymous")
        req.setConfiguration(Map("kyuubi.session.close.on.disconnect" -> "false").asJava)
        val resp = client.OpenSession(req)
        handle = resp.getSessionHandle

        assert(server.backendService.sessionManager.allSessions().size - sessionCount == 1)
    }
    Thread.sleep(3000L)
    assert(server.backendService.sessionManager.allSessions().size - sessionCount == 1)
  }

  test("close session when disconnect - default behavior") {
    val sessionCount = server.backendService.sessionManager.allSessions().size
    var handle: TSessionHandle = null
    TClientTestUtils.withThriftClient(server.frontendServices.head) {
      client =>
        val req = new TOpenSessionReq()
        req.setUsername(Utils.currentUser)
        req.setPassword("anonymous")
        val resp = client.OpenSession(req)
        handle = resp.getSessionHandle

        assert(server.backendService.sessionManager.allSessions().size - sessionCount == 1)
    }
    Thread.sleep(3000L)
    assert(server.backendService.sessionManager.allSessions().size == sessionCount)
  }

  test("test kyuubi.server.thrift.resultset.default.fetch.size") {
    TClientTestUtils.withThriftClient(server.frontendServices.head) {
      client =>
        val req = new TOpenSessionReq()
        req.setUsername(Utils.currentUser)
        req.setPassword("anonymous")
        val resp = client.OpenSession(req)
        assertResult("500")(
          resp.getConfiguration.get("hive.server2.thrift.resultset.default.fetch.size"))
    }
  }

  test("close.on.disconnect normalized conf, user defaults, validation, and closed session") {
    val sessionManager = server.backendService.sessionManager
    def waitForNoOpenConn(): Unit = {
      eventually(timeout(5.seconds), interval(100.milliseconds)) {
        assert(MetricsSystem.counterValue(MetricsConstants.THRIFT_BINARY_CONN_OPEN) === Some(0L))
      }
    }
    waitForNoOpenConn()

    // 1. JDBC set:hiveconf: prefix is honored and does not stamp disconnect exception on session
    var hiveconfHandle: SessionHandle = null
    try {
      TClientTestUtils.withThriftClient(server.frontendServices.head) { client =>
        val req = new TOpenSessionReq()
        req.setUsername(Utils.currentUser)
        req.setPassword("anonymous")
        req.setConfiguration(
          Map("set:hiveconf:kyuubi.session.close.on.disconnect" -> "false").asJava)
        val resp = client.OpenSession(req)
        assert(resp.getStatus.getStatusCode === TStatusCode.SUCCESS_STATUS)
        hiveconfHandle = SessionHandle(resp.getSessionHandle)
      }
      waitForNoOpenConn()
      val session = sessionManager.getSession(hiveconfHandle).asInstanceOf[KyuubiSessionImpl]
      assert(!session.getSessionEvent.flatMap(_.exception)
        .exists(_.getMessage.contains("disconnected without closing properly")))
    } finally {
      if (hiveconfHandle != null) {
        sessionManager.getSessionOption(hiveconfHandle).foreach { _ =>
          server.backendService.closeSession(hiveconfHandle)
        }
      }
    }

    // 2. User defaults in server conf are honored when client does not pass the key
    var userDefaultHandle: SessionHandle = null
    try {
      TClientTestUtils.withThriftClient(
        server.frontendServices.head.connectionUrl,
        Some("keep_open_user")) { client =>
        val req = new TOpenSessionReq()
        req.setUsername("keep_open_user")
        req.setPassword("anonymous")
        val resp = client.OpenSession(req)
        assert(resp.getStatus.getStatusCode === TStatusCode.SUCCESS_STATUS)
        userDefaultHandle = SessionHandle(resp.getSessionHandle)
      }
      waitForNoOpenConn()
      assert(sessionManager.getSessionOption(userDefaultHandle).isDefined)
    } finally {
      if (userDefaultHandle != null) {
        sessionManager.getSessionOption(userDefaultHandle).foreach { _ =>
          server.backendService.closeSession(userDefaultHandle)
        }
      }
    }

    // 3. Invalid boolean is rejected at OpenSession without leaking sessions, ops, or conn metrics
    val sessionsBeforeInvalid = sessionManager.allSessions().size
    val operationsBeforeInvalid = sessionManager.operationManager.getOperationCount
    TClientTestUtils.withThriftClient(server.frontendServices.head) { client =>
      val req = new TOpenSessionReq()
      req.setUsername(Utils.currentUser)
      req.setPassword("anonymous")
      req.setConfiguration(Map("kyuubi.session.close.on.disconnect" -> "not_a_boolean").asJava)
      val resp = client.OpenSession(req)
      assert(resp.getStatus.getStatusCode === TStatusCode.ERROR_STATUS)
    }
    waitForNoOpenConn()
    assert(sessionManager.allSessions().size === sessionsBeforeInvalid)
    assert(sessionManager.operationManager.getOperationCount === operationsBeforeInvalid)

    // 4. Disconnecting a socket whose session was already closed cleanly decrements conn metrics
    TClientTestUtils.withThriftClient(server.frontendServices.head) { client =>
      val req = new TOpenSessionReq()
      req.setUsername(Utils.currentUser)
      req.setPassword("anonymous")
      val resp = client.OpenSession(req)
      assert(resp.getStatus.getStatusCode === TStatusCode.SUCCESS_STATUS)
      server.backendService.closeSession(SessionHandle(resp.getSessionHandle))
    }
    waitForNoOpenConn()
  }
}
