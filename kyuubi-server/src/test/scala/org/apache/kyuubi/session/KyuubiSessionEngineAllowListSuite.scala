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

package org.apache.kyuubi.session

import org.apache.kyuubi.{KyuubiFunSuite, KyuubiSQLException, WithKyuubiServer}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.server.KyuubiServer
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.TProtocolVersion

class KyuubiSessionEngineAllowListSuite extends WithKyuubiServer with KyuubiFunSuite {

  private val userWithDefaults = "user_with_defaults"

  override protected val conf: KyuubiConf = KyuubiConf()
    // The sessions here only need to stay open. A Trino engine without a server url fails to
    // launch in the background before starting any process, and the session stays open.
    .set(ENGINE_TYPE, "TRINO")
    .set(ENGINE_TYPE_ALLOW_LIST, Set("TRINO", "JDBC"))
    .set(ENGINE_SHARE_LEVEL_ALLOW_LIST, Set("USER", "CONNECTION"))
    // narrows the engine types and widens the share levels of the server defaults
    .set(s"___${userWithDefaults}___.${ENGINE_TYPE_ALLOW_LIST.key}", "TRINO")
    .set(s"___${userWithDefaults}___.${ENGINE_SHARE_LEVEL_ALLOW_LIST.key}", "USER,SERVER")

  private def sessionManager: KyuubiSessionManager =
    server.backendService.sessionManager.asInstanceOf[KyuubiSessionManager]

  private def openSession(
      sessionConf: Map[String, String],
      user: String = "user_a"): SessionHandle = {
    sessionManager.openSession(
      TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
      user,
      "anonymous",
      "127.0.0.1",
      sessionConf)
  }

  private def assertRejected(
      sessionConf: Map[String, String],
      expectedMessage: String,
      user: String = "user_a"): Unit = {
    val openSessionCount = sessionManager.allSessions().size
    val operationCount = sessionManager.operationManager.getOperationCount
    val caught = intercept[KyuubiSQLException](openSession(sessionConf, user))
    assert(caught.getMessage.contains(expectedMessage))
    assert(sessionManager.allSessions().size === openSessionCount)
    assert(sessionManager.operationManager.getOperationCount === operationCount)
  }

  test("open a session with an allowed engine type and share level") {
    sessionManager.closeSession(openSession(Map.empty))
    sessionManager.closeSession(openSession(Map(ENGINE_SHARE_LEVEL.key -> "user")))
  }

  test("reject a session with an engine type or share level not in the allow list") {
    // the allow lists in the session conf are dropped as immutable keys
    assertRejected(
      Map(ENGINE_TYPE_ALLOW_LIST.key -> "SPARK_SQL", ENGINE_TYPE.key -> "spark_sql"),
      s"SPARK_SQL is not allowed for ${ENGINE_TYPE.key}")
    assertRejected(
      Map(ENGINE_SHARE_LEVEL_ALLOW_LIST.key -> "SERVER", ENGINE_SHARE_LEVEL.key -> "server"),
      s"SERVER is not allowed for ${ENGINE_SHARE_LEVEL.key}")
  }

  test("user defaults take effect on the allow lists") {
    assertRejected(
      Map(ENGINE_TYPE.key -> "JDBC"),
      s"JDBC is not allowed for ${ENGINE_TYPE.key}",
      userWithDefaults)
    sessionManager.closeSession(openSession(
      Map(ENGINE_SHARE_LEVEL.key -> "SERVER"),
      userWithDefaults))
  }

  test("a refresh of user defaults with an engine type not allowed is rejected as a whole") {
    val userDefaults = server.getConf.getAllUserDefaults
    KyuubiServer.refreshUserDefaultsConf(userDefaults)
    val caught = intercept[IllegalArgumentException] {
      // narrows the engine types of the user to exclude TRINO, the server default
      KyuubiServer.refreshUserDefaultsConf(
        Map(s"___${userWithDefaults}___.${ENGINE_TYPE_ALLOW_LIST.key}" -> "JDBC"))
    }
    assert(caught.getMessage.contains(s"TRINO is not allowed for ${ENGINE_TYPE.key}"))
    assert(server.getConf.getAllUserDefaults === userDefaults)
  }
}
