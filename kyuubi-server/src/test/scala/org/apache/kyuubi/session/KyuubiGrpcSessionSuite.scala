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

import java.util.{Collections, Map => JMap}

import scala.collection.JavaConverters._

import org.apache.kyuubi.{KYUUBI_VERSION, KyuubiFunSuite}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.{ENGINE_SHARE_LEVEL_SUBDOMAIN, ENGINE_TYPE, GROUP_PROVIDER}
import org.apache.kyuubi.engine.EngineRef
import org.apache.kyuubi.engine.EngineType.SPARK_SQL
import org.apache.kyuubi.engine.ShareLevel.USER
import org.apache.kyuubi.plugin.{PluginLoader, SessionConfAdvisor}

class KyuubiGrpcSessionSuite extends KyuubiFunSuite {

  private def advisor(overlay: JMap[String, String]): SessionConfAdvisor =
    new SessionConfAdvisor {
      override def getConfOverlay(user: String, sessionConf: JMap[String, String])
          : JMap[String, String] = overlay
    }

  private def overlayOf(pairs: (String, String)*): JMap[String, String] = pairs.toMap.asJava

  test("a session conf advisor overlays the conf of the session") {
    val conf = Map("a" -> "client", "b" -> "client")
    val result = KyuubiGrpcSession.applyConfAdvisors(
      Seq(advisor(overlayOf("b" -> "admin", "c" -> "admin"))),
      "alice",
      conf)
    assert(result === Map("a" -> "client", "b" -> "admin", "c" -> "admin"))
  }

  test("every advisor is given the conf the client sent, the later overlay wins") {
    val seen = scala.collection.mutable.Buffer[Map[String, String]]()
    val spying = new SessionConfAdvisor {
      override def getConfOverlay(user: String, sessionConf: JMap[String, String])
          : JMap[String, String] = {
        seen += sessionConf.asScala.toMap
        overlayOf("x" -> "first")
      }
    }
    val result = KyuubiGrpcSession.applyConfAdvisors(
      Seq(spying, advisor(overlayOf("x" -> "second", "y" -> "second")), spying),
      "alice",
      Map("a" -> "client"))
    assert(seen === Seq(Map("a" -> "client"), Map("a" -> "client")))
    assert(result === Map("a" -> "client", "x" -> "first", "y" -> "second"))
  }

  test("the advisor is given the user of the session") {
    var seenUser: String = null
    val spying = new SessionConfAdvisor {
      override def getConfOverlay(user: String, sessionConf: JMap[String, String])
          : JMap[String, String] = {
        seenUser = user
        Collections.emptyMap()
      }
    }
    KyuubiGrpcSession.applyConfAdvisors(Seq(spying), "alice", Map.empty)
    assert(seenUser === "alice")
  }

  test("an advisor that returns nothing is ignored") {
    val conf = Map("a" -> "client")
    assert(KyuubiGrpcSession.applyConfAdvisors(Seq(advisor(null)), "alice", conf) === conf)
    assert(KyuubiGrpcSession.applyConfAdvisors(Nil, "alice", conf) === conf)
  }

  private def engineSpaceOf(conf: KyuubiConf): String = {
    conf.set(GROUP_PROVIDER, "hadoop")
    new EngineRef(conf, "alice", true, PluginLoader.loadGroupProvider(conf), "id", null).engineSpace
  }

  test("the engine of a gRPC session is not the engine of the SQL sessions of the user") {
    val sqlSpace = engineSpaceOf(KyuubiConf().set(ENGINE_TYPE, SPARK_SQL.toString))
    assert(sqlSpace === s"/kyuubi_${KYUUBI_VERSION}_${USER}_$SPARK_SQL/alice/default")

    val grpcConf = KyuubiConf().set(ENGINE_TYPE, SPARK_SQL.toString)
    KyuubiGrpcSession.separateEngineSpace(grpcConf)
    assert(engineSpaceOf(grpcConf) === s"/kyuubi_${KYUUBI_VERSION}_${USER}_$SPARK_SQL/alice/grpc")
  }

  test("a subdomain that the admin set for the gRPC session is kept") {
    val conf = KyuubiConf().set(ENGINE_TYPE, SPARK_SQL.toString)
      .set(ENGINE_SHARE_LEVEL_SUBDOMAIN.key, "analytics")
    KyuubiGrpcSession.separateEngineSpace(conf)
    assert(engineSpaceOf(conf).endsWith("/alice/analytics"))
  }
}
