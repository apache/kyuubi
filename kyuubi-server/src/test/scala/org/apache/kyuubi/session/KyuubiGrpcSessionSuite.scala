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

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.plugin.SessionConfAdvisor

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
}
