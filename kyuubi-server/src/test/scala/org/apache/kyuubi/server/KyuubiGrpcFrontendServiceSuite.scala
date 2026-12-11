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

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.ENGINE_SHARE_LEVEL
import org.apache.kyuubi.engine.ShareLevel

class KyuubiGrpcFrontendServiceSuite extends KyuubiFunSuite {

  test("USER and CONNECTION share levels are accepted") {
    Seq(ShareLevel.USER, ShareLevel.CONNECTION).foreach { level =>
      val conf = KyuubiConf(false).set(ENGINE_SHARE_LEVEL, level.toString)
      KyuubiGrpcFrontendService.validateShareLevel(conf)
    }
  }

  test("the default share level is accepted") {
    KyuubiGrpcFrontendService.validateShareLevel(KyuubiConf(false))
  }

  test("GROUP, SERVER_LOCAL and SERVER share levels are rejected at startup") {
    Seq(ShareLevel.GROUP, ShareLevel.SERVER_LOCAL, ShareLevel.SERVER).foreach { level =>
      val conf = KyuubiConf(false).set(ENGINE_SHARE_LEVEL, level.toString)
      val e = intercept[IllegalArgumentException] {
        KyuubiGrpcFrontendService.validateShareLevel(conf)
      }
      assert(e.getMessage.contains(level.toString))
      assert(e.getMessage.contains("CONNECTION"))
    }
  }

  test("initialize fails fast for an unsupported share level") {
    val conf = KyuubiConf(false).set(ENGINE_SHARE_LEVEL, ShareLevel.SERVER.toString)
    val frontend = new KyuubiGrpcFrontendService(null)
    intercept[IllegalArgumentException](frontend.initialize(conf))
  }
}
