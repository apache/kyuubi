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

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.FrontendProtocols

class KyuubiSessionManagerSuite extends KyuubiFunSuite {

  test("the metadata manager initializes before the application manager and stops after it") {
    val conf = KyuubiConf()
      .set(KyuubiConf.FRONTEND_PROTOCOLS, Seq(FrontendProtocols.REST.toString))
    val sessionManager = new KyuubiSessionManager()
    try {
      sessionManager.initialize(conf)
      val services = sessionManager.getServices
      val metadataManager = sessionManager.metadataManager
      assert(metadataManager.isDefined)
      assert(services.indexOf(metadataManager.get) >= 0)
      assert(services.indexOf(metadataManager.get) <
        services.indexOf(sessionManager.applicationManager))
    } finally {
      sessionManager.stop()
    }
  }
}
