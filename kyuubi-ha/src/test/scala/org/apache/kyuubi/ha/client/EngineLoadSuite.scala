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

package org.apache.kyuubi.ha.client

import org.apache.kyuubi.KyuubiFunSuite

class EngineLoadSuite extends KyuubiFunSuite {

  private val threshold = 10

  test("an empty pool starts with the first engine") {
    assert(EngineLoad.pick(5, Map.empty, threshold) == 0)
  }

  test("use the least loaded engine while it is under the threshold") {
    val running = Map(0 -> EngineLoad(8, 40), 1 -> EngineLoad(3, 90), 2 -> EngineLoad(3, 10))
    assert(EngineLoad.pick(5, running, threshold) == 2)
  }

  test("launch at the lowest free index when every engine is busy") {
    val running = Map(0 -> EngineLoad(10, 0), 2 -> EngineLoad(12, 0))
    assert(EngineLoad.pick(5, running, threshold) == 1)
  }

  test("a full pool keeps using the least loaded engine") {
    val running = Map(0 -> EngineLoad(15, 0), 1 -> EngineLoad(11, 0))
    assert(EngineLoad.pick(2, running, threshold) == 1)
  }

  test("engines outside the pool size are ignored") {
    val running = Map(4 -> EngineLoad(0, 0))
    assert(EngineLoad.pick(3, running, threshold) == 0)
  }

  test("report round trip and malformed reports") {
    assert(EngineLoad.decode(EngineLoad(4, 17).encode) == EngineLoad(4, 17))
    assert(EngineLoad.decode("garbage".getBytes) == EngineLoad.UNKNOWN)
    assert(EngineLoad.decode(Array.emptyByteArray) == EngineLoad.UNKNOWN)
  }

  test("load path is outside the engine space") {
    assert(EngineLoad.path("/kyuubi_1.14.0_USER_SPARK_SQL/alice/engine-pool-3") ==
      "/kyuubi_1.14.0_USER_SPARK_SQL_load/alice/engine-pool-3")
    assert(EngineLoad.path("ns") == "/ns_load")
  }
}
