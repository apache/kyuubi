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
import org.apache.kyuubi.metrics.MetricsConstants.{GRPC_CONN_FAIL, GRPC_CONN_OPEN, GRPC_CONN_TOTAL}
import org.apache.kyuubi.metrics.MetricsSystem

class KyuubiGrpcMetricsSuite extends KyuubiFunSuite {

  private def withMetrics(f: => Unit): Unit = {
    val metrics = new MetricsSystem
    metrics.initialize(KyuubiConf(false))
    metrics.start()
    try f
    finally metrics.stop()
  }

  private def count(name: String): Long = MetricsSystem.counterValue(name).getOrElse(-1L)

  test("the connections open now and all of them are counted") {
    withMetrics {
      KyuubiGrpcMetrics.connectionOpened()
      KyuubiGrpcMetrics.connectionOpened()
      assert(count(GRPC_CONN_OPEN) === 2)
      assert(count(GRPC_CONN_TOTAL) === 2)

      KyuubiGrpcMetrics.connectionClosed()
      assert(count(GRPC_CONN_OPEN) === 1)
      assert(count(GRPC_CONN_TOTAL) === 2)
    }
  }

  test("a session that can not be opened is counted, in total and for its user") {
    withMetrics {
      KyuubiGrpcMetrics.sessionOpenFailed("alice")
      KyuubiGrpcMetrics.sessionOpenFailed("alice")
      KyuubiGrpcMetrics.sessionOpenFailed("bob")
      assert(count(GRPC_CONN_FAIL) === 3)
      assert(count(s"$GRPC_CONN_FAIL.alice") === 2)
      assert(count(s"$GRPC_CONN_FAIL.bob") === 1)
    }
  }

  test("nothing is reported while the metrics are off") {
    KyuubiGrpcMetrics.connectionOpened()
    KyuubiGrpcMetrics.connectionClosed()
    KyuubiGrpcMetrics.sessionOpenFailed("alice")
    assert(MetricsSystem.counterValue(GRPC_CONN_OPEN).isEmpty)
  }
}
