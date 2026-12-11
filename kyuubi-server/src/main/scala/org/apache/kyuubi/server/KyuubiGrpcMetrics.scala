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

import com.codahale.metrics.MetricRegistry

import org.apache.kyuubi.metrics.MetricsConstants.{GRPC_CONN_FAIL, GRPC_CONN_OPEN, GRPC_CONN_TOTAL}
import org.apache.kyuubi.metrics.MetricsSystem

/** What the gRPC frontend reports, named as the metrics of the other frontends are. */
private[kyuubi] object KyuubiGrpcMetrics {

  /** A client has connected: the connections open now, and all of them since the start. */
  def connectionOpened(): Unit = MetricsSystem.tracing { ms =>
    ms.incCount(GRPC_CONN_OPEN)
    ms.incCount(GRPC_CONN_TOTAL)
  }

  def connectionClosed(): Unit = MetricsSystem.tracing(_.decCount(GRPC_CONN_OPEN))

  /** A session of the user could not be opened: refused by a limit, or its engine failed. */
  def sessionOpenFailed(user: String): Unit = MetricsSystem.tracing { ms =>
    ms.incCount(GRPC_CONN_FAIL)
    ms.incCount(MetricRegistry.name(GRPC_CONN_FAIL, user))
  }
}
