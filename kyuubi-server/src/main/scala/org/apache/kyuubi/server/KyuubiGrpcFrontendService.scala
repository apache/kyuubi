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

import java.net.SocketAddress

import io.grpc.{BindableService, ServerCallHandler}

import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.ENGINE_SHARE_LEVEL
import org.apache.kyuubi.engine.ShareLevel
import org.apache.kyuubi.engine.ShareLevel.ShareLevel
import org.apache.kyuubi.service.{AbstractGrpcFrontendService, Serverable, Service}
import org.apache.kyuubi.session.GrpcEngineToken

class KyuubiGrpcFrontendService(override val serverable: Serverable)
  extends AbstractGrpcFrontendService("KyuubiGrpcFrontend") {

  override val discoveryService: Option[Service] = None

  private val grpcBackendService = new KyuubiGrpcBackendService()

  override def initialize(conf: KyuubiConf): Unit = {
    KyuubiGrpcFrontendService.validateShareLevel(conf)
    KyuubiGrpcFrontendService.validateEngineTokenStore(conf)
    grpcBackendService.initialize(conf)
    super.initialize(conf)
  }

  override def start(): Unit = {
    grpcBackendService.start()
    super.start()
  }

  override def stop(): Unit = {
    super.stop()
    grpcBackendService.stop()
  }

  override protected def onConnectionOpened(remoteAddress: SocketAddress): Unit =
    KyuubiGrpcMetrics.connectionOpened()

  override protected def onConnectionClosed(remoteAddress: SocketAddress): Unit = {
    KyuubiGrpcMetrics.connectionClosed()
    grpcBackendService.sessionManager.unregisterConnection(remoteAddress)
  }

  override def fallbackHandler: ServerCallHandler[Array[Byte], Array[Byte]] =
    new KyuubiGrpcProxyHandler(grpcBackendService.sessionManager)

  override def sparkConnectService: BindableService = grpcBackendService
}

object KyuubiGrpcFrontendService {

  /**
   * A Spark Connect session is bound to the engine that serves it, so an engine can only be
   * shared by the connections of a single user at most. GROUP, SERVER_LOCAL and SERVER would
   * hand one Spark session state to several users, which Spark Connect cannot isolate.
   */
  val SUPPORTED_SHARE_LEVELS: Set[ShareLevel] = Set(ShareLevel.CONNECTION, ShareLevel.USER)

  /** Fail fast at startup instead of launching engines whose tokens could not be kept at all. */
  def validateEngineTokenStore(conf: KyuubiConf): Unit = GrpcEngineToken.validateStore(conf)

  /** Fail fast at startup instead of launching engines that would be shared across users. */
  def validateShareLevel(conf: KyuubiConf): Unit = {
    val level = ShareLevel.withName(conf.get(ENGINE_SHARE_LEVEL))
    if (!SUPPORTED_SHARE_LEVELS.contains(level)) {
      throw new IllegalArgumentException(
        s"${ENGINE_SHARE_LEVEL.key}=$level is not supported by the gRPC frontend, " +
          s"supported levels: ${SUPPORTED_SHARE_LEVELS.mkString(", ")}")
    }
  }
}
