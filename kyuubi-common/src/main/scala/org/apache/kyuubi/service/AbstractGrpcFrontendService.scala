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

package org.apache.kyuubi.service

import java.net.{InetAddress, InetSocketAddress, SocketAddress}
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

import io.grpc._
import io.grpc.netty.NettyServerBuilder
import io.grpc.protobuf.services.ProtoReflectionService

import org.apache.kyuubi.{KyuubiException, Logging}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.util.{JavaUtils, NamedThreadFactory}

abstract class AbstractGrpcFrontendService(name: String)
  extends AbstractFrontendService(name) with Runnable with Logging {

  private val started = new AtomicBoolean(false)
  protected var server: Server = _
  protected def portNum: Int = conf.get(FRONTEND_GRPC_BIND_PORT)
  protected def maxInboundMessageSize: Int = conf.get(FRONTEND_GRPC_MAX_MESSAGE_SIZE)

  protected def serverHost: Option[String] = conf.get(FRONTEND_GRPC_BIND_HOST)
  protected lazy val serverAddr: InetAddress =
    serverHost.map(InetAddress.getByName).getOrElse(JavaUtils.findLocalInetAddress)

  // The address that was chosen, not the name it resolves back to: a name can resolve to
  // another interface, or to none, such as the host name of a container.
  private[service] def bindSocketAddress: InetSocketAddress =
    new InetSocketAddress(serverAddr, portNum)

  private lazy val serverThread = new NamedThreadFactory(getName, false).newThread(this)

  protected def sparkConnectService: BindableService

  protected def fallbackHandler: ServerCallHandler[Array[Byte], Array[Byte]]

  /** Called when a client has connected, `remoteAddress` is what its calls will carry. */
  protected def onConnectionOpened(remoteAddress: SocketAddress): Unit = {}

  /** Called when a connection of a client is closed, `remoteAddress` is what calls carried. */
  protected def onConnectionClosed(remoteAddress: SocketAddress): Unit = {}

  override def initialize(conf: KyuubiConf): Unit = {
    this.conf = conf
    try {
      val socketAddress = bindSocketAddress
      val nettyServerBuilder = NettyServerBuilder
        .forAddress(socketAddress)
        .maxInboundMessageSize(maxInboundMessageSize)
        .addService(ProtoReflectionService.newInstance)
        .addService(sparkConnectService)
        .intercept(GrpcRemoteAddressInterceptor.INSTANCE)
        .addTransportFilter(new ServerTransportFilter {
          override def transportReady(attributes: Attributes): Attributes = {
            onConnectionOpened(attributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR))
            attributes
          }

          override def transportTerminated(attributes: Attributes): Unit =
            onConnectionClosed(attributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR))
        })
        .fallbackHandlerRegistry(
          new GrpcProxyServerCallHandler.PassthroughHandlerRegistry(fallbackHandler))
      // Added last so that it runs first: no call reaches a handler without being authenticated.
      GrpcAuthenticationInterceptor.create(conf).foreach(nettyServerBuilder.intercept)
      GrpcTls.serverSslContext(conf).foreach(nettyServerBuilder.sslContext)
      server = nettyServerBuilder.build()
      info(s"gRPC frontend service has started at sc://${serverAddr.getHostName}:$portNum")
    } catch {
      case e: Throwable =>
        error(e)
        throw new KyuubiException(
          s"Failed to initialize gRPC frontend service on ${serverAddr.getHostName}:$portNum",
          e)
    }
    super.initialize(conf)
  }

  override def start(): Unit = {
    try {
      if (started.compareAndSet(false, true)) {
        serverThread.start()
      }
      super.start()
    } catch {
      case e: Throwable =>
        stopInternal()
        throw e
    }
  }

  private def stopInternal(): Unit = {
    if (started.compareAndSet(true, false)) {
      serverThread.interrupt()
      stopServer(Some(10L), Some(TimeUnit.SECONDS))
      info(s"$getName has stoppped")
    }
  }

  override def stop(): Unit = {
    super.stop()
    stopInternal()
  }

  def stopServer(timeout: Option[Long] = None, unit: Option[TimeUnit] = None): Unit = {
    if (server != null) {
      if (timeout.isDefined && unit.isDefined) {
        server.shutdown()
        server.awaitTermination(timeout.get, unit.get)
      } else {
        server.shutdown()
      }
    }
  }

  override def run(): Unit = {
    try {
      server.start()
      info("gRPC Server Start Success")
    } catch {
      case _: InterruptedException => error(s"$getName is interrupted")
      case t: Throwable =>
        error(s"Error starting $getName", t)
        System.exit(-1)
    }
  }

  override def connectionUrl: String = {
    val host = (conf.get(FRONTEND_ADVERTISED_HOST), serverHost) match {
      case (Some(advertisedHost), _) => advertisedHost
      case (None, Some(h)) => h
      case (None, None) => serverAddr.getHostAddress
    }
    s"sc://$host:$portNum"
  }

}
