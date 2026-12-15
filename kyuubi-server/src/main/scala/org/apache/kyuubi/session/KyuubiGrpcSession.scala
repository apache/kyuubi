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

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import io.grpc.ConnectivityState
import io.grpc.stub.StreamObserver

import org.apache.kyuubi.{KyuubiSQLException, Logging}
import org.apache.kyuubi.client.KyuubiGrpcClient
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.config.KyuubiReservedKeys._
import org.apache.kyuubi.engine.{EngineRef, ShareLevel}
import org.apache.kyuubi.events.KyuubiSessionEvent
import org.apache.kyuubi.ha.client.DiscoveryClientProvider.withDiscoveryClient
import org.apache.kyuubi.ha.client.ServiceNodeInfo
import org.apache.kyuubi.operation.{Operation, OperationHandle}
import org.apache.kyuubi.operation.log.OperationLog
import org.apache.kyuubi.plugin.SessionConfAdvisor
import org.apache.kyuubi.session.SessionType.SessionType
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.TProtocolVersion

class KyuubiGrpcSession(
    sessionKey: GrpcSessionHandle,
    conf: Map[String, String],
    sessionConf: KyuubiConf,
    sessionManager: KyuubiGrpcSessionManager) extends KyuubiSession(
    protocol = TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V11,
    user = sessionKey.userId,
    password = "",
    ipAddress = "",
    conf,
    sessionManager) {

  override val handle: GrpcSessionHandle = sessionKey

  // what the admin set for the user, read before the session conf can change it
  private val doAsEnabled: Boolean = sessionConf.get(ENGINE_DO_AS_ENABLED)

  private[kyuubi] val optimizedConf: Map[String, String] =
    KyuubiGrpcSession.applyConfAdvisors(sessionManager.sessionConfAdvisor, user, normalizedConf)

  optimizedConf.foreach {
    case (USE_CATALOG, _) =>
    case (USE_DATABASE, _) =>
    case (key, value) => sessionConf.set(key, value)
  }

  sessionConf.set(FRONTEND_PROTOCOLS, Seq("GRPC"))
  KyuubiGrpcSession.separateEngineSpace(sessionConf)

  lazy val engine: EngineRef = new EngineRef(
    sessionConf,
    user,
    doAsEnabled,
    sessionManager.groupProvider,
    handle.sessionId,
    sessionManager.applicationManager,
    sessionManager.engineStartupProcessSemaphore)
  private[kyuubi] val launchEngineOp = sessionManager.operationManager
    .newLaunchEngineOperation(this, sessionConf.get(SESSION_ENGINE_LAUNCH_ASYNC))

  @volatile private[kyuubi] var _client: KyuubiGrpcClient = _
  def client: KyuubiGrpcClient = _client

  /**
   * Whether the engine is known to be unreachable: the channel to it has failed to connect or is
   * shut down. It is not known before the first call, a channel connects when it is used.
   */
  private[kyuubi] def engineBroken: Boolean = {
    val current = _client
    current != null && (current.channel.getState(false) match {
      case ConnectivityState.TRANSIENT_FAILURE | ConnectivityState.SHUTDOWN => true
      case _ => false
    })
  }

  @volatile private var _engineSessionHandle: GrpcSessionHandle = _

  @volatile private var _engineWarnings: Seq[String] = Nil

  /** What the client has to be told about the engine, as it is not told by the engine itself. */
  def engineWarnings: Seq[String] = _engineWarnings

  @volatile private var openSessionError: Option[Throwable] = None

  private val calls = new GrpcCallTracker(() => withAcquireRelease()(()))

  /** Records that the client used the session, which is what its idle timeout counts from. */
  private[kyuubi] def touch(): Unit = withAcquireRelease()(())

  /** The observer to answer a call of the session with, it is not idle until the call ends. */
  private[kyuubi] def track[T](observer: StreamObserver[T]): StreamObserver[T] =
    calls.track(observer)

  // The calls to the engine are not operations of this session, so the operations alone do not
  // tell whether a client is still working: a call in progress does.
  override def getNoOperationTime: Long =
    if (hasActiveCalls) 0 else super.getNoOperationTime

  private[kyuubi] def hasActiveCalls: Boolean = calls.activeCalls > 0

  override def open(): Unit = {
    // we should call super.open before running launch engine operation
    super.open()
    runOperation(launchEngineOp)
    waitForEngineLaunched()
  }

  def getEngineNode: Option[ServiceNodeInfo] = {
    withDiscoveryClient(sessionConf) { discoveryClient =>
      engine.getServiceNode(discoveryClient, _client.hostPort)
    }
  }

  private[kyuubi] def openEngineSession(extraEngineLog: Option[OperationLog] = None): Unit = {
    withDiscoveryClient(sessionConf) { discoveryClient =>
      var openEngineSessionConf =
        optimizedConf ++ Map(KYUUBI_SESSION_HANDLE_KEY -> handle.sessionId)

      // An engine is launched with a new token, which is kept for the servers that do not launch
      // it. The conf of the session was applied before, so it can not override the token.
      var launchedToken: Option[String] = None
      val (host, port) = engine.getOrCreate(
        discoveryClient,
        extraEngineLog,
        engineConf => {
          val token = GrpcEngineToken.generate()
          GrpcEngineToken.publish(discoveryClient, engine.engineSpace, token)
          GrpcEngineToken.applyTo(engineConf, token)
          launchedToken = Some(token)
        })
      val engineToken =
        launchedToken.getOrElse(GrpcEngineToken.read(discoveryClient, engine.engineSpace))

      def deregisterEngine(): Unit =
        try {
          engine.deregister(discoveryClient, (host, port))
        } catch {
          case e: Throwable =>
            warn(s"Error on de-registering engine [${engine.engineSpace} $host:$port]", e)
        }

      try {
        _client =
          KyuubiGrpcClient.createClient(user, engineToken, host, port, openEngineSessionConf)
        _engineSessionHandle = new GrpcSessionHandle(_client.userId, _client.sessionId)
        _engineWarnings = GrpcEngineToken.warningsFor(engineSparkVersion())
        _engineWarnings.foreach(w => warn(s"Engine [$host:$port] of $user: $w"))
        logSessionInfo(s"Connected to engine [$host:$port] with ${_engineSessionHandle}]")
      } catch {
        case e: Throwable =>
          error(
            s"Opening engine [${engine.defaultEngineName} $host:$port]" +
              s" for $user session failed",
            e)
          openSessionError = Some(e)
          deregisterEngine()
          throw e
      }
    }
  }

  private def engineSparkVersion(): Option[String] = {
    try {
      Some(_client.sparkVersion())
    } catch {
      case NonFatal(e) =>
        warn(
          s"Failed to get the Spark version of the engine of $user, " +
            "its Spark Connect authentication is unknown",
          e)
        None
    }
  }

  override protected def runOperation(operation: Operation): OperationHandle = {
    if (operation != launchEngineOp) {
      try {
        waitForEngineLaunched()
      } catch {
        case t: Throwable =>
          operation.close()
          throw t
      }
    }
    super.runOperation(operation)
  }

  @volatile private var engineLaunched: Boolean = false

  private def waitForEngineLaunched(): Unit = {
    if (!engineLaunched) {
      Option(launchEngineOp).foreach { op =>
        val waitingStartTime = System.currentTimeMillis()
        logSessionInfo(s"Starting to wait the launch engine operation finished")

        op.getBackgroundHandle.get()

        val elapsedTime = System.currentTimeMillis() - waitingStartTime
        logSessionInfo(s"Engine has been launched, elapsed time: ${elapsedTime / 1000} s")

        if (_engineSessionHandle == null) {
          val ex = op.getStatus.exception.getOrElse(
            KyuubiSQLException(s"Failed to launch engine for $handle"))
          throw ex
        }

        engineLaunched = true
      }
    }
  }

  override val sessionType: SessionType = SessionType.INTERACTIVE

  override def getSessionEvent: Option[KyuubiSessionEvent] = None

  override def checkSessionAccessPathURIs(): Unit = {}

  override def close(): Unit = {
    super.close()
    try {
      if (_client != null) {
        _client.channel.shutdownNow()
      }
    } finally {
      if (engine != null) {
        engine.close()
        removeEngineToken()
      }
    }
  }

  // The engine of a connection is gone with it. The token of any other engine is replaced when
  // the next one is launched in its space, there is one node per user at most.
  private def removeEngineToken(): Unit = {
    if (ShareLevel.withName(sessionConf.get(ENGINE_SHARE_LEVEL)) == ShareLevel.CONNECTION) {
      try {
        withDiscoveryClient(sessionConf) { discoveryClient =>
          GrpcEngineToken.remove(discoveryClient, engine.engineSpace)
        }
      } catch {
        case NonFatal(e) => warn(s"Error on removing the token of ${engine.engineSpace}", e)
      }
    }
  }
}

object KyuubiGrpcSession extends Logging {

  private[kyuubi] val ENGINE_SUBDOMAIN = "grpc"

  /**
   * An engine space does not tell what protocol its engines speak, so the Spark Connect engine
   * of a user and the SQL engine of the same user, started by the Thrift or the REST frontend of
   * the same server, would be one and the same engine. A session that does not name a subdomain
   * gets one of its own.
   */
  private[kyuubi] def separateEngineSpace(conf: KyuubiConf): Unit = {
    if (conf.get(ENGINE_SHARE_LEVEL_SUBDOMAIN).isEmpty) {
      conf.set(ENGINE_SHARE_LEVEL_SUBDOMAIN.key, ENGINE_SUBDOMAIN)
    }
  }

  /**
   * The conf of a session with what the session conf advisors of the admin add to it. Every
   * advisor is given the conf the client sent, and the overlays are applied in their order.
   */
  private[kyuubi] def applyConfAdvisors(
      advisors: Seq[SessionConfAdvisor],
      user: String,
      conf: Map[String, String]): Map[String, String] = {
    val overlays = advisors.flatMap { advisor =>
      val overlay = advisor.getConfOverlay(user, conf.asJava)
      if (overlay == null) {
        warn(s"the server plugin ${advisor.getClass.getName} returned null for user: $user, " +
          "ignore it")
        None
      } else {
        Some(overlay.asScala.toMap)
      }
    }
    overlays.foldLeft(conf)(_ ++ _)
  }
}
