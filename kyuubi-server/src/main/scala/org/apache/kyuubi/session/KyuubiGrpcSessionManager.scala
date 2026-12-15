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

import java.net.{InetSocketAddress, SocketAddress}
import java.util.concurrent.{ConcurrentHashMap, Semaphore}

import scala.util.control.NonFatal

import org.apache.kyuubi.KyuubiSQLException
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.SERVER_LIMIT_ENGINE_CREATION
import org.apache.kyuubi.engine.KyuubiApplicationManager
import org.apache.kyuubi.operation.KyuubiGrpcOperationManager
import org.apache.kyuubi.plugin.{GroupProvider, PluginLoader, SessionConfAdvisor}
import org.apache.kyuubi.server.KyuubiGrpcMetrics
import org.apache.kyuubi.service.GrpcRemoteAddressInterceptor

class KyuubiGrpcSessionManager extends GrpcSessionManager("KyuubiGrpcSessionManager") {

  val applicationManager = new KyuubiApplicationManager(None)

  // lazy is required for plugins since the conf is null when this class initialization
  lazy val sessionConfAdvisor: Seq[SessionConfAdvisor] = PluginLoader.loadSessionConfAdvisor(conf)
  lazy val groupProvider: GroupProvider = PluginLoader.loadGroupProvider(conf)

  override protected def isServer: Boolean = true

  // Must be a val: the manager is registered as a service of this session manager, and the
  // operations of all sessions have to live in that single instance.
  override val operationManager: KyuubiGrpcOperationManager = new KyuubiGrpcOperationManager

  private val handleToSession = new ConcurrentHashMap[GrpcSessionHandle, KyuubiGrpcSession]

  // The limits of the connections an admin set with kyuubi.server.limit.connections.*, which
  // count the sessions of this frontend, as the ones of the Thrift and REST frontends count theirs.
  private var limiter: Option[SessionLimiter] = None

  // What the limiter counted for a session that is open, given back when it closes.
  private val limitedSessions = new ConcurrentHashMap[SessionHandle, UserIpAddress]()

  // kyuubi.server.limit.engine.creation, the engines that are being started at once
  var engineStartupProcessSemaphore: Option[Semaphore] = None

  // Opening a session blocks until its engine is launched. Concurrent first requests of the same
  // session must wait for each other, otherwise each of them opens a session and launches an
  // engine, while requests of different sessions must not block each other.
  private val creationLocks = new ConcurrentHashMap[GrpcSessionHandle, AnyRef]()

  // Keyed by the user as well: behind a load balancer or NAT the calls of several users arrive
  // from one address, and a call must never be routed to the session of another user.
  private val connectionToSession =
    new ConcurrentHashMap[(SocketAddress, Option[String]), KyuubiGrpcSession]()

  override def initialize(conf: KyuubiConf): Unit = {
    this.conf = conf
    limiter = SessionLimiter.forInteractiveSessions(conf)
    engineStartupProcessSemaphore = conf.get(SERVER_LIMIT_ENGINE_CREATION)
      .filter(_ > 0).map(new Semaphore(_))
    addService(applicationManager)
    super.initialize(conf)
  }

  override def getOrCreateSession(
      sessionKey: GrpcSessionHandle,
      previouslyObservedSesssionId: Option[String]): KyuubiGrpcSession = {
    liveSession(sessionKey).getOrElse {
      val creationLock = creationLocks.computeIfAbsent(sessionKey, _ => new Object)
      creationLock.synchronized {
        // another request of the same session may have opened it while this one was waiting
        // The lock is kept when the open fails: a request that waits on it and one that comes
        // after the failure would otherwise lock different objects and open the session twice.
        // It is dropped when the session is closed.
        liveSession(sessionKey).getOrElse {
          val session = openWithinLimits(sessionKey)
          handleToSession.put(sessionKey, session)
          session
        }
      }
    }
  }

  /**
   * The open session of the key. A session whose engine is gone is closed and not returned, so
   * the client gets a new session with a new engine, as it does for a Thrift connection that
   * has to be reopened, instead of failing until it is closed.
   */
  private[kyuubi] def findSession(sessionKey: GrpcSessionHandle): Option[KyuubiGrpcSession] =
    liveSession(sessionKey)

  private def liveSession(sessionKey: GrpcSessionHandle): Option[KyuubiGrpcSession] = {
    Option(handleToSession.get(sessionKey)).filter { session =>
      val broken = session.engineBroken
      // only one of the requests that notice it closes the session
      if (broken && handleToSession.remove(sessionKey, session)) {
        warn(s"The engine of the session $sessionKey is not reachable, replacing the session")
        unregisterConnectionSession(session)
        try {
          closeSession(sessionKey)
        } catch {
          case NonFatal(e) => warn(s"Error closing session for $sessionKey", e)
        }
      }
      !broken
    }
  }

  /**
   * Opens the session if the admin's limits of the connections of its user and client allow
   * it. The client address is the one of the connection of the request being served.
   */
  private def openWithinLimits(sessionKey: GrpcSessionHandle): KyuubiGrpcSession = {
    val userIpAddress = UserIpAddress(
      sessionKey.userId,
      GrpcRemoteAddressInterceptor.get() match {
        case address: InetSocketAddress if address.getAddress != null =>
          address.getAddress.getHostAddress
        case _ => ""
      })
    try {
      limiter.foreach(_.increment(userIpAddress))
    } catch {
      case e: Throwable =>
        KyuubiGrpcMetrics.sessionOpenFailed(sessionKey.userId)
        throw e
    }
    try {
      val session = openNewSession(sessionKey)
      limitedSessions.put(sessionKey, userIpAddress)
      session
    } catch {
      case e: Throwable =>
        limiter.foreach(_.decrement(userIpAddress))
        KyuubiGrpcMetrics.sessionOpenFailed(sessionKey.userId)
        throw e
    }
  }

  protected def openNewSession(sessionKey: GrpcSessionHandle): KyuubiGrpcSession = {
    info(s"Opening session $sessionKey")
    // the defaults of the user, `___user___.key`, as the sessions of the other frontends get them
    val userConf = getConf.getUserDefaults(sessionKey.userId)
    val session = new KyuubiGrpcSession(sessionKey, Map.empty, userConf, this)
    val handle = session.handle
    try {
      setSession(handle, session)
      session.open()
      logSessionCountInfo(session, "opened")
    } catch {
      case e: Exception =>
        try {
          closeSession(handle)
        } catch {
          case t: Throwable =>
            warn(s"Error closing session for $sessionKey", t)
        }
        throw KyuubiSQLException(e)
    }
    session
  }

  override def closeSession(handle: SessionHandle): Unit = {
    try {
      super.closeSession(handle)
      handleToSession.remove(handle)
      creationLocks.remove(handle)
    } finally {
      // given back whatever the close did, the session is not counted any more
      Option(limitedSessions.remove(handle)).foreach(userIpAddress =>
        limiter.foreach(_.decrement(userIpAddress)))
    }
  }

  /**
   * Remembers the session of the connection for the calls that carry no user context, which
   * are proxied as they are. `authenticatedUser` is the user the transport authenticated, none
   * when authentication is disabled.
   */
  private[kyuubi] def registerConnectionSession(
      remoteAddress: SocketAddress,
      authenticatedUser: Option[String],
      session: KyuubiGrpcSession): Unit = {
    if (remoteAddress != null) {
      connectionToSession.put((remoteAddress, authenticatedUser), session)
    }
  }

  private[kyuubi] def getConnectionSession(
      remoteAddress: SocketAddress,
      authenticatedUser: Option[String]): KyuubiGrpcSession = {
    if (remoteAddress == null) {
      null
    } else {
      val session = connectionToSession.get((remoteAddress, authenticatedUser))
      // the key already says so, the owner is checked again as the last line of defence
      if (session != null && authenticatedUser.forall(_ == session.user)) session else null
    }
  }

  /** Forgets what is known about a connection that is closed, its address can be reused. */
  private[kyuubi] def unregisterConnection(remoteAddress: SocketAddress): Unit = {
    connectionToSession.keySet().removeIf(_._1 == remoteAddress)
  }

  private[kyuubi] def unregisterConnectionSession(session: KyuubiGrpcSession): Unit = {
    val iterator = connectionToSession.entrySet().iterator()
    while (iterator.hasNext) {
      if (iterator.next().getValue eq session) {
        iterator.remove()
      }
    }
  }
}
