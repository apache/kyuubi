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

import java.net.SocketAddress
import java.util.concurrent.ConcurrentHashMap

import org.apache.kyuubi.KyuubiSQLException
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.engine.KyuubiApplicationManager
import org.apache.kyuubi.operation.KyuubiGrpcOperationManager

class KyuubiGrpcSessionManager extends GrpcSessionManager("KyuubiGrpcSessionManager") {

  val applicationManager = new KyuubiApplicationManager(None)

  override protected def isServer: Boolean = true

  // Must be a val: the manager is registered as a service of this session manager, and the
  // operations of all sessions have to live in that single instance.
  override val operationManager: KyuubiGrpcOperationManager = new KyuubiGrpcOperationManager

  private val handleToSession = new ConcurrentHashMap[GrpcSessionHandle, KyuubiGrpcSession]

  // Opening a session blocks until its engine is launched. Concurrent first requests of the same
  // session must wait for each other, otherwise each of them opens a session and launches an
  // engine, while requests of different sessions must not block each other.
  private val creationLocks = new ConcurrentHashMap[GrpcSessionHandle, AnyRef]()

  private val connectionToSession = new ConcurrentHashMap[SocketAddress, KyuubiGrpcSession]()

  override def initialize(conf: KyuubiConf): Unit = {
    this.conf = conf
    addService(applicationManager)
    super.initialize(conf)
  }

  override def getOrCreateSession(
      sessionKey: GrpcSessionHandle,
      previouslyObservedSesssionId: Option[String]): KyuubiGrpcSession = {
    Option(handleToSession.get(sessionKey)).getOrElse {
      val creationLock = creationLocks.computeIfAbsent(sessionKey, _ => new Object)
      creationLock.synchronized {
        // another request of the same session may have opened it while this one was waiting
        Option(handleToSession.get(sessionKey)).getOrElse {
          try {
            val session = openNewSession(sessionKey)
            handleToSession.put(sessionKey, session)
            session
          } catch {
            case e: Throwable =>
              creationLocks.remove(sessionKey)
              throw e
          }
        }
      }
    }
  }

  protected def openNewSession(sessionKey: GrpcSessionHandle): KyuubiGrpcSession = {
    info(s"Opening session $sessionKey")
    val session = new KyuubiGrpcSession(sessionKey, Map.empty, this.conf.clone, this)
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
    super.closeSession(handle)
    handleToSession.remove(handle)
    creationLocks.remove(handle)
  }

  private[kyuubi] def registerConnectionSession(
      remoteAddress: SocketAddress,
      session: KyuubiGrpcSession): Unit = {
    if (remoteAddress != null) {
      connectionToSession.put(remoteAddress, session)
    }
  }

  private[kyuubi] def getConnectionSession(remoteAddress: SocketAddress): KyuubiGrpcSession = {
    if (remoteAddress == null) null else connectionToSession.get(remoteAddress)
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
