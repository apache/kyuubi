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

import java.net.InetSocketAddress
import java.util.UUID
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._

import org.mockito.Mockito.when
import org.scalatestplus.mockito.MockitoSugar.mock

import org.apache.kyuubi.{KyuubiFunSuite, KyuubiSQLException}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.{SERVER_LIMIT_CONNECTIONS_PER_USER, SERVER_LIMIT_ENGINE_CREATION}
import org.apache.kyuubi.metrics.MetricsConstants.GRPC_CONN_FAIL
import org.apache.kyuubi.metrics.MetricsSystem

class KyuubiGrpcSessionManagerSuite extends KyuubiFunSuite {

  private class SlowOpeningSessionManager(openMillis: Long, failFirstOpen: Boolean = false)
    extends KyuubiGrpcSessionManager {
    val openCount = new AtomicInteger(0)

    override protected def openNewSession(sessionKey: GrpcSessionHandle): KyuubiGrpcSession = {
      val attempt = openCount.incrementAndGet()
      Thread.sleep(openMillis)
      if (failFirstOpen && attempt == 1) {
        throw new IllegalStateException("engine launch failed")
      }
      mock[KyuubiGrpcSession]
    }
  }

  private def runConcurrently[T](tasks: Seq[() => T]): Seq[T] = {
    val executor = Executors.newFixedThreadPool(tasks.size)
    try {
      val startSignal = new CountDownLatch(1)
      val futures = tasks.map { task =>
        executor.submit(() => {
          startSignal.await()
          task()
        })
      }
      startSignal.countDown()
      futures.map(_.get(30, TimeUnit.SECONDS))
    } finally {
      executor.shutdownNow()
    }
  }

  test("all sessions share the single operation manager registered as a service") {
    val manager = new KyuubiGrpcSessionManager
    assert(manager.operationManager eq manager.operationManager)
  }

  test("concurrent first requests of the same session open exactly one session") {
    val manager = new SlowOpeningSessionManager(openMillis = 300)
    val sessionKey = new GrpcSessionHandle("alice", UUID.randomUUID().toString)

    val sessions = runConcurrently(Seq.fill(8)(() =>
      manager.getOrCreateSession(sessionKey, None)))

    assert(manager.openCount.get() == 1)
    assert(sessions.distinct.size == 1)
  }

  test("different sessions are opened in parallel") {
    val openMillis = 600L
    val manager = new SlowOpeningSessionManager(openMillis)
    val keys = Seq("alice", "bob").map(new GrpcSessionHandle(_, UUID.randomUUID().toString))

    val start = System.nanoTime()
    val sessions = runConcurrently(keys.map(key => () => manager.getOrCreateSession(key, None)))
    val elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)

    assert(manager.openCount.get() == 2)
    assert(sessions.distinct.size == 2)
    assert(elapsedMillis < 2 * openMillis, s"sessions were opened one by one: $elapsedMillis ms")
  }

  test("a failed open does not poison the next request of the same session") {
    val manager = new SlowOpeningSessionManager(openMillis = 10, failFirstOpen = true)
    val sessionKey = new GrpcSessionHandle("alice", UUID.randomUUID().toString)

    intercept[IllegalStateException](manager.getOrCreateSession(sessionKey, None))
    val session = manager.getOrCreateSession(sessionKey, None)

    assert(session != null)
    assert(manager.openCount.get() == 2)
    assert(manager.getOrCreateSession(sessionKey, None) eq session)
    assert(manager.openCount.get() == 2)
  }

  test("requests that wait for a failed open and that come after it open one session") {
    val manager = new SlowOpeningSessionManager(openMillis = 300, failFirstOpen = true)
    val sessionKey = new GrpcSessionHandle("alice", UUID.randomUUID().toString)

    def requestAfter(delayMillis: Long): () => Option[KyuubiGrpcSession] = () => {
      Thread.sleep(delayMillis)
      try {
        Some(manager.getOrCreateSession(sessionKey, None))
      } catch {
        case _: IllegalStateException => None
      }
    }

    // the first one fails, the second waits for it, the third comes while the second opens
    val sessions =
      runConcurrently(Seq(requestAfter(0), requestAfter(50), requestAfter(400))).flatten

    assert(sessions.size == 2)
    assert(sessions.distinct.size == 1)
    assert(manager.openCount.get() == 2)
  }

  test("a session whose engine is gone is replaced by a new one") {
    val manager = new SlowOpeningSessionManager(openMillis = 10)
    val sessionKey = new GrpcSessionHandle("alice", UUID.randomUUID().toString)
    val first = manager.getOrCreateSession(sessionKey, None)
    assert(manager.getOrCreateSession(sessionKey, None) eq first)

    when(first.engineBroken).thenReturn(true)
    val second = manager.getOrCreateSession(sessionKey, None)

    assert(second ne first)
    assert(manager.openCount.get() == 2)
    assert(manager.getOrCreateSession(sessionKey, None) eq second)
  }

  test("a closed session is not served to the calls without a user context any more") {
    val manager = new KyuubiGrpcSessionManager {
      override protected def openNewSession(sessionKey: GrpcSessionHandle): KyuubiGrpcSession = {
        val session = mock[KyuubiGrpcSession]
        when(session.handle).thenReturn(sessionKey)
        when(session.user).thenReturn(sessionKey.userId)
        when(session.name).thenReturn(None)
        setSession(sessionKey, session)
        session
      }
    }
    val sessionKey = new GrpcSessionHandle("alice", UUID.randomUUID().toString)
    val address = new InetSocketAddress("10.0.0.1", 40000)
    val session = manager.getOrCreateSession(sessionKey, None)
    manager.registerConnectionSession(address, Some("alice"), session)
    assert(manager.getConnectionSession(address, Some("alice")) eq session)

    // what the idle checker does
    manager.closeSession(sessionKey)

    assert(manager.getConnectionSession(address, Some("alice")) == null)
  }

  private class ClosingOnDisconnectManager(
      delayMillis: Long,
      closeWhenDisconnected: Boolean = true) extends KyuubiGrpcSessionManager {
    override protected def closeOnDisconnect: Boolean = closeWhenDisconnected

    override protected def closeOnDisconnectDelayMillis: Long = delayMillis

    var customize: KyuubiGrpcSession => Unit = (_: KyuubiGrpcSession) => ()

    override protected def openNewSession(sessionKey: GrpcSessionHandle): KyuubiGrpcSession = {
      val session = mock[KyuubiGrpcSession]
      when(session.handle).thenReturn(sessionKey)
      when(session.user).thenReturn(sessionKey.userId)
      when(session.name).thenReturn(None)
      customize(session)
      setSession(sessionKey, session)
      session
    }
  }

  private val clientAddress = new InetSocketAddress("10.0.0.1", 40000)

  test("a session is closed when its connection is gone and it is not used for the delay") {
    val manager = new ClosingOnDisconnectManager(delayMillis = 300)
    val sessionKey = new GrpcSessionHandle("alice", UUID.randomUUID().toString)
    val session = manager.getOrCreateSession(sessionKey, None)
    manager.registerConnectionSession(clientAddress, Some("alice"), session)

    manager.unregisterConnection(clientAddress)
    assert(manager.findSession(sessionKey).contains(session), "it is kept for the delay")

    eventually(timeout(5.seconds), interval(50.milliseconds)) {
      assert(manager.findSession(sessionKey).isEmpty)
    }
    manager.stopDisconnectCloser()
  }

  test("a session its client came back to over another connection is not closed") {
    val manager = new ClosingOnDisconnectManager(delayMillis = 300)
    val sessionKey = new GrpcSessionHandle("alice", UUID.randomUUID().toString)
    val session = manager.getOrCreateSession(sessionKey, None)
    manager.registerConnectionSession(clientAddress, Some("alice"), session)

    manager.unregisterConnection(clientAddress)
    manager.registerConnectionSession(
      new InetSocketAddress("10.0.0.1", 40001),
      Some("alice"),
      session)

    Thread.sleep(900)
    assert(manager.findSession(sessionKey).contains(session))
    manager.stopDisconnectCloser()
  }

  test("a session used after its connection is gone is closed the delay after that use") {
    val manager = new ClosingOnDisconnectManager(delayMillis = 600)
    val sessionKey = new GrpcSessionHandle("alice", UUID.randomUUID().toString)
    // a call that came in 400 ms after the connection was gone, over another that has closed
    manager.customize = { session =>
      when(session.lastAccessTime).thenReturn(System.currentTimeMillis() + 400)
      ()
    }
    val session = manager.getOrCreateSession(sessionKey, None)
    manager.registerConnectionSession(clientAddress, Some("alice"), session)

    manager.unregisterConnection(clientAddress)

    Thread.sleep(700)
    assert(manager.findSession(sessionKey).contains(session), "closed at the first check")
    eventually(timeout(5.seconds), interval(50.milliseconds)) {
      assert(manager.findSession(sessionKey).isEmpty)
    }
    manager.stopDisconnectCloser()
  }

  test("a session with a call in progress is not closed") {
    val manager = new ClosingOnDisconnectManager(delayMillis = 200)
    val sessionKey = new GrpcSessionHandle("alice", UUID.randomUUID().toString)
    manager.customize = { session =>
      when(session.hasActiveCalls).thenReturn(true)
      ()
    }
    val session = manager.getOrCreateSession(sessionKey, None)
    manager.registerConnectionSession(clientAddress, Some("alice"), session)

    manager.unregisterConnection(clientAddress)

    Thread.sleep(700)
    assert(manager.findSession(sessionKey).contains(session))
    manager.stopDisconnectCloser()
  }

  test("sessions are kept when kyuubi.session.close.on.disconnect is off") {
    val manager = new ClosingOnDisconnectManager(delayMillis = 100, closeWhenDisconnected = false)
    val sessionKey = new GrpcSessionHandle("alice", UUID.randomUUID().toString)
    val session = manager.getOrCreateSession(sessionKey, None)
    manager.registerConnectionSession(clientAddress, Some("alice"), session)

    manager.unregisterConnection(clientAddress)

    Thread.sleep(600)
    assert(manager.findSession(sessionKey).contains(session))
    manager.stopDisconnectCloser()
  }

  private def sessionOf(user: String): KyuubiGrpcSession = {
    val session = mock[KyuubiGrpcSession]
    when(session.user).thenReturn(user)
    session
  }

  test("users behind one address get their own session of the connection") {
    val manager = new KyuubiGrpcSessionManager
    val address = new InetSocketAddress("10.0.0.1", 40000)
    val (alice, bob) = (sessionOf("alice"), sessionOf("bob"))
    manager.registerConnectionSession(address, Some("alice"), alice)
    manager.registerConnectionSession(address, Some("bob"), bob)

    assert(manager.getConnectionSession(address, Some("alice")) eq alice)
    assert(manager.getConnectionSession(address, Some("bob")) eq bob)
    assert(manager.getConnectionSession(address, Some("carol")) == null)
  }

  test("a session registered without authentication is not served to an authenticated user") {
    val manager = new KyuubiGrpcSessionManager
    val address = new InetSocketAddress("10.0.0.1", 40000)
    manager.registerConnectionSession(address, None, sessionOf("alice"))

    assert(manager.getConnectionSession(address, Some("alice")) == null)
    assert(manager.getConnectionSession(address, None) != null)
  }

  test("a session of another owner is never served") {
    val manager = new KyuubiGrpcSessionManager
    val address = new InetSocketAddress("10.0.0.1", 40000)
    manager.registerConnectionSession(address, Some("bob"), sessionOf("alice"))

    assert(manager.getConnectionSession(address, Some("bob")) == null)
  }

  test("closing a connection forgets its sessions only") {
    val manager = new KyuubiGrpcSessionManager
    val closed = new InetSocketAddress("10.0.0.1", 40000)
    val open = new InetSocketAddress("10.0.0.1", 40001)
    manager.registerConnectionSession(closed, Some("alice"), sessionOf("alice"))
    manager.registerConnectionSession(closed, Some("bob"), sessionOf("bob"))
    manager.registerConnectionSession(open, Some("alice"), sessionOf("alice"))

    manager.unregisterConnection(closed)

    assert(manager.getConnectionSession(closed, Some("alice")) == null)
    assert(manager.getConnectionSession(closed, Some("bob")) == null)
    assert(manager.getConnectionSession(open, Some("alice")) != null)
  }

  private def handleOf(user: String): GrpcSessionHandle =
    new GrpcSessionHandle(user, UUID.randomUUID().toString)

  test("the connection limit of a user of the admin applies to its gRPC sessions") {
    val manager = new SlowOpeningSessionManager(openMillis = 0)
    manager.initialize(KyuubiConf(false).set(SERVER_LIMIT_CONNECTIONS_PER_USER, 1))
    val first = handleOf("alice")
    manager.getOrCreateSession(first, None)

    val e = intercept[KyuubiSQLException](manager.getOrCreateSession(handleOf("alice"), None))
    assert(e.getMessage.contains("alice"))
    // the limit is the one of a user, and a session that is used again is not a new one
    manager.getOrCreateSession(handleOf("bob"), None)
    manager.getOrCreateSession(first, None)
    assert(manager.openCount.get() === 2)

    // the session that is closed gives its place back
    intercept[Exception](manager.closeSession(first))
    manager.getOrCreateSession(handleOf("alice"), None)
  }

  test("a session that fails to open does not keep the place it was counted in") {
    val manager = new SlowOpeningSessionManager(openMillis = 0, failFirstOpen = true)
    manager.initialize(KyuubiConf(false).set(SERVER_LIMIT_CONNECTIONS_PER_USER, 1))
    intercept[IllegalStateException](manager.getOrCreateSession(handleOf("alice"), None))
    manager.getOrCreateSession(handleOf("alice"), None)
  }

  test("nothing is limited unless the admin limits it") {
    val manager = new SlowOpeningSessionManager(openMillis = 0)
    manager.initialize(KyuubiConf(false))
    (1 to 5).foreach(_ => manager.getOrCreateSession(handleOf("alice"), None))
    assert(manager.openCount.get() === 5)
    assert(manager.engineStartupProcessSemaphore.isEmpty)
  }

  test("the engines that start at once are limited as the admin set") {
    val manager = new SlowOpeningSessionManager(openMillis = 0)
    manager.initialize(KyuubiConf(false).set(SERVER_LIMIT_ENGINE_CREATION, 2))
    assert(manager.engineStartupProcessSemaphore.map(_.availablePermits()) === Some(2))
  }

  test("the sessions that are refused or fail to open are counted") {
    val metrics = new MetricsSystem
    metrics.initialize(KyuubiConf(false))
    metrics.start()
    try {
      val manager = new SlowOpeningSessionManager(openMillis = 0, failFirstOpen = true)
      manager.initialize(KyuubiConf(false).set(SERVER_LIMIT_CONNECTIONS_PER_USER, 1))
      // fails to open
      intercept[IllegalStateException](manager.getOrCreateSession(handleOf("alice"), None))
      manager.getOrCreateSession(handleOf("alice"), None)
      // refused by the limit
      intercept[KyuubiSQLException](manager.getOrCreateSession(handleOf("alice"), None))
      assert(MetricsSystem.counterValue(GRPC_CONN_FAIL) === Some(2))
      assert(MetricsSystem.counterValue(s"$GRPC_CONN_FAIL.alice") === Some(2))
    } finally {
      metrics.stop()
    }
  }
}
