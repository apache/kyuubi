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

import java.util.UUID
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import org.scalatestplus.mockito.MockitoSugar.mock

import org.apache.kyuubi.KyuubiFunSuite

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
}
