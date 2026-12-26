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

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import io.grpc.stub.StreamObserver

/**
 * Tells a session which of its calls are still being served. The idle timeout of a session
 * counts from its last access, and a call that runs longer than the timeout, such as a query
 * whose result is streamed for hours, must not let the session expire in the middle of it.
 *
 * @param touch records an access of the session, it is run when a call starts and when it ends
 */
private[kyuubi] class GrpcCallTracker(touch: () => Unit) {

  private val active = new AtomicInteger(0)

  def activeCalls: Int = active.get()

  /** The observer to answer a call with, the call is served until it completes or fails. */
  def track[T](observer: StreamObserver[T]): StreamObserver[T] = {
    active.incrementAndGet()
    touch()
    val finished = new AtomicBoolean(false)
    def finish(): Unit = {
      if (finished.compareAndSet(false, true)) {
        active.decrementAndGet()
        touch()
      }
    }
    new StreamObserver[T] {
      override def onNext(value: T): Unit = observer.onNext(value)

      override def onError(t: Throwable): Unit =
        try observer.onError(t)
        finally finish()

      override def onCompleted(): Unit =
        try observer.onCompleted()
        finally finish()
    }
  }
}
