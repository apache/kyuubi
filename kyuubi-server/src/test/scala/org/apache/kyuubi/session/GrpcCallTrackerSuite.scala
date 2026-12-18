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

import java.util.concurrent.atomic.AtomicInteger

import io.grpc.stub.StreamObserver

import org.apache.kyuubi.KyuubiFunSuite

class GrpcCallTrackerSuite extends KyuubiFunSuite {

  private class Recorder extends StreamObserver[String] {
    val values = scala.collection.mutable.Buffer[String]()
    var error: Option[Throwable] = None
    var completed = false
    override def onNext(value: String): Unit = values += value
    override def onError(t: Throwable): Unit = error = Some(t)
    override def onCompleted(): Unit = completed = true
  }

  test("a call is served until it completes, and the session is touched at both ends") {
    val touches = new AtomicInteger(0)
    val tracker = new GrpcCallTracker(() => touches.incrementAndGet())
    val recorder = new Recorder
    val observer = tracker.track(recorder)
    assert(tracker.activeCalls === 1)
    assert(touches.get() === 1)

    observer.onNext("a")
    observer.onNext("b")
    assert(recorder.values === Seq("a", "b"))
    assert(tracker.activeCalls === 1)

    observer.onCompleted()
    assert(recorder.completed)
    assert(tracker.activeCalls === 0)
    assert(touches.get() === 2)
  }

  test("a call that fails is not served any more") {
    val tracker = new GrpcCallTracker(() => ())
    val recorder = new Recorder
    val failure = new RuntimeException("failed")
    tracker.track(recorder).onError(failure)
    assert(recorder.error.contains(failure))
    assert(tracker.activeCalls === 0)
  }

  test("a call is counted out once, however many times it ends") {
    val tracker = new GrpcCallTracker(() => ())
    val first = tracker.track(new Recorder)
    val second = tracker.track(new Recorder)
    assert(tracker.activeCalls === 2)
    first.onCompleted()
    first.onError(new RuntimeException)
    first.onCompleted()
    assert(tracker.activeCalls === 1)
    second.onCompleted()
    assert(tracker.activeCalls === 0)
  }

  test("a call is counted out even when its answer can not be delivered") {
    val tracker = new GrpcCallTracker(() => ())
    val broken = new StreamObserver[String] {
      override def onNext(value: String): Unit = {}
      override def onError(t: Throwable): Unit = throw new IllegalStateException("closed")
      override def onCompleted(): Unit = throw new IllegalStateException("closed")
    }
    intercept[IllegalStateException](tracker.track(broken).onCompleted())
    assert(tracker.activeCalls === 0)
  }
}
