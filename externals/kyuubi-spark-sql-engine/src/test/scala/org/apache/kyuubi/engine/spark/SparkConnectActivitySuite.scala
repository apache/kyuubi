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

package org.apache.kyuubi.engine.spark

import org.apache.spark.scheduler.{JobSucceeded, SparkListenerJobEnd, SparkListenerJobStart}
import org.apache.spark.sql.connect.service.{SparkListenerConnectOperationCanceled, SparkListenerConnectOperationClosed, SparkListenerConnectOperationFailed, SparkListenerConnectOperationFinished, SparkListenerConnectOperationStarted}

import org.apache.kyuubi.KyuubiFunSuite

class SparkConnectActivitySuite extends KyuubiFunSuite {

  private var now = 1000L
  private def newActivity(): SparkConnectActivity = new SparkConnectActivity(() => now)
  private def start(id: Int) = SparkListenerJobStart(id, now, Seq.empty)
  private def end(id: Int) = SparkListenerJobEnd(id, now, JobSucceeded)

  test("an engine that has not run a job has no client") {
    now = 1000L
    val activity = newActivity()
    assert(activity.activeUserSessionCount === 0)
    assert(activity.latestActivity(0L) === 1000L)
  }

  test("an engine with a running job is a client and keeps its latest activity current") {
    now = 1000L
    val activity = newActivity()
    activity.onJobStart(start(1))
    activity.onJobStart(start(2))
    now = 5000L
    assert(activity.activeUserSessionCount === 1)
    assert(activity.latestActivity(0L) === 5000L)
    activity.onJobEnd(end(1))
    assert(activity.activeUserSessionCount === 1)
    activity.onJobEnd(end(2))
    assert(activity.activeUserSessionCount === 0)
  }

  test("the idle time counts from the end of the last job") {
    now = 1000L
    val activity = newActivity()
    activity.onJobStart(start(1))
    now = 2000L
    activity.onJobEnd(end(1))
    now = 60000L
    assert(activity.latestActivity(0L) === 2000L)
  }

  test("the later of a job and a Kyuubi logout counts") {
    now = 1000L
    val activity = newActivity()
    activity.onJobStart(start(1))
    activity.onJobEnd(end(1))
    assert(activity.latestActivity(9000L) === 9000L)
    now = 20000L
    activity.onJobStart(start(2))
    activity.onJobEnd(end(2))
    assert(activity.latestActivity(9000L) === 20000L)
  }

  test("an end without a start does not make the count negative") {
    now = 1000L
    val activity = newActivity()
    activity.onJobEnd(end(1))
    activity.onJobStart(start(2))
    assert(activity.activeUserSessionCount === 1)
  }

  private def operationStarted(id: String) = SparkListenerConnectOperationStarted(
    "tag",
    id,
    now,
    "session",
    "alice",
    "alice",
    "select 1",
    Set.empty,
    Map.empty)
  private def operationFinished(id: String) =
    SparkListenerConnectOperationFinished("tag", id, now, Some(1L), Map.empty)

  test("a statement that runs no job is a client while it runs") {
    now = 1000L
    val activity = newActivity()
    activity.onOtherEvent(operationStarted("op-1"))
    now = 5000L
    assert(activity.activeUserSessionCount === 1)
    assert(activity.latestActivity(0L) === 5000L)
    now = 6000L
    activity.onOtherEvent(operationFinished("op-1"))
    assert(activity.activeUserSessionCount === 0)
    now = 60000L
    assert(activity.latestActivity(0L) === 6000L)
  }

  test("an operation ends once, however it ends") {
    now = 1000L
    val activity = newActivity()
    activity.onOtherEvent(operationStarted("op-1"))
    activity.onOtherEvent(operationStarted("op-2"))
    activity.onOtherEvent(operationStarted("op-3"))
    activity.onOtherEvent(SparkListenerConnectOperationFailed(
      "tag",
      "op-1",
      now,
      "error",
      Map.empty))
    activity.onOtherEvent(SparkListenerConnectOperationCanceled("tag", "op-2", now, Map.empty))
    assert(activity.activeUserSessionCount === 1)
    // the close that follows the end of an operation, or a repeated end, count nothing more
    activity.onOtherEvent(SparkListenerConnectOperationClosed("tag", "op-1", now, Map.empty))
    activity.onOtherEvent(operationFinished("op-2"))
    assert(activity.activeUserSessionCount === 1)
    activity.onOtherEvent(operationFinished("op-3"))
    assert(activity.activeUserSessionCount === 0)
  }

  test("an end of an operation that was not seen to start does not make a client") {
    now = 1000L
    val activity = newActivity()
    activity.onOtherEvent(operationFinished("op-1"))
    assert(activity.activeUserSessionCount === 0)
  }

  test("jobs and operations are clients together") {
    now = 1000L
    val activity = newActivity()
    activity.onJobStart(start(1))
    activity.onOtherEvent(operationStarted("op-1"))
    activity.onJobEnd(end(1))
    assert(activity.activeUserSessionCount === 1)
    activity.onOtherEvent(operationFinished("op-1"))
    assert(activity.activeUserSessionCount === 0)
  }
}
