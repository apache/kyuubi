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

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobEnd, SparkListenerJobStart}
import org.apache.spark.sql.connect.service.{SparkListenerConnectOperationAnalyzed, SparkListenerConnectOperationCanceled, SparkListenerConnectOperationClosed, SparkListenerConnectOperationFailed, SparkListenerConnectOperationFinished, SparkListenerConnectOperationReadyForExecution, SparkListenerConnectOperationStarted, SparkListenerConnectSessionClosed, SparkListenerConnectSessionStarted}

/**
 * Feeds the idle and fail-fast checks of the engine, which are written for Kyuubi sessions, with
 * the work that Spark Connect clients do. Spark Connect sessions are never opened in the Kyuubi
 * session manager of the engine, so those checks would see no client at all and stop an engine
 * that is in use.
 *
 * The work is told by the operations that Spark Connect posts to the listener bus, since Spark
 * 3.5, and by the jobs of the Spark context. A statement that runs no job, such as a query over
 * local data, is an operation, and the jobs are what tells of work that does not come from a
 * Spark Connect client. A client that holds a session without running anything does not keep the
 * engine alive for longer than the idle timeout.
 */
class SparkConnectActivity(clock: () => Long = () => System.currentTimeMillis())
  extends SparkListener {

  private val runningJobs = new AtomicInteger(0)

  // by the id of the operation: it ends once, and an end of one that was not seen starting
  // does not make the count wrong
  private val runningOperations = ConcurrentHashMap.newKeySet[String]()

  @volatile private var lastEvent: Long = clock()

  override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
    runningJobs.incrementAndGet()
    lastEvent = clock()
  }

  override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = {
    runningJobs.updateAndGet(running => math.max(0, running - 1))
    lastEvent = clock()
  }

  override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
    case started: SparkListenerConnectOperationStarted =>
      runningOperations.add(started.operationId)
      lastEvent = clock()
    case finished: SparkListenerConnectOperationFinished => operationEnded(finished.operationId)
    case failed: SparkListenerConnectOperationFailed => operationEnded(failed.operationId)
    case canceled: SparkListenerConnectOperationCanceled => operationEnded(canceled.operationId)
    case closed: SparkListenerConnectOperationClosed => operationEnded(closed.operationId)
    case _: SparkListenerConnectOperationAnalyzed |
        _: SparkListenerConnectOperationReadyForExecution |
        _: SparkListenerConnectSessionStarted |
        _: SparkListenerConnectSessionClosed =>
      lastEvent = clock()
    case _ =>
  }

  private def operationEnded(operationId: String): Unit = {
    runningOperations.remove(operationId)
    lastEvent = clock()
  }

  /** One while an operation or a job runs, so that the checks of the engine see a client. */
  def activeUserSessionCount: Int =
    if (runningJobs.get() > 0 || !runningOperations.isEmpty) 1 else 0

  /** The latest time of an operation or a job, given the latest logout of a Kyuubi session. */
  def latestActivity(latestKyuubiLogout: Long): Long = {
    val latestWork = if (activeUserSessionCount > 0) clock() else lastEvent
    math.max(latestKyuubiLogout, latestWork)
  }
}
