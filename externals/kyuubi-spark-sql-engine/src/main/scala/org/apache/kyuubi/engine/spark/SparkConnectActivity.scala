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

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.scheduler.{SparkListener, SparkListenerJobEnd, SparkListenerJobStart}

/**
 * Feeds the idle and fail-fast checks of the engine, which are written for Kyuubi sessions, with
 * the work that Spark Connect clients do. Spark Connect sessions are never opened in the Kyuubi
 * session manager of the engine, so those checks would see no client at all and stop an engine
 * that is in use.
 *
 * The work is told by the jobs of the Spark context, which every Spark version runs the same
 * way. The Spark Connect service has no session list before Spark 4.0 and its running
 * executions can only be polled, which misses a query that starts and ends between two checks.
 * A client that only runs statements without a job, or holds a session without running anything,
 * does not keep the engine alive for longer than the idle timeout.
 */
class SparkConnectActivity(clock: () => Long = () => System.currentTimeMillis())
  extends SparkListener {

  private val runningJobs = new AtomicInteger(0)

  @volatile private var lastJobEvent: Long = clock()

  override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
    runningJobs.incrementAndGet()
    lastJobEvent = clock()
  }

  override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = {
    runningJobs.updateAndGet(running => math.max(0, running - 1))
    lastJobEvent = clock()
  }

  /** One while a job runs, so that the checks of the engine see a client. */
  def activeUserSessionCount: Int = if (runningJobs.get() > 0) 1 else 0

  /** The latest time of a job, given the latest logout of a Kyuubi session. */
  def latestActivity(latestKyuubiLogout: Long): Long = {
    val latestJobActivity = if (activeUserSessionCount > 0) clock() else lastJobEvent
    math.max(latestKyuubiLogout, latestJobActivity)
  }
}
