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

package org.apache.kyuubi.ha.client

import java.nio.charset.StandardCharsets

import scala.util.Try

/**
 * Load of a pooled engine, reported by the engine and read by Kyuubi servers for the ADAPTIVE
 * engine pool select policy.
 */
case class EngineLoad(openSessions: Int, activeTasks: Int) {
  def encode: Array[Byte] = s"$openSessions,$activeTasks".getBytes(StandardCharsets.UTF_8)
}

object EngineLoad {

  val UNKNOWN: EngineLoad = EngineLoad(0, 0)

  def decode(bytes: Array[Byte]): EngineLoad =
    Try {
      val Array(sessions, tasks) = new String(bytes, StandardCharsets.UTF_8).trim.split(",")
      EngineLoad(sessions.trim.toInt, tasks.trim.toInt)
    }.getOrElse(UNKNOWN)

  /**
   * Where the engine registered in `engineSpace` reports its load: the first path segment gets
   * a `_load` suffix, so the report never sits among the service nodes of the engine space.
   */
  def path(engineSpace: String): String = {
    val segments = engineSpace.stripPrefix("/").split("/", 2)
    val rest = if (segments.length > 1) "/" + segments(1) else ""
    s"/${segments(0)}_load$rest"
  }

  /**
   * The pool index for a new session. `live` maps the index of each running engine to its load.
   * The least loaded engine is used while it has fewer open sessions than `sessionThreshold` or
   * the pool is full; otherwise the lowest free index is used, which launches a new engine.
   */
  def pick(poolSize: Int, live: Map[Int, EngineLoad], sessionThreshold: Int): Int = {
    val running = live.filter { case (i, _) => i >= 0 && i < poolSize }
    if (running.isEmpty) {
      0
    } else {
      val (index, load) = running.minBy { case (i, l) => (l.openSessions, l.activeTasks, i) }
      if (load.openSessions < sessionThreshold || running.size >= poolSize) {
        index
      } else {
        (0 until poolSize).find(i => !running.contains(i)).getOrElse(index)
      }
    }
  }
}
