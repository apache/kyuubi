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

import org.apache.kyuubi.shaded.curator.utils.ZKPaths

object DiscoveryPaths {
  def makePath(parent: String, firstChild: String, restChildren: String*): String = {
    ZKPaths.makePath(parent, firstChild, restChildren: _*)
  }

  final private val TOKEN_SPACE_SUFFIX = "_token"

  /**
   * Where the engine of an engine space publishes its token: a space of its own next to the
   * one of the engines, as the nodes of the latter can be read by anyone, with a node per launch,
   * as the engine of the space may be replaced while the old one is still there. The space of
   * a `CONNECTION` engine already ends with its ref id, repeating it would leave an empty node
   * behind for every connection once the token is gone with its engine.
   */
  def engineTokenPath(engineSpace: String, engineRefId: String): String = {
    val segments = engineSpace.split("/").filter(_.nonEmpty)
    segments.headOption match {
      case Some(root) =>
        val launch =
          if (segments.last == engineRefId) segments.tail else segments.tail :+ engineRefId
        ("" +: (root + TOKEN_SPACE_SUFFIX) +: launch).mkString("/")
      case None => throw new IllegalArgumentException(s"Invalid engine space: $engineSpace")
    }
  }
}
