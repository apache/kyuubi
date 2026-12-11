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

class GrpcSessionHandle(val userId: String, val sessionId: String)
  extends SessionHandle(UUID.fromString(sessionId)) {

  // SessionHandle is a case class compared by the session id only. The Spark Connect session
  // id is chosen by the client, so the user id must take part in the equality, otherwise two
  // users using the same session id would end up sharing one session, and thus one engine.
  override def equals(obj: Any): Boolean = obj match {
    case that: GrpcSessionHandle => userId == that.userId && identifier == that.identifier
    case _ => false
  }

  override def hashCode(): Int = java.util.Objects.hash(userId, identifier)

  override def toString: String = s"user_id: $userId, session_id: $sessionId"
}
