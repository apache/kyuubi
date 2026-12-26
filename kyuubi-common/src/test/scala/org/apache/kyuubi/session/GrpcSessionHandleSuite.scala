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

import org.apache.kyuubi.KyuubiFunSuite

class GrpcSessionHandleSuite extends KyuubiFunSuite {

  test("the same user and session id are equal") {
    val sessionId = UUID.randomUUID().toString
    val handle = new GrpcSessionHandle("alice", sessionId)
    val same = new GrpcSessionHandle("alice", sessionId)
    assert(handle == same)
    assert(handle.hashCode == same.hashCode)
  }

  test("different users with the same session id are different sessions") {
    val sessionId = UUID.randomUUID().toString
    val alice = new GrpcSessionHandle("alice", sessionId)
    val bob = new GrpcSessionHandle("bob", sessionId)
    assert(alice != bob)

    val sessions = new java.util.concurrent.ConcurrentHashMap[GrpcSessionHandle, String]()
    sessions.put(alice, "alice-session")
    sessions.put(bob, "bob-session")
    assert(sessions.size() == 2)
    assert(sessions.get(new GrpcSessionHandle("alice", sessionId)) == "alice-session")
    assert(sessions.get(new GrpcSessionHandle("bob", sessionId)) == "bob-session")
  }

  test("the same user with different session ids are different sessions") {
    val first = new GrpcSessionHandle("alice", UUID.randomUUID().toString)
    val second = new GrpcSessionHandle("alice", UUID.randomUUID().toString)
    assert(first != second)
  }
}
