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

package org.apache.kyuubi.server

import scala.collection.JavaConverters._

import io.grpc.{Status, StatusRuntimeException}
import io.grpc.stub.StreamObserver

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.shaded.spark.connect.proto

class KyuubiGrpcBackendServiceSuite extends KyuubiFunSuite {

  test("without authentication the user of the request body is trusted") {
    assert(KyuubiGrpcBackendService.resolveUser(None, "alice") === "alice")
    assert(KyuubiGrpcBackendService.resolveUser(None, "") === "")
  }

  test("with authentication the authenticated user is used") {
    assert(KyuubiGrpcBackendService.resolveUser(Some("alice"), "alice") === "alice")
    assert(KyuubiGrpcBackendService.resolveUser(Some("alice"), "") === "alice")
  }

  test("a user_id that differs from the authenticated user is denied") {
    val e = intercept[StatusRuntimeException] {
      KyuubiGrpcBackendService.resolveUser(Some("alice"), "bob")
    }
    assert(e.getStatus.getCode === Status.Code.PERMISSION_DENIED)
  }

  test("the warnings are added to the config answer of the engine") {
    val answers = scala.collection.mutable.Buffer[proto.ConfigResponse]()
    val observer = new StreamObserver[proto.ConfigResponse] {
      override def onNext(r: proto.ConfigResponse): Unit = answers += r
      override def onError(t: Throwable): Unit = {}
      override def onCompleted(): Unit = {}
    }
    val answer = proto.ConfigResponse.newBuilder().addWarnings("from the engine").build()

    KyuubiGrpcBackendService.withWarnings(observer, Seq("w1", "w2")).onNext(answer)
    assert(answers.head.getWarningsList.asScala === Seq("from the engine", "w1", "w2"))

    // without warnings the answer is passed on as it is
    assert(KyuubiGrpcBackendService.withWarnings(observer, Nil) eq observer)
  }

  private class Recorder[T] extends StreamObserver[T] {
    val answers = scala.collection.mutable.Buffer[T]()
    var error: Option[Throwable] = None
    var completed = false
    override def onNext(r: T): Unit = answers += r
    override def onError(t: Throwable): Unit = error = Some(t)
    override def onCompleted(): Unit = completed = true
  }

  private val unknownSessionId = java.util.UUID.randomUUID().toString

  private def userContext = proto.UserContext.newBuilder().setUserId("alice").build()

  test("a call on a session that does not exist is refused and starts no session") {
    val service = new KyuubiGrpcBackendService
    val interrupt = new Recorder[proto.InterruptResponse]
    service.interrupt(
      proto.InterruptRequest.newBuilder()
        .setUserContext(userContext).setSessionId(unknownSessionId).build(),
      interrupt)
    val release = new Recorder[proto.ReleaseExecuteResponse]
    service.releaseExecute(
      proto.ReleaseExecuteRequest.newBuilder()
        .setUserContext(userContext).setSessionId(unknownSessionId).build(),
      release)

    Seq(interrupt.error, release.error).foreach { error =>
      assert(error.get.asInstanceOf[StatusRuntimeException].getStatus.getCode ===
        Status.Code.NOT_FOUND)
    }
  }

  test("releasing a session that does not exist is done") {
    val service = new KyuubiGrpcBackendService
    val release = new Recorder[proto.ReleaseSessionResponse]
    service.releaseSession(
      proto.ReleaseSessionRequest.newBuilder()
        .setUserContext(userContext).setSessionId(unknownSessionId).build(),
      release)

    assert(release.error.isEmpty)
    assert(release.completed)
    assert(release.answers.head.getSessionId === unknownSessionId)
  }
}
