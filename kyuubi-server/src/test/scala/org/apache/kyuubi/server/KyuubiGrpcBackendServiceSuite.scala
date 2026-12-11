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

import io.grpc.{Status, StatusRuntimeException}

import org.apache.kyuubi.KyuubiFunSuite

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
}
