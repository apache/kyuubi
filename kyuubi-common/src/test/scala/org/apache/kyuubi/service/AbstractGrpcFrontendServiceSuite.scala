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

package org.apache.kyuubi.service

import java.net.InetAddress

import io.grpc.{BindableService, ServerCallHandler, ServerServiceDefinition}

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.FRONTEND_GRPC_BIND_PORT

class AbstractGrpcFrontendServiceSuite extends KyuubiFunSuite {

  private class TestGrpcFrontendService(address: InetAddress)
    extends AbstractGrpcFrontendService("TestGrpcFrontendService") {

    override protected lazy val serverAddr: InetAddress = address

    override val discoveryService: Option[Service] = None

    override val serverable: Serverable = null

    override protected def sparkConnectService: BindableService = new BindableService {
      override def bindService(): ServerServiceDefinition =
        ServerServiceDefinition.builder("test.Service").build()
    }

    override protected def fallbackHandler: ServerCallHandler[Array[Byte], Array[Byte]] = null

    def bindAddress: java.net.InetSocketAddress = {
      conf = KyuubiConf(false).set(FRONTEND_GRPC_BIND_PORT, 10999)
      bindSocketAddress
    }
  }

  test("the frontend binds to the address it was given, not to its host name") {
    // the name an address resolves back to may not resolve at all, or to another interface, as
    // the host name of a container does
    val address = InetAddress.getByAddress("no-such-host.invalid", Array[Byte](127, 0, 0, 1))
    val bindAddress = new TestGrpcFrontendService(address).bindAddress
    assert(!bindAddress.isUnresolved)
    assert(bindAddress.getAddress === address)
    assert(bindAddress.getPort === 10999)
  }
}
