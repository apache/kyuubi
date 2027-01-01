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

package org.apache.kyuubi.client

import java.io.{ByteArrayInputStream, InputStream}

import scala.collection.JavaConverters._

import io.grpc._

import org.apache.kyuubi.KyuubiFunSuite

class BearerTokenClientInterceptorSuite extends KyuubiFunSuite {

  private val AUTHORIZATION = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER)

  private val bytesMarshaller = new MethodDescriptor.Marshaller[Array[Byte]] {
    override def stream(value: Array[Byte]): InputStream = new ByteArrayInputStream(value)
    override def parse(stream: InputStream): Array[Byte] = Array.empty
  }

  private def startedHeaders(headers: Metadata): Metadata = {
    var sent: Metadata = null
    val channel = new Channel {
      override def authority(): String = "test"
      override def newCall[A, B](m: MethodDescriptor[A, B], o: CallOptions): ClientCall[A, B] =
        new ClientCall[A, B] {
          override def start(l: ClientCall.Listener[B], h: Metadata): Unit = sent = h
          override def request(n: Int): Unit = {}
          override def cancel(message: String, cause: Throwable): Unit = {}
          override def halfClose(): Unit = {}
          override def sendMessage(message: A): Unit = {}
        }
    }
    val method = MethodDescriptor.newBuilder[Array[Byte], Array[Byte]]()
      .setType(MethodDescriptor.MethodType.UNARY)
      .setFullMethodName("test/Call")
      .setRequestMarshaller(bytesMarshaller)
      .setResponseMarshaller(bytesMarshaller)
      .build()
    new KyuubiGrpcClient.BearerTokenClientInterceptor("engine-token")
      .interceptCall(method, CallOptions.DEFAULT, channel)
      .start(new ClientCall.Listener[Array[Byte]] {}, headers)
    sent
  }

  test("the token is sent as a bearer token") {
    val sent = startedHeaders(new Metadata())
    assert(sent.get(AUTHORIZATION) === "Bearer engine-token")
  }

  test("the credentials the client gave to Kyuubi are not forwarded to the engine") {
    val headers = new Metadata()
    headers.put(AUTHORIZATION, "Basic dXNlcjpwYXNzd29yZA==")
    val sent = startedHeaders(headers)
    assert(sent.getAll(AUTHORIZATION).asScala.toList === List("Bearer engine-token"))
  }
}
