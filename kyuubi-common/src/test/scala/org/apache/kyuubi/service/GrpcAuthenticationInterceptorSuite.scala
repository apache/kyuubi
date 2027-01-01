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

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64
import java.util.concurrent.TimeUnit

import io.grpc._
import io.grpc.MethodDescriptor.MethodType
import io.grpc.netty.NettyServerBuilder
import io.grpc.stub.{ClientCalls, MetadataUtils, ServerCalls}

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.AUTHENTICATION_METHOD
import org.apache.kyuubi.service.GrpcProxyServerCallHandler.byteMarshaller
import org.apache.kyuubi.service.authentication.PasswdAuthenticationProvider

class GrpcAuthenticationInterceptorSuite extends KyuubiFunSuite {

  private val provider = new PasswdAuthenticationProvider {
    override def authenticate(user: String, password: String): Unit = {
      if (password != s"pw-$user") throw new IllegalArgumentException("bad password")
    }
  }

  private var server: Server = _
  private var channel: ManagedChannel = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    val method = MethodDescriptor.newBuilder(byteMarshaller, byteMarshaller)
      .setFullMethodName("test.Service/Whoami")
      .setType(MethodType.UNARY)
      .build()
    val handler = ServerCalls.asyncUnaryCall[Array[Byte], Array[Byte]]((_, observer) => {
      observer.onNext(GrpcAuthenticationInterceptor.authenticatedUser().get.getBytes(UTF_8))
      observer.onCompleted()
    })
    server = NettyServerBuilder.forPort(0)
      .addService(ServerServiceDefinition.builder("test.Service").addMethod(
        method,
        handler).build())
      .intercept(new GrpcAuthenticationInterceptor(Seq(provider)))
      .build()
      .start()
    channel = ManagedChannelBuilder.forAddress("localhost", server.getPort).usePlaintext().build()
  }

  override def afterAll(): Unit = {
    channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)
    server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)
    super.afterAll()
  }

  private def whoami(authorization: Option[String]): Either[Status, String] = {
    val headers = new Metadata()
    authorization.foreach(headers.put(GrpcAuthenticationInterceptor.AUTHORIZATION, _))
    val method = MethodDescriptor.newBuilder(byteMarshaller, byteMarshaller)
      .setFullMethodName("test.Service/Whoami")
      .setType(MethodType.UNARY)
      .build()
    val stubChannel =
      ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(headers))
    try {
      Right(new String(
        ClientCalls.blockingUnaryCall[Array[Byte], Array[Byte]](
          stubChannel,
          method,
          CallOptions.DEFAULT,
          Array.empty[Byte]),
        UTF_8))
    } catch {
      case e: StatusRuntimeException => Left(e.getStatus)
    }
  }

  private def basic(user: String, password: String): String =
    "Basic " + Base64.getEncoder.encodeToString(s"$user:$password".getBytes(UTF_8))

  test("valid credentials expose the authenticated user to the handler") {
    assert(whoami(Some(basic("alice", "pw-alice"))) === Right("alice"))
  }

  test("wrong password, missing and malformed credentials are UNAUTHENTICATED") {
    Seq(
      Some(basic("alice", "wrong")),
      None,
      Some("Bearer token"),
      Some("Basic !!!not-base64"),
      Some("Basic " + Base64.getEncoder.encodeToString("nocolon".getBytes(UTF_8)))).foreach {
      header =>
        val result = whoami(header)
        assert(result.isLeft && result.left.get.getCode === Status.Code.UNAUTHENTICATED, header)
    }
  }

  test("an empty password is rejected without asking the providers") {
    val method = MethodDescriptor.newBuilder(byteMarshaller, byteMarshaller)
      .setFullMethodName("test.Service/Whoami")
      .setType(MethodType.UNARY)
      .build()
    val handler = ServerCalls.asyncUnaryCall[Array[Byte], Array[Byte]]((_, observer) => {
      observer.onNext(GrpcAuthenticationInterceptor.authenticatedUser().get.getBytes(UTF_8))
      observer.onCompleted()
    })
    // a provider that lets everyone in, as an LDAP one does for the anonymous bind of an empty
    // password
    val permissiveServer = NettyServerBuilder.forPort(0)
      .addService(ServerServiceDefinition.builder("test.Service").addMethod(
        method,
        handler).build())
      .intercept(new GrpcAuthenticationInterceptor(Seq(new AcceptAllProvider)))
      .build()
      .start()
    val permissiveChannel =
      ManagedChannelBuilder.forAddress("localhost", permissiveServer.getPort).usePlaintext().build()
    try {
      def call(authorization: String): Either[Status, String] = {
        val headers = new Metadata()
        headers.put(GrpcAuthenticationInterceptor.AUTHORIZATION, authorization)
        try {
          Right(new String(
            ClientCalls.blockingUnaryCall[Array[Byte], Array[Byte]](
              ClientInterceptors.intercept(
                permissiveChannel,
                MetadataUtils.newAttachHeadersInterceptor(headers)),
              method,
              CallOptions.DEFAULT,
              Array.empty[Byte]),
            UTF_8))
        } catch {
          case e: StatusRuntimeException => Left(e.getStatus)
        }
      }
      assert(call(basic("alice", "anything")) === Right("alice"))
      val empty = call(basic("alice", ""))
      assert(empty.isLeft && empty.left.get.getCode === Status.Code.UNAUTHENTICATED)
    } finally {
      permissiveChannel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)
      permissiveServer.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)
    }
  }

  test("NONE does not install an interceptor, passwd methods do, others are rejected") {
    val conf = KyuubiConf(false)
    assert(GrpcAuthenticationInterceptor.create(conf.set(AUTHENTICATION_METHOD, Seq("NONE")))
      .isEmpty)
    assert(GrpcAuthenticationInterceptor.create(conf.set(AUTHENTICATION_METHOD, Seq("NOSASL")))
      .isEmpty)
    intercept[IllegalArgumentException] {
      GrpcAuthenticationInterceptor.create(conf.set(AUTHENTICATION_METHOD, Seq("KERBEROS")))
    }
    conf.set(KyuubiConf.AUTHENTICATION_CUSTOM_CLASS, classOf[AcceptAllProvider].getName)
    assert(GrpcAuthenticationInterceptor.create(
      conf.set(AUTHENTICATION_METHOD, Seq("CUSTOM"))).isDefined)
  }
}

class AcceptAllProvider extends PasswdAuthenticationProvider {
  override def authenticate(user: String, password: String): Unit = {}
}
