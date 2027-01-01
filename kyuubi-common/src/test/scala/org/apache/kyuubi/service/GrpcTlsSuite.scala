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
import java.nio.file.{Files, Path, Paths}
import java.security.KeyStore
import java.util.Base64
import java.util.concurrent.TimeUnit

import io.grpc._
import io.grpc.MethodDescriptor.MethodType
import io.grpc.netty.{GrpcSslContexts, NettyChannelBuilder, NettyServerBuilder}
import io.grpc.stub.{ClientCalls, ServerCalls}

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.{FRONTEND_GRPC_SSL_CERT_CHAIN_PATH, FRONTEND_GRPC_SSL_PRIVATE_KEY_PATH}
import org.apache.kyuubi.service.GrpcProxyServerCallHandler.byteMarshaller

class GrpcTlsSuite extends KyuubiFunSuite {

  private var dir: Path = _
  private var certFile: Path = _
  private var keyFile: Path = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    dir = Files.createTempDirectory("grpc-tls")
    val keystore = dir.resolve("ks.p12")
    val keytool = Paths.get(System.getProperty("java.home"), "bin", "keytool").toString
    def run(args: String*): String = {
      val p = new ProcessBuilder((keytool +: args): _*).redirectErrorStream(true).start()
      val out = scala.io.Source.fromInputStream(p.getInputStream, "UTF-8").mkString
      assert(p.waitFor() == 0, out)
      out
    }
    val common =
      Seq("-keystore", keystore.toString, "-storetype", "PKCS12", "-storepass", "changeit")
    run(Seq(
      "-genkeypair",
      "-alias",
      "a",
      "-keyalg",
      "RSA",
      "-keysize",
      "2048",
      "-dname",
      "CN=localhost",
      "-ext",
      "SAN=dns:localhost",
      "-validity",
      "2") ++ common: _*)
    certFile = dir.resolve("cert.pem")
    Files.write(
      certFile,
      run(Seq("-exportcert", "-alias", "a", "-rfc") ++ common: _*).getBytes(UTF_8))
    val ks = KeyStore.getInstance("PKCS12")
    val in = Files.newInputStream(keystore)
    try ks.load(in, "changeit".toCharArray)
    finally in.close()
    val encoded = ks.getKey("a", "changeit".toCharArray).getEncoded
    keyFile = dir.resolve("key.pem")
    Files.write(
      keyFile,
      ("-----BEGIN PRIVATE KEY-----\n" +
        Base64.getMimeEncoder(64, "\n".getBytes(UTF_8)).encodeToString(encoded) +
        "\n-----END PRIVATE KEY-----\n").getBytes(UTF_8))
  }

  private def tlsConf: KyuubiConf = KyuubiConf(false)
    .set(FRONTEND_GRPC_SSL_CERT_CHAIN_PATH, certFile.toString)
    .set(FRONTEND_GRPC_SSL_PRIVATE_KEY_PATH, keyFile.toString)

  test("no certificate configured means no TLS") {
    assert(GrpcTls.serverSslContext(KyuubiConf(false)).isEmpty)
  }

  test("certificate chain and private key must be set together") {
    intercept[IllegalArgumentException] {
      GrpcTls.serverSslContext(
        KyuubiConf(false).set(FRONTEND_GRPC_SSL_CERT_CHAIN_PATH, certFile.toString))
    }
    intercept[IllegalArgumentException] {
      GrpcTls.serverSslContext(
        KyuubiConf(false).set(FRONTEND_GRPC_SSL_PRIVATE_KEY_PATH, keyFile.toString))
    }
  }

  test("a server with the configured certificate serves TLS clients only") {
    val method = MethodDescriptor.newBuilder(byteMarshaller, byteMarshaller)
      .setFullMethodName("test.Service/Echo")
      .setType(MethodType.UNARY)
      .build()
    val handler = ServerCalls.asyncUnaryCall[Array[Byte], Array[Byte]]((req, observer) => {
      observer.onNext(req)
      observer.onCompleted()
    })
    val server = NettyServerBuilder.forPort(0)
      .addService(ServerServiceDefinition.builder("test.Service").addMethod(
        method,
        handler).build())
      .sslContext(GrpcTls.serverSslContext(tlsConf).get)
      .build()
      .start()
    def call(channel: ManagedChannel): String =
      try {
        new String(
          ClientCalls.blockingUnaryCall[Array[Byte], Array[Byte]](
            channel,
            method,
            CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS),
            "hi".getBytes(UTF_8)),
          UTF_8)
      } finally {
        channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)
      }
    try {
      val tls = NettyChannelBuilder.forAddress("localhost", server.getPort)
        .sslContext(GrpcSslContexts.forClient().trustManager(certFile.toFile).build())
        .build()
      assert(call(tls) === "hi")

      val plaintext = NettyChannelBuilder.forAddress("localhost", server.getPort)
        .usePlaintext().build()
      intercept[StatusRuntimeException](call(plaintext))
    } finally {
      server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)
    }
  }
}
