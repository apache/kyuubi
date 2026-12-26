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

import java.nio.charset.StandardCharsets.UTF_8

import org.mockito.Mockito.{doReturn, mock, withSettings, CALLS_REAL_METHODS}
import org.scalatest.time.SpanSugar._

import org.apache.kyuubi.{KyuubiException, KyuubiFunSuite}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.ha.HighAvailabilityConf.{HA_ADDRESSES, HA_CLIENT_CLASS, HA_ZK_AUTH_DIGEST, HA_ZK_AUTH_PRINCIPAL, HA_ZK_AUTH_TYPE}
import org.apache.kyuubi.ha.client.AuthTypes
import org.apache.kyuubi.ha.client.DiscoveryClientProvider
import org.apache.kyuubi.ha.client.DiscoveryClientProvider.withDiscoveryClient
import org.apache.kyuubi.ha.client.etcd.EtcdDiscoveryClient
import org.apache.kyuubi.shaded.zookeeper.KeeperException
import org.apache.kyuubi.zookeeper.EmbeddedZookeeper
import org.apache.kyuubi.zookeeper.ZookeeperConf.ZK_CLIENT_PORT

class GrpcEngineTokenSuite extends KyuubiFunSuite {

  private var zookeeper: EmbeddedZookeeper = _

  override def beforeAll(): Unit = {
    zookeeper = new EmbeddedZookeeper()
    zookeeper.initialize(KyuubiConf().set(ZK_CLIENT_PORT, 0))
    zookeeper.start()
    super.beforeAll()
  }

  override def afterAll(): Unit = {
    zookeeper.stop()
    super.afterAll()
  }

  private def serverConf: KyuubiConf = KyuubiConf(false)
    .set(HA_ADDRESSES, zookeeper.getConnectString)
    .set(HA_ZK_AUTH_TYPE, AuthTypes.DIGEST.toString)
    .set(HA_ZK_AUTH_DIGEST, "server:secret")

  test("every token is random") {
    val tokens = (1 to 100).map(_ => GrpcEngineToken.generate()).toSet
    assert(tokens.size === 100)
    // 32 bytes, URL-safe Base64 without padding
    tokens.foreach(token => assert(token.matches("[A-Za-z0-9_-]{43}")))
  }

  // what the engine does with the conf it is launched with, which is no credentials at all
  private def publishAsEngine(space: String, refId: String, token: String, readers: Seq[String]) = {
    val engineConf = KyuubiConf(false).set(HA_ADDRESSES, zookeeper.getConnectString)
    val discoveryClient = DiscoveryClientProvider.createDiscoveryClient(engineConf)
    discoveryClient.createClient()
    discoveryClient.createEphemeralNode(
      GrpcEngineToken.tokenPath(space, refId),
      token.getBytes(UTF_8),
      readers)
    discoveryClient
  }

  test("the token of an engine is kept next to its engine space, one node per launch") {
    assert(GrpcEngineToken.tokenPath("/kyuubi_1.14.0_USER_SPARK_SQL/alice/default", "ref1") ===
      "/kyuubi_1.14.0_USER_SPARK_SQL_token/alice/default/ref1")
    // the space of a connection ends with its ref id already
    assert(GrpcEngineToken.tokenPath("/kyuubi_1.14.0_CONNECTION_SPARK_SQL/alice/ref1", "ref1") ===
      "/kyuubi_1.14.0_CONNECTION_SPARK_SQL_token/alice/ref1")
    intercept[IllegalArgumentException](GrpcEngineToken.tokenPath("/", "ref1"))
  }

  test("a session can not choose the token of its engine or get the credentials of the servers") {
    val engineConf = serverConf.set(GrpcEngineToken.TOKEN_KEY, "chosen-by-the-user")
      .set(GrpcEngineToken.TOKEN_READERS_KEY, "digest:chosen:by-the-user")
    GrpcEngineToken.applyTo(engineConf, "generated", Seq("digest:a:b", "sasl:c"))
    assert(engineConf.getOption(GrpcEngineToken.TOKEN_KEY).contains("generated"))
    assert(engineConf.getOption(GrpcEngineToken.TOKEN_READERS_KEY).contains("digest:a:b,sasl:c"))
    assert(engineConf.get(HA_ZK_AUTH_DIGEST).isEmpty)
  }

  test("the engine publishes its token, and only the servers read it") {
    val space = "/kyuubi_test_USER_SPARK_SQL/alice/default"
    val engine =
      publishAsEngine(space, "ref1", "token-of-alice", GrpcEngineToken.readers(serverConf))
    try {
      withDiscoveryClient(serverConf) { discoveryClient =>
        assert(GrpcEngineToken.read(discoveryClient, space, "ref1") === "token-of-alice")
        // another launch of the space has a token of its own, or none yet
        intercept[KyuubiException](GrpcEngineToken.read(discoveryClient, space, "ref2"))
      }
      // the conf an engine is launched with, see applyTo, is no identity the node lets in
      val engineConf = GrpcEngineToken.applyTo(serverConf, "x", Nil)
        .set(HA_ZK_AUTH_TYPE, AuthTypes.NONE.toString)
      withDiscoveryClient(engineConf) { discoveryClient =>
        intercept[KeeperException.NoAuthException](
          GrpcEngineToken.read(discoveryClient, space, "ref1"))
      }
      val otherServer = serverConf.set(HA_ZK_AUTH_DIGEST, "other:secret")
      withDiscoveryClient(otherServer) { discoveryClient =>
        intercept[KeeperException.NoAuthException](
          GrpcEngineToken.read(discoveryClient, space, "ref1"))
      }
    } finally {
      engine.closeClient()
    }
    // the token is gone with its engine
    withDiscoveryClient(serverConf) { discoveryClient =>
      eventually(timeout(10.seconds), interval(100.millis)) {
        intercept[KyuubiException](GrpcEngineToken.read(discoveryClient, space, "ref1"))
      }
    }
  }

  test("the readers are the identity the servers authenticate with") {
    assert(GrpcEngineToken.readers(serverConf).size === 1)
    assert(GrpcEngineToken.readers(serverConf).head.startsWith("digest:server:"))
    assert(!GrpcEngineToken.readers(serverConf).head.contains("secret"))
    assert(GrpcEngineToken.readers(serverConf.set(HA_ZK_AUTH_TYPE, AuthTypes.NONE.toString))
      .isEmpty)
    assert(GrpcEngineToken.readers(serverConf
      .set(HA_ZK_AUTH_TYPE, AuthTypes.KERBEROS.toString)
      .set(HA_ZK_AUTH_PRINCIPAL.key, "kyuubi/server.example.com@EXAMPLE.COM")) ===
      Seq("sasl:kyuubi/server.example.com@EXAMPLE.COM"))
    assert(GrpcEngineToken.readers(serverConf
      .set(HA_CLIENT_CLASS, "org.apache.kyuubi.ha.client.etcd.EtcdDiscoveryClient")).isEmpty)
  }

  test("the tokens of an unauthenticated ZooKeeper are kept, open, and the server starts") {
    val openConf = serverConf.set(HA_ZK_AUTH_TYPE, AuthTypes.NONE.toString)
      .unset(HA_ZK_AUTH_DIGEST)
    GrpcEngineToken.validateStore(openConf)
    val space = "/kyuubi_open_USER_SPARK_SQL/carol/default"
    val engine = publishAsEngine(space, "ref1", "token-of-carol", GrpcEngineToken.readers(openConf))
    try {
      withDiscoveryClient(openConf) { discoveryClient =>
        assert(GrpcEngineToken.read(discoveryClient, space, "ref1") === "token-of-carol")
      }
    } finally {
      engine.closeClient()
    }
  }

  test("the token store needs the credentials of the authentication of ZooKeeper") {
    GrpcEngineToken.validateStore(serverConf)
    intercept[IllegalArgumentException](
      GrpcEngineToken.validateStore(serverConf.unset(HA_ZK_AUTH_DIGEST)))
    // the ZooKeeper settings do not apply to a discovery that is not ZooKeeper, which only warns
    GrpcEngineToken.validateStore(serverConf
      .set(HA_CLIENT_CLASS, "org.apache.kyuubi.ha.client.etcd.EtcdDiscoveryClient")
      .unset(HA_ZK_AUTH_DIGEST))
    GrpcEngineToken.validateStore(serverConf
      .set(HA_ZK_AUTH_TYPE, AuthTypes.KERBEROS.toString).unset(HA_ZK_AUTH_DIGEST))
  }

  test("an engine on a Spark that does not check the token is warned about") {
    Seq("3.5.10", "3.4.1").foreach { version =>
      val warnings = GrpcEngineToken.warningsFor(Some(version))
      assert(warnings.size === 1)
      assert(warnings.head.contains(version))
    }
    Seq("4.0.0", "4.0.5", "4.1.4", "5.0.0-SNAPSHOT").foreach { version =>
      assert(GrpcEngineToken.warningsFor(Some(version)).isEmpty)
    }
  }

  test("an unknown Spark version is not warned about") {
    assert(GrpcEngineToken.warningsFor(None).isEmpty)
    assert(GrpcEngineToken.warningsFor(Some("not-a-version")).isEmpty)
  }

  // Etcd looks at the keys that start with a path unless told not to, which is the default of
  // its pathNonExists, and the token space of `default` starts with that of `default-2`.
  private def etcdWhereOnlyAKeyWithThePathAsPrefixExists(path: String): EtcdDiscoveryClient = {
    val etcd = mock(classOf[EtcdDiscoveryClient], withSettings().defaultAnswer(CALLS_REAL_METHODS))
    doReturn(java.lang.Boolean.FALSE, Seq.empty[AnyRef]: _*).when(etcd).pathNonExists(path, true)
    doReturn(java.lang.Boolean.TRUE, Seq.empty[AnyRef]: _*).when(etcd).pathNonExists(path, false)
    etcd
  }

  test("a token is the key of its launch, not a key that starts with it") {
    val space = "/kyuubi_test_USER_SPARK_SQL/alice/default"
    val etcd = etcdWhereOnlyAKeyWithThePathAsPrefixExists(GrpcEngineToken.tokenPath(space, "ref1"))
    intercept[KyuubiException](GrpcEngineToken.read(etcd, space, "ref1"))
  }
}
