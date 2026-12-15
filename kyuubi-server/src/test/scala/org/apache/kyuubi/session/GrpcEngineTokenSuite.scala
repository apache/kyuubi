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

import org.mockito.ArgumentMatchers.{any, anyBoolean}
import org.mockito.Mockito.{doReturn, mock, never, verify, withSettings, CALLS_REAL_METHODS}

import org.apache.kyuubi.{KyuubiException, KyuubiFunSuite}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.ha.HighAvailabilityConf.{HA_ADDRESSES, HA_CLIENT_CLASS, HA_ZK_AUTH_DIGEST, HA_ZK_AUTH_TYPE}
import org.apache.kyuubi.ha.client.AuthTypes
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

  test("the token of an engine is kept next to its engine space, not in it") {
    assert(GrpcEngineToken.tokenPath("/kyuubi_1.14.0_USER_SPARK_SQL/alice/default") ===
      "/kyuubi_1.14.0_USER_SPARK_SQL_token/alice/default")
    intercept[IllegalArgumentException](GrpcEngineToken.tokenPath("/"))
  }

  test("a session can not choose the token of its engine or get the credentials of the servers") {
    val engineConf = serverConf.set(GrpcEngineToken.TOKEN_KEY, "chosen-by-the-user")
    GrpcEngineToken.applyTo(engineConf, "generated")
    assert(engineConf.getOption(GrpcEngineToken.TOKEN_KEY).contains("generated"))
    assert(engineConf.get(HA_ZK_AUTH_DIGEST).isEmpty)
  }

  test("a token is published, read by the servers and removed") {
    val space = "/kyuubi_test_USER_SPARK_SQL/alice/default"
    withDiscoveryClient(serverConf) { discoveryClient =>
      intercept[KyuubiException](GrpcEngineToken.read(discoveryClient, space))
      GrpcEngineToken.publish(discoveryClient, space, "first")
      assert(GrpcEngineToken.read(discoveryClient, space) === "first")
      // a launch replaces the token of the engine that was there
      GrpcEngineToken.publish(discoveryClient, space, "second")
      assert(GrpcEngineToken.read(discoveryClient, space) === "second")
      GrpcEngineToken.remove(discoveryClient, space)
      intercept[KyuubiException](GrpcEngineToken.read(discoveryClient, space))
      // nothing to remove is not an error
      GrpcEngineToken.remove(discoveryClient, space)
    }
  }

  test("an engine does not read its token without the credentials of the servers") {
    val space = "/kyuubi_test_USER_SPARK_SQL/bob/default"
    withDiscoveryClient(serverConf) { discoveryClient =>
      GrpcEngineToken.publish(discoveryClient, space, "token-of-bob")
    }
    // the conf an engine is launched with, see applyTo
    val engineConf = GrpcEngineToken.applyTo(serverConf, "x")
      .set(HA_ZK_AUTH_TYPE, AuthTypes.NONE.toString)
    withDiscoveryClient(engineConf) { discoveryClient =>
      intercept[KeeperException.NoAuthException](GrpcEngineToken.read(discoveryClient, space))
    }
  }

  test("the tokens of an unauthenticated ZooKeeper are kept, open, and the server starts") {
    val openConf = serverConf.set(HA_ZK_AUTH_TYPE, AuthTypes.NONE.toString)
      .unset(HA_ZK_AUTH_DIGEST)
    GrpcEngineToken.validateStore(openConf)
    // a space of its own: the parents of the tokens of other tests are restricted to the servers
    val space = "/kyuubi_open_USER_SPARK_SQL/carol/default"
    withDiscoveryClient(openConf) { discoveryClient =>
      GrpcEngineToken.publish(discoveryClient, space, "token-of-carol")
      assert(GrpcEngineToken.read(discoveryClient, space) === "token-of-carol")
      GrpcEngineToken.remove(discoveryClient, space)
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

  test("a token is the key of its engine space, not a key that starts with it") {
    val space = "/kyuubi_test_USER_SPARK_SQL/alice/default"
    val etcd = etcdWhereOnlyAKeyWithThePathAsPrefixExists(GrpcEngineToken.tokenPath(space))
    intercept[KyuubiException](GrpcEngineToken.read(etcd, space))
  }

  test("removing a token does not touch what it is only the prefix of") {
    val space = "/kyuubi_test_USER_SPARK_SQL/alice/default"
    val etcd = etcdWhereOnlyAKeyWithThePathAsPrefixExists(GrpcEngineToken.tokenPath(space))
    GrpcEngineToken.remove(etcd, space)
    verify(etcd, never()).delete(any[String](), anyBoolean())
  }
}
