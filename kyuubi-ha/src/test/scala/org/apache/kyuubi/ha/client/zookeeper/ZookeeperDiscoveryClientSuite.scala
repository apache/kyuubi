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

package org.apache.kyuubi.ha.client.zookeeper

import java.io.{File, IOException}
import java.net.InetAddress
import java.util
import java.util.concurrent.{CountDownLatch, Executors, FutureTask, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import javax.security.auth.login.Configuration

import scala.collection.JavaConverters._

import org.apache.hadoop.util.StringUtils
import org.apache.logging.log4j.core.LogEvent
import org.scalatest.time.SpanSugar._

import org.apache.kyuubi.{KerberizedTestHelper, KYUUBI_VERSION, KyuubiException}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.ha.HighAvailabilityConf._
import org.apache.kyuubi.ha.client._
import org.apache.kyuubi.ha.client.DiscoveryClientProvider.withDiscoveryClient
import org.apache.kyuubi.ha.client.zookeeper.ZookeeperClientProvider._
import org.apache.kyuubi.jdbc.hive.strategy.{ServerSelectStrategy, ServerSelectStrategyFactory}
import org.apache.kyuubi.service._
import org.apache.kyuubi.shaded.curator.framework.{CuratorFramework, CuratorFrameworkFactory}
import org.apache.kyuubi.shaded.curator.framework.recipes.nodes.PersistentNode
import org.apache.kyuubi.shaded.curator.retry.ExponentialBackoffRetry
import org.apache.kyuubi.shaded.zookeeper.{CreateMode, KeeperException, WatchedEvent, Watcher, ZooDefs}
import org.apache.kyuubi.shaded.zookeeper.data.ACL
import org.apache.kyuubi.util.reflect.ReflectUtils._
import org.apache.kyuubi.zookeeper.EmbeddedZookeeper
import org.apache.kyuubi.zookeeper.ZookeeperConf.ZK_CLIENT_PORT

class EmbeddedZookeeperDiscoveryClientSuite extends ZookeeperDiscoveryClientSuite {

  private var _zkServer: EmbeddedZookeeper = _

  override def getConnectString: String = _zkServer.getConnectString

  override def startZk(): Unit = {
    val embeddedZkConf = KyuubiConf()
    embeddedZkConf.set(ZK_CLIENT_PORT, 0)
    _zkServer = new EmbeddedZookeeper()
    _zkServer.initialize(embeddedZkConf)
    _zkServer.start()
  }

  override def stopZk(): Unit = {
    _zkServer.stop()
  }
}

abstract class ZookeeperDiscoveryClientSuite extends DiscoveryClientTests
  with KerberizedTestHelper {

  var conf: KyuubiConf = KyuubiConf()
  var loginConf: javax.security.auth.login.Configuration = _

  def startZk(): Unit

  def stopZk(): Unit

  override def beforeEach(): Unit = {
    startZk()
    conf = new KyuubiConf().set(HA_ADDRESSES, getConnectString)
    loginConf = javax.security.auth.login.Configuration.getConfiguration
    super.beforeEach()
  }

  override def afterEach(): Unit = {
    super.afterEach()
    javax.security.auth.login.Configuration.setConfiguration(loginConf)
    stopZk()
  }

  test("acl for zookeeper") {
    val expectedNoACL = new util.ArrayList[ACL](ZooDefs.Ids.OPEN_ACL_UNSAFE)
    val expectedEnableACL = new util.ArrayList[ACL](ZooDefs.Ids.READ_ACL_UNSAFE)
    expectedEnableACL.addAll(ZooDefs.Ids.CREATOR_ALL_ACL)

    def assertACL(expected: util.List[ACL], actual: util.List[ACL]): Unit = {
      assert(actual.size() == expected.size())
      assert(actual === expected)
    }

    val acl = new ZookeeperACLProvider(conf).getDefaultAcl
    assertACL(expectedNoACL, acl)

    val serverConf = conf.clone.set(HA_ZK_AUTH_TYPE, AuthTypes.KERBEROS.toString)
    val serverACL = new ZookeeperACLProvider(serverConf).getDefaultAcl
    assertACL(expectedEnableACL, serverACL)

    val engineConf = serverConf.clone.set(HA_ENGINE_REF_ID, "ref")
    engineConf.set(HA_ZK_ENGINE_AUTH_TYPE, AuthTypes.NONE.toString)
    val engineACL = new ZookeeperACLProvider(engineConf).getDefaultAcl
    assertACL(expectedNoACL, engineACL)

    val enableEngineACLConf = serverConf.clone.set(HA_ENGINE_REF_ID, "ref")
    enableEngineACLConf.set(HA_ZK_ENGINE_AUTH_TYPE, AuthTypes.KERBEROS.toString)
    val enableEngineACL = new ZookeeperACLProvider(enableEngineACLConf).getDefaultAcl
    assertACL(expectedEnableACL, enableEngineACL)
  }

  private def readWithDigest(path: String, digest: Option[String]): Array[Byte] = {
    val builder = CuratorFrameworkFactory.builder()
      .connectString(getConnectString)
      .retryPolicy(new ExponentialBackoffRetry(10, 1))
    digest.foreach(d => builder.authorization("digest", d.getBytes("UTF-8")))
    val client = builder.build()
    client.start()
    try client.getData.forPath(path)
    finally client.close()
  }

  private def digestOf(credentials: String): String = {
    val hash =
      java.security.MessageDigest.getInstance("SHA-1").digest(credentials.getBytes("UTF-8"))
    credentials.takeWhile(_ != ':') + ":" + java.util.Base64.getEncoder.encodeToString(hash)
  }

  test("an ephemeral node is only readable by its readers and is gone with its client") {
    val path = "/kyuubi-ephemeral-node/user/default/ref"
    val client = DiscoveryClientProvider.createDiscoveryClient(conf)
    client.createClient()
    try {
      // made by a client with no identity, which is what an engine is
      client.createEphemeralNode(
        path,
        "first".getBytes("UTF-8"),
        Seq("digest:" + digestOf("server:secret")))
      assert(new String(readWithDigest(path, Some("server:secret")), "UTF-8") === "first")
      intercept[KeeperException.NoAuthException](readWithDigest(path, None))
      intercept[KeeperException.NoAuthException](readWithDigest(path, Some("engine:other")))
    } finally {
      client.closeClient()
    }
    eventually(timeout(10.seconds), interval(100.millis)) {
      intercept[KeeperException.NoNodeException](readWithDigest(path, Some("server:secret")))
    }
  }

  test("an ephemeral node without readers is as open as the rest of the discovery") {
    withDiscoveryClient(conf) { discoveryClient =>
      val path = "/kyuubi-ephemeral-open/user/default/ref"
      discoveryClient.createEphemeralNode(path, "first".getBytes("UTF-8"), Nil)
      assert(new String(readWithDigest(path, None), "UTF-8") === "first")
    }
  }

  test("a reader is a scheme and an id") {
    withDiscoveryClient(conf) { discoveryClient =>
      intercept[KyuubiException](
        discoveryClient.createEphemeralNode("/kyuubi-ephemeral-bad/ref", Array.empty, Seq("nope")))
    }
  }

  test("set up zookeeper auth") {
    tryWithSecurityEnabled {
      val keytab = File.createTempFile("kentyao", ".keytab")
      val principal = "kentyao/_HOST@apache.org"

      conf.set(HA_ZK_AUTH_KEYTAB.key, keytab.getCanonicalPath)
      conf.set(HA_ZK_AUTH_PRINCIPAL.key, principal)
      conf.set(HA_ZK_AUTH_TYPE.key, AuthTypes.KERBEROS.toString)

      setUpZooKeeperAuth(conf)
      val configuration = Configuration.getConfiguration
      val entries = configuration.getAppConfigurationEntry("KyuubiZooKeeperClient")

      assert(entries.head.getLoginModuleName === "com.sun.security.auth.module.Krb5LoginModule")
      val options = entries.head.getOptions.asScala.toMap

      val hostname = StringUtils.toLowerCase(InetAddress.getLocalHost.getCanonicalHostName)
      assert(options("principal") === s"kentyao/$hostname@apache.org")
      assert(options("useKeyTab").toString.toBoolean)

      conf.set(HA_ZK_AUTH_KEYTAB.key, s"${keytab.getName}")
      val e = intercept[IOException](setUpZooKeeperAuth(conf))
      val keytabPath = getKeyTabFile(conf, HA_ZK_AUTH_KEYTAB).get
      assert(e.getMessage === s"${HA_ZK_AUTH_KEYTAB.key}: ${keytabPath} does not exists")
    }
  }

  test("set up zookeeper auth for engine") {
    tryWithSecurityEnabled {
      val keytab = File.createTempFile("engine", ".keytab")
      val principal = "engine/_HOST@apache.org"

      conf.set(HA_ZK_ENGINE_AUTH_KEYTAB.key, keytab.getCanonicalPath)
      conf.set(HA_ZK_ENGINE_AUTH_PRINCIPAL.key, principal)
      conf.set(HA_ENGINE_REF_ID, "ref")
      conf.set(HA_ZK_ENGINE_AUTH_TYPE.key, AuthTypes.KERBEROS.toString)

      setUpZooKeeperAuth(conf)
      val configuration = Configuration.getConfiguration
      val entries = configuration.getAppConfigurationEntry("KyuubiZooKeeperClient")

      assert(entries.head.getLoginModuleName === "com.sun.security.auth.module.Krb5LoginModule")
      val options = entries.head.getOptions.asScala.toMap

      val hostname = StringUtils.toLowerCase(InetAddress.getLocalHost.getCanonicalHostName)
      assert(options("principal") === s"engine/$hostname@apache.org")
      assert(options("useKeyTab").toString.toBoolean)

      conf.set(HA_ZK_ENGINE_AUTH_KEYTAB.key, s"${keytab.getName}")
      val e = intercept[IOException](setUpZooKeeperAuth(conf))
      val keytabPath = getKeyTabFile(conf, HA_ZK_ENGINE_AUTH_KEYTAB).get
      assert(e.getMessage === s"${HA_ZK_ENGINE_AUTH_KEYTAB.key}: ${keytabPath} does not exists")
    }
  }

  test("stop engine in time while zk ensemble terminates") {
    var discovery: ServiceDiscovery = null
    val service = new NoopTBinaryFrontendServer() {
      override val frontendServices: Seq[NoopTBinaryFrontendService] = Seq(
        new NoopTBinaryFrontendService(this) {
          override val discoveryService: Option[Service] = {
            discovery = new EngineServiceDiscovery(this)
            Some(discovery)
          }
        })
    }
    conf.set(HA_ZK_CONN_RETRY_POLICY, "ONE_TIME")
      .set(HA_ZK_CONN_BASE_RETRY_WAIT, 1)
      .set(HA_ZK_SESSION_TIMEOUT, 2000)
      .set(KyuubiConf.FRONTEND_THRIFT_BINARY_BIND_PORT, 0)
    service.initialize(conf)
    service.start()
    assert(service.getServiceState === ServiceState.STARTED)

    stopZk()
    val isServerLost =
      getField[AtomicBoolean]((discovery.getClass.getSuperclass, discovery), "isServerLost")

    eventually(timeout(10.seconds), interval(100.millis)) {
      assert(isServerLost.get())
      assert(discovery.getServiceState === ServiceState.STOPPED)
      assert(service.getServiceState === ServiceState.STOPPED)
    }
  }

  test("node deletion completes graceful shutdown after explicit deregistration closes the node") {
    val client = new ZookeeperDiscoveryClient(conf)
    val zkClient = getField[CuratorFramework](client, "zkClient")
    val path = "/concurrent-deregistration"
    val closeStarted = new CountDownLatch(1)
    val finishClose = new CountDownLatch(1)
    val gracefulShutdown = new CountDownLatch(1)
    val closeCalls = new AtomicInteger()
    val serviceNode =
      new PersistentNode(zkClient, CreateMode.EPHEMERAL, false, path, Array.empty[Byte]) {
        override def close(): Unit = {
          if (closeCalls.incrementAndGet() == 1) {
            closeStarted.countDown()
            assert(finishClose.await(10, TimeUnit.SECONDS))
          }
        }
      }
    val serviceNodeField = classOf[ZookeeperDiscoveryClient].getDeclaredField("serviceNode")
    serviceNodeField.setAccessible(true)
    serviceNodeField.set(client, serviceNode)

    val discovery = new ServiceDiscovery("test", null) {
      override def stopGracefully(isLost: Boolean): Unit = gracefulShutdown.countDown()
    }
    val watcher = new client.DeRegisterWatcher("test", discovery)
    val executor = Executors.newSingleThreadExecutor()
    try {
      val deregistration = executor.submit(new Runnable {
        override def run(): Unit = client.deregisterService()
      })
      assert(closeStarted.await(10, TimeUnit.SECONDS))
      val deletion = new FutureTask[Unit](() =>
        watcher.process(new WatchedEvent(
          Watcher.Event.EventType.NodeDeleted,
          Watcher.Event.KeeperState.SyncConnected,
          path)))
      val callback = new Thread(deletion)
      callback.start()
      eventually(timeout(5.seconds)) {
        assert(callback.getState == Thread.State.BLOCKED)
      }
      finishClose.countDown()
      deregistration.get(10, TimeUnit.SECONDS)
      deletion.get(10, TimeUnit.SECONDS)
      assert(gracefulShutdown.getCount == 0)
      assert(closeCalls.get() == 1)
    } finally {
      finishClose.countDown()
      executor.shutdownNow()
      client.closeClient()
    }
  }

  test("deregistration waits for registration to publish the node and install its watch") {
    val namespace = "concurrent-registration"
    conf.set(KyuubiConf.FRONTEND_THRIFT_BINARY_BIND_PORT, 0)
    val server = new NoopTBinaryFrontendServer()
    server.initialize(conf)
    server.start()

    val nodeCreated = new CountDownLatch(1)
    val finishRegistration = new CountDownLatch(1)
    val executor = Executors.newSingleThreadExecutor()
    val appender = new LogAppender() {
      override def append(event: LogEvent): Unit = {
        if (event.getMessage.getFormattedMessage.startsWith(s"Created a /$namespace/")) {
          nodeCreated.countDown()
          assert(finishRegistration.await(10, TimeUnit.SECONDS))
        }
      }
    }
    try {
      withDiscoveryClient(conf) { client =>
        withLogAppender(appender, Seq(classOf[ZookeeperDiscoveryClient].getName)) {
          val discovery = new EngineServiceDiscovery(server.frontendServices.head)
          val registration = executor.submit(new Runnable {
            override def run(): Unit = client.registerService(conf, namespace, discovery)
          })
          try {
            assert(nodeCreated.await(10, TimeUnit.SECONDS))
            val deregistration = new FutureTask[Unit](() => client.deregisterService())
            val shutdown = new Thread(deregistration)
            shutdown.start()
            eventually(timeout(5.seconds)) {
              assert(shutdown.getState == Thread.State.BLOCKED)
            }
            finishRegistration.countDown()
            registration.get(10, TimeUnit.SECONDS)
            deregistration.get(10, TimeUnit.SECONDS)
            assert(client.getChildren(s"/$namespace").isEmpty)
          } finally {
            finishRegistration.countDown()
          }
        }
      }
    } finally {
      executor.shutdownNow()
      server.stop()
    }
  }

  test("explicit server stop completes while ZooKeeper watch callbacks are queued") {
    val namespace = "queued-watch-shutdown"
    conf.set(HA_NAMESPACE, namespace).set(KyuubiConf.FRONTEND_THRIFT_BINARY_BIND_PORT, 0)
    var discovery: ServiceDiscovery = null
    val server = new NoopTBinaryFrontendServer() {
      override val frontendServices: Seq[NoopTBinaryFrontendService] = Seq(
        new NoopTBinaryFrontendService(this) {
          override val discoveryService: Option[Service] = {
            discovery = new KyuubiServiceDiscovery(this)
            Some(discovery)
          }
        })
    }
    server.initialize(conf)
    server.start()

    val callbackStarted = new CountDownLatch(1)
    val releaseCallback = new CountDownLatch(1)
    val executor = Executors.newSingleThreadExecutor()
    try {
      withDiscoveryClient(conf) { observer =>
        val basePath = s"/$namespace"
        val servicePath = s"$basePath/${observer.getChildren(basePath).head}"
        val barrierPath = s"$basePath/barrier"
        observer.create(barrierPath, CreateMode.PERSISTENT.name())
        val zkClient = getField[CuratorFramework](discovery.discoveryClient, "zkClient")
        zkClient.checkExists().usingWatcher(new Watcher {
          override def process(event: WatchedEvent): Unit = {
            if (event.getType == Watcher.Event.EventType.NodeDataChanged) {
              callbackStarted.countDown()
              releaseCallback.await()
            }
          }
        }).forPath(barrierPath)
        observer.setData(barrierPath, Array[Byte](1))
        assert(callbackStarted.await(10, TimeUnit.SECONDS))
        observer.setData(servicePath, observer.getData(servicePath))

        val shutdown = executor.submit(new Runnable {
          override def run(): Unit = server.stop()
        })
        shutdown.get(10, TimeUnit.SECONDS)
        assert(discovery.getServiceState == ServiceState.STOPPED)
        assert(observer.pathNonExists(servicePath))
      }
    } finally {
      releaseCallback.countDown()
      executor.shutdownNow()
      server.stop()
    }
  }

  test("watcher for zookeeper") {
    val namespace = "kyuubiwatcher"
    var discovery: ServiceDiscovery = null
    val service = new NoopTBinaryFrontendServer() {
      override val frontendServices: Seq[NoopTBinaryFrontendService] = Seq(
        new NoopTBinaryFrontendService(this) {
          override val discoveryService: Option[Service] = {
            discovery = new EngineServiceDiscovery(this)
            Some(discovery)
          }
        })
    }

    conf.set(HA_ZK_CONN_RETRY_POLICY, "ONE_TIME")
      .set(HA_ZK_CONN_BASE_RETRY_WAIT, 1)
      .set(HA_ZK_SESSION_TIMEOUT, 2000)
      .set(HA_ADDRESSES, getConnectString)
      .set(HA_NAMESPACE, namespace)
      .set(KyuubiConf.FRONTEND_THRIFT_BINARY_BIND_PORT, 0)
    service.initialize(conf)
    service.start()
    assert(service.getServiceState === ServiceState.STARTED)

    val basePath = s"/$namespace"
    try {
      withDiscoveryClient(conf) { discoveryClient =>
        assert(discoveryClient.pathExists(basePath))
        val children = discoveryClient.getChildren(basePath)
        assert(children.head ===
          s"serverUri=${service.frontendServices.head.connectionUrl};" +
          s"version=$KYUUBI_VERSION;sequence=0000000000")

        children.foreach { child =>
          val childPath = s"""$basePath/$child"""
          val nodeData = discoveryClient.getData(childPath)

          val zkClient = CuratorFrameworkFactory.builder()
            .connectString(getConnectString)
            .sessionTimeoutMs(5000)
            .retryPolicy(new ExponentialBackoffRetry(1000, 3))
            .build
          zkClient.start()

          // Trigger the NodeDataChanged event
          zkClient.setData().forPath(childPath, nodeData)
          Thread.sleep(3000)
          // Trigger the NodeDeleted event
          zkClient.delete().forPath(childPath)
          zkClient.close()
        }
        eventually(timeout(10.seconds), interval(100.millis)) {
          assert(discovery.getServiceState === ServiceState.STOPPED)
          assert(service.getServiceState === ServiceState.STOPPED)
        }
      }
    } finally {
      service.stop()
      discovery.stop()
    }
  }

  test("server select strategy with zookeeper") {
    val zkClient = CuratorFrameworkFactory.builder()
      .connectString(getConnectString)
      .sessionTimeoutMs(5000)
      .retryPolicy(new ExponentialBackoffRetry(1000, 3))
      .build
    zkClient.start()

    val namespace = "kyuubi-strategy-test"
    val testServerHosts = Seq(
      "testNode1",
      "testNode2",
      "testNode3").asJava
    // test polling strategy
    val pollingStrategy = ServerSelectStrategyFactory.createStrategy("polling")
    1 to testServerHosts.size() * 2 foreach { _ =>
      assertResult(f"testNode1")(pollingStrategy.chooseServer(testServerHosts, zkClient, namespace))
      assertResult(f"testNode2")(pollingStrategy.chooseServer(testServerHosts, zkClient, namespace))
      assertResult(f"testNode3")(pollingStrategy.chooseServer(testServerHosts, zkClient, namespace))
    }

    // test only get first serverHost strategy
    val customStrategy = new ServerSelectStrategy {
      override def chooseServer(
          serverHosts: util.List[String],
          zkClient: CuratorFramework,
          namespace: String): String = serverHosts.get(0)
    }
    1 to testServerHosts.size() * 2 foreach { _ =>
      assertResult("testNode1") {
        customStrategy.chooseServer(testServerHosts, zkClient, namespace)
      }
    }

    zkClient.close()
  }
}
