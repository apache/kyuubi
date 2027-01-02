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

package org.apache.kyuubi.engine.spark.session

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._

import org.apache.spark.sql.connector.catalog.CatalogPlugin
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.time.SpanSugar._

import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.engine.spark.WithSparkSQLEngine
import org.apache.kyuubi.engine.spark.util.SparkCatalogUtils
import org.apache.kyuubi.operation.HiveJDBCTestHelper
import org.apache.kyuubi.session.USE_CATALOG
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.{TCloseSessionReq, TExecuteStatementReq, TOpenSessionReq, TProtocolVersion, TStatusCode}

class CloseCatalogsSuite extends WithSparkSQLEngine with HiveJDBCTestHelper {

  private val catalogName = "closeable_cat"
  private val failingCatalog1 = "failing_closeable_cat_1"
  private val failingCatalog2 = "failing_closeable_cat_2"

  override def withKyuubiConf: Map[String, String] = Map(
    ENGINE_SHARE_LEVEL.key -> "USER",
    ENGINE_SPARK_SESSION_CLOSE_CATALOGS_ENABLED.key -> "true",
    s"spark.sql.catalog.$catalogName" -> classOf[CloseableTestCatalog].getName,
    s"spark.sql.catalog.$failingCatalog1" -> classOf[FailingCloseableTestCatalog].getName,
    s"spark.sql.catalog.$failingCatalog2" -> classOf[FailingCloseableTestCatalog].getName)

  override protected def jdbcUrl: String = getJdbcUrl

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    CloseableTestCatalog.reset()
    FailingCloseableTestCatalog.reset()
  }

  private def withSessionManager(conf: KyuubiConf)(f: SparkSQLSessionManager => Unit): Unit = {
    val mgr = new SparkSQLSessionManager(spark)
    mgr.initialize(conf)
    mgr.start()
    try {
      f(mgr)
    } finally {
      mgr.stop()
    }
  }

  private def openAndCloseSession(
      conf: Map[String, String] = Map.empty,
      statements: Seq[String] = Seq.empty): Unit = {
    withThriftClient(Some(user)) { client =>
      val req = new TOpenSessionReq()
      req.setUsername(user)
      req.setPassword("anonymous")
      req.setConfiguration(conf.asJava)
      val openResp = client.OpenSession(req)
      assert(
        openResp.getStatus.getStatusCode === TStatusCode.SUCCESS_STATUS,
        String.valueOf(openResp.getStatus.getErrorMessage))
      val sessionHandle = openResp.getSessionHandle
      try {
        statements.foreach { sql =>
          val execReq = new TExecuteStatementReq(sessionHandle, sql)
          execReq.setRunAsync(false)
          val execResp = client.ExecuteStatement(execReq)
          assert(
            execResp.getStatus.getStatusCode === TStatusCode.SUCCESS_STATUS,
            String.valueOf(execResp.getStatus.getErrorMessage))
        }
      } finally {
        val closeResp = client.CloseSession(new TCloseSessionReq(sessionHandle))
        assert(closeResp.getStatus.getStatusCode === TStatusCode.SUCCESS_STATUS)
      }
    }
  }

  test("closes AutoCloseable V2 catalogs when isolated USER session closes") {
    openAndCloseSession(Map(USE_CATALOG -> catalogName))
    assert(CloseableTestCatalog.initCount.get() === 1)
    assert(CloseableTestCatalog.closeCount.get() === 1)

    openAndCloseSession()
    assert(CloseableTestCatalog.initCount.get() === 1)
    assert(CloseableTestCatalog.closeCount.get() === 1)
  }

  test("continues closing remaining catalogs when one catalog close throws") {
    // Two failing catalogs guarantee at least one close runs after a failure regardless of
    // HashMap iteration order.
    openAndCloseSession(statements =
      Seq(s"USE $failingCatalog1", s"USE $failingCatalog2", s"USE $catalogName"))
    assert(FailingCloseableTestCatalog.closeAttempts.get() === 2)
    assert(CloseableTestCatalog.initCount.get() === 1)
    assert(CloseableTestCatalog.closeCount.get() === 1)
  }

  test("closes catalogs on session init SQL failure and malformed session config") {
    withThriftClient(Some(user)) { client =>
      val req = new TOpenSessionReq()
      req.setUsername(user)
      req.setPassword("anonymous")
      req.setConfiguration(Map(
        ENGINE_SESSION_SPARK_INITIALIZE_SQL.key ->
          s"USE $catalogName; SELECT * FROM non_existent_table_for_kyuubi_8003").asJava)
      assert(client.OpenSession(req).getStatus.getStatusCode === TStatusCode.ERROR_STATUS)
    }
    assert(CloseableTestCatalog.initCount.get() === 1)
    assert(CloseableTestCatalog.closeCount.get() === 1)

    CloseableTestCatalog.reset()
    withThriftClient(Some(user)) { client =>
      val req = new TOpenSessionReq()
      req.setUsername(user)
      req.setPassword("anonymous")
      req.setConfiguration(Map(
        ENGINE_SESSION_SPARK_INITIALIZE_SQL.key -> s"USE $catalogName",
        SESSION_IDLE_TIMEOUT.key -> "not-a-duration").asJava)
      assert(client.OpenSession(req).getStatus.getStatusCode === TStatusCode.ERROR_STATUS)
    }
    assert(CloseableTestCatalog.initCount.get() === 1)
    assert(CloseableTestCatalog.closeCount.get() === 1)
  }

  test("does not force lazy analyzer init and skips active streaming sessions") {
    val unused = spark.newSession()
    unused.sessionState
    SparkCatalogUtils.closeCatalogs(unused)
    val analyzerField = unused.sessionState.getClass.getDeclaredField("analyzer")
    analyzerField.setAccessible(true)
    assert(analyzerField.get(unused.sessionState) === null)

    val streaming = spark.newSession()
    SparkCatalogUtils.setCurrentCatalog(streaming, catalogName)
    val query = streaming.readStream.format("rate").load()
      .writeStream.format("memory").queryName("kyuubi_8003_stream").start()
    try {
      SparkCatalogUtils.closeCatalogs(streaming)
      assert(CloseableTestCatalog.closeCount.get() === 0)
    } finally {
      query.stop()
    }
    SparkCatalogUtils.closeCatalogs(streaming)
    assert(CloseableTestCatalog.closeCount.get() === 1)
  }

  test("respects default-off config and singleSparkSession=true") {
    val defaultConf = KyuubiConf(false).set(ENGINE_SHARE_LEVEL, "USER")
    withSessionManager(defaultConf) { mgr =>
      val handle = mgr.openSession(
        TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
        "u1",
        "",
        "localhost",
        Map(USE_CATALOG -> catalogName))
      mgr.closeSession(handle)
    }
    assert(CloseableTestCatalog.initCount.get() === 1)
    assert(CloseableTestCatalog.closeCount.get() === 0)

    CloseableTestCatalog.reset()
    val singleConf = KyuubiConf(false)
      .set(ENGINE_SHARE_LEVEL, "USER")
      .set(ENGINE_SINGLE_SPARK_SESSION, true)
      .set(ENGINE_SPARK_SESSION_CLOSE_CATALOGS_ENABLED, true)
    withSessionManager(singleConf) { mgr =>
      val handle = mgr.openSession(
        TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
        "u1",
        "",
        "localhost",
        Map(USE_CATALOG -> catalogName))
      mgr.closeSession(handle)
    }
    assert(CloseableTestCatalog.closeCount.get() === 0)
  }

  test("closes userIsolatedCache catalogs on idle eviction and manager stop") {
    val conf = KyuubiConf(false)
      .set(ENGINE_SHARE_LEVEL, "GROUP")
      .set(ENGINE_USER_ISOLATED_SPARK_SESSION, false)
      .set(ENGINE_USER_ISOLATED_SPARK_SESSION_IDLE_INTERVAL, 100L)
      .set(ENGINE_USER_ISOLATED_SPARK_SESSION_IDLE_TIMEOUT, 800L)
      .set(ENGINE_SPARK_SESSION_CLOSE_CATALOGS_ENABLED, true)

    withSessionManager(conf) { mgr =>
      val h1 = mgr.openSession(
        TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
        "user1",
        "",
        "localhost",
        Map(USE_CATALOG -> catalogName))
      val h2 = mgr.openSession(
        TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
        "user1",
        "",
        "localhost",
        Map.empty)

      mgr.closeSession(h1)
      assert(CloseableTestCatalog.closeCount.get() === 0)

      mgr.closeSession(h2)
      eventually(timeout(10.seconds), interval(100.milliseconds)) {
        assert(CloseableTestCatalog.closeCount.get() === 1)
      }

      // A second cached user session is closed when manager.stop() runs.
      val h3 = mgr.openSession(
        TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
        "user2",
        "",
        "localhost",
        Map(USE_CATALOG -> catalogName))
      mgr.closeSession(h3)
    }
    assert(CloseableTestCatalog.closeCount.get() === 2)
  }
}

object CloseableTestCatalog {
  val initCount = new AtomicInteger(0)
  val closeCount = new AtomicInteger(0)

  def reset(): Unit = {
    initCount.set(0)
    closeCount.set(0)
  }
}

class CloseableTestCatalog extends CatalogPlugin with AutoCloseable {
  private var catalogName: String = _

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    catalogName = name
    CloseableTestCatalog.initCount.incrementAndGet()
  }

  override def name(): String = catalogName

  override def close(): Unit = {
    CloseableTestCatalog.closeCount.incrementAndGet()
  }
}

object FailingCloseableTestCatalog {
  val closeAttempts = new AtomicInteger(0)

  def reset(): Unit = {
    closeAttempts.set(0)
  }
}

class FailingCloseableTestCatalog extends CatalogPlugin with AutoCloseable {
  private var catalogName: String = _

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    catalogName = name
  }

  override def name(): String = catalogName

  override def close(): Unit = {
    FailingCloseableTestCatalog.closeAttempts.incrementAndGet()
    throw new RuntimeException("simulated catalog close failure")
  }
}
