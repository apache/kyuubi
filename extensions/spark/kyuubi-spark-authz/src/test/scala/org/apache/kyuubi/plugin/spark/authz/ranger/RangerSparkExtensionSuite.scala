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

package org.apache.kyuubi.plugin.spark.authz.ranger

import java.lang.reflect.UndeclaredThrowableException
import java.nio.file.Path
import java.util.Properties

import scala.collection.JavaConverters._
import scala.util.Try

import org.apache.hadoop.security.UserGroupInformation
import org.apache.logging.log4j.Level
import org.apache.spark.SparkConf
import org.apache.spark.sql.{Row, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.plans.logical.{RepartitionByExpression, Statistics}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.LogicalRelation

import org.apache.kyuubi.{KyuubiFunSuite, Utils}
import org.apache.kyuubi.plugin.lineage.Lineage
import org.apache.kyuubi.plugin.lineage.helper.SparkSQLLineageParseHelper
import org.apache.kyuubi.plugin.spark.authz.{AccessControlException, SparkSessionProvider}
import org.apache.kyuubi.plugin.spark.authz.MysqlContainerEnv
import org.apache.kyuubi.plugin.spark.authz.PrivilegesBuilder
import org.apache.kyuubi.plugin.spark.authz.RangerTestNamespace._
import org.apache.kyuubi.plugin.spark.authz.RangerTestUsers._
import org.apache.kyuubi.plugin.spark.authz.rule.Authorization.KYUUBI_AUTHZ_TAG
import org.apache.kyuubi.plugin.spark.authz.util.AuthZUtils._
import org.apache.kyuubi.util.AssertionUtils._
import org.apache.kyuubi.util.reflect.ReflectUtils._

abstract class RangerSparkExtensionSuite extends KyuubiFunSuite
  with SparkSessionProvider with MysqlContainerEnv {
  override protected val extension: SparkSessionExtensions => Unit = new RangerSparkExtension

  var mysqlJdbcUrl = ""
  var mysqlUsername = ""
  var mysqlPassword = ""
  var driverClassName = ""

  override def getMysqlJdbcUrl: String = mysqlJdbcUrl

  override def getMysqlUsername: String = mysqlUsername

  override def getMysqlPassword: String = mysqlPassword

  override def getDriverClassName: String = driverClassName

  override def afterAll(): Unit = {
    spark.stop()
    super.afterAll()
    if (useMysqlEnv) {
      stopEngine()
    }
  }

  override def beforeAll(): Unit = {
    if (useMysqlEnv) {
      startEngine()
      this.mysqlJdbcUrl = containerDef.jdbcUrl
      this.mysqlUsername = containerDef.username
      this.mysqlPassword = containerDef.password
      this.driverClassName = containerDef.driverClassName
    }
    super.beforeAll()
  }

  protected def errorMessage(
      privilege: String,
      resource: String = "default/src",
      user: String = UserGroupInformation.getCurrentUser.getShortUserName): String = {
    s"Permission denied: user [$user] does not have [$privilege] privilege on [$resource]"
  }

  /**
   * Drops temporary view `viewNames` after calling `f`.
   */
  protected def withTempView(viewNames: String*)(f: => Unit): Unit = {
    try {
      f
    } finally {
      viewNames.foreach { viewName =>
        try spark.catalog.dropTempView(viewName)
        catch {
          // If the test failed part way, we don't want to mask the failure by failing to remove
          // temp views that never got created.
          case _: NoSuchTableException =>
        }
      }
    }
  }

  /**
   * Drops global temporary view `viewNames` after calling `f`.
   */
  protected def withGlobalTempView(viewNames: String*)(f: => Unit): Unit = {
    try {
      f
    } finally {
      viewNames.foreach { viewName =>
        try spark.catalog.dropGlobalTempView(viewName)
        catch {
          // If the test failed part way, we don't want to mask the failure by failing to remove
          // global temp views that never got created.
          case _: NoSuchTableException =>
        }
      }
    }
  }

  protected def withTempDir(f: Path => Unit): Unit = {
    val dir = Utils.createTempDir()
    try f(dir)
    finally {
      Utils.deleteDirectoryRecursively(dir.toFile)
    }
  }

  /**
   * Enables authorizing in single call mode,
   * and disables authorizing in single call mode after calling `f`
   */
  protected def withSingleCallEnabled(f: => Unit): Unit = {
    val singleCallConfig =
      s"ranger.plugin.${SparkRangerAdminPlugin.getServiceType}.authorize.in.single.call"
    try {
      SparkRangerAdminPlugin.config.setBoolean(singleCallConfig, true)
      f
    } finally {
      SparkRangerAdminPlugin.config.setBoolean(singleCallConfig, false)
    }
  }

  test("[KYUUBI #3226] RuleAuthorization: Should check privileges once only.") {
    val logicalPlan = doAs(admin, sql("SHOW TABLES").queryExecution.logical)
    val rule = new RuleAuthorization(spark)

    (1 until 10).foreach { i =>
      if (i == 1) {
        assert(logicalPlan.getTagValue(KYUUBI_AUTHZ_TAG).isEmpty)
      } else {
        assert(logicalPlan.getTagValue(KYUUBI_AUTHZ_TAG).nonEmpty)
      }
      rule.apply(logicalPlan)
    }

    assert(logicalPlan.getTagValue(KYUUBI_AUTHZ_TAG).nonEmpty)
  }

  test("[KYUUBI #2470] RuleAuthorization: trace successful and failed privilege checks") {
    def assertPrivilegeCheckTraced(f: => Unit): Unit = {
      val appender = new LogAppender
      appender.setThreshold(Level.DEBUG)
      withLogAppender(
        appender,
        Seq("org.apache.ranger.perf.sparkauth.request"),
        Some(Level.DEBUG)) {
        f
        assert(appender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("RuleAuthorization.checkPrivileges()")))
      }
    }

    val successPlan = spark.sessionState.sqlParser.parsePlan("SHOW TABLES")
    assertPrivilegeCheckTraced {
      doAs(admin, new RuleAuthorization(spark).apply(successPlan))
    }

    assertPrivilegeCheckTraced {
      intercept[AccessControlException](
        doAs(denyUser, sql("CREATE DATABASE kyuubi_2470")))
    }
  }

  test("[KYUUBI #3226]: Another session should also check even if the plan is cached.") {
    val testTable = "mytable"
    val create =
      s"""
         | CREATE TABLE IF NOT EXISTS $testTable
         | (id string)
         | using parquet
         |""".stripMargin
    val select = s"SELECT * FROM $testTable"

    withCleanTmpResources(Seq((testTable, "table"))) {
      // create tmp table
      doAs(
        admin, {
          sql(create)

          // session1: first query, should auth once.[LogicalRelation]
          val df = sql(select)
          val plan1 = df.queryExecution.optimizedPlan
          assert(plan1.getTagValue(KYUUBI_AUTHZ_TAG).nonEmpty)

          // cache
          df.cache()

          // session1: second query, should auth once.[InMemoryRelation]
          // (don't need to check in again, but it's okay to check in once)
          val plan2 = sql(select).queryExecution.optimizedPlan
          assert(plan1 != plan2 && plan2.getTagValue(KYUUBI_AUTHZ_TAG).nonEmpty)

          // session2: should auth once.
          val otherSessionDf = spark.newSession().sql(select)

          // KYUUBI_AUTH_TAG is None
          assert(otherSessionDf.queryExecution.logical.getTagValue(KYUUBI_AUTHZ_TAG).isEmpty)
          val plan3 = otherSessionDf.queryExecution.optimizedPlan
          // make sure it use cache.
          assert(plan3.isInstanceOf[InMemoryRelation])
          // auth once only.
          assert(plan3.getTagValue(KYUUBI_AUTHZ_TAG).nonEmpty)
        })
    }
  }

  test("auth: databases") {
    val testDb = "mydb"
    val create = s"CREATE DATABASE IF NOT EXISTS $testDb"
    val alter = s"ALTER DATABASE $testDb SET DBPROPERTIES (abc = '123')"
    val drop = s"DROP DATABASE IF EXISTS $testDb"

    val e = intercept[AccessControlException](sql(create))
    assert(e.getMessage === errorMessage("create", "mydb"))
    withCleanTmpResources(Seq((testDb, "database"))) {
      doAs(admin, assert(Try { sql(create) }.isSuccess))
      doAs(admin, assert(Try { sql(alter) }.isSuccess))
      val e1 = intercept[AccessControlException](sql(alter))
      assert(e1.getMessage === errorMessage("alter", "mydb"))
      val e2 = intercept[AccessControlException](sql(drop))
      assert(e2.getMessage === errorMessage("drop", "mydb"))
      doAs(kent, Try(sql("SHOW DATABASES")).isSuccess)
    }
  }

  test("auth: tables") {
    val db = defaultDb
    val table = "src"
    val col = "key"

    val create0 = s"CREATE TABLE IF NOT EXISTS $db.$table ($col int, value int) USING $format"
    val alter0 = s"ALTER TABLE $db.$table SET TBLPROPERTIES(key='ak')"
    val drop0 = s"DROP TABLE IF EXISTS $db.$table"
    val select = s"SELECT * FROM $db.$table"
    val e = intercept[AccessControlException](sql(create0))
    assert(e.getMessage === errorMessage("create"))

    withCleanTmpResources(Seq((s"$db.$table", "table"))) {
      doAs(bob, assert(Try { sql(create0) }.isSuccess))
      doAs(bob, assert(Try { sql(alter0) }.isSuccess))

      val e1 = intercept[AccessControlException](sql(drop0))
      assert(e1.getMessage === errorMessage("drop"))
      doAs(bob, assert(Try { sql(alter0) }.isSuccess))
      doAs(bob, assert(Try { sql(select).collect() }.isSuccess))
      doAs(kent, assert(Try { sql(s"SELECT key FROM $db.$table").collect() }.isSuccess))

      Seq(
        select,
        s"SELECT value FROM $db.$table",
        s"SELECT value as key FROM $db.$table",
        s"SELECT max(value) FROM $db.$table",
        s"SELECT coalesce(max(value), 1) FROM $db.$table",
        s"SELECT key FROM $db.$table WHERE value in (SELECT value as key FROM $db.$table)")
        .foreach { q =>
          doAs(
            kent, {
              withClue(q) {
                val e = intercept[AccessControlException](sql(q).collect())
                assert(e.getMessage === errorMessage("select", "default/src/value", kent))
              }
            })
        }
    }
  }

  test("auth: functions") {
    val db = defaultDb
    val func = "func"
    withCleanTmpResources(Seq(
      (func, "function"))) {
      val create0 = s"CREATE FUNCTION IF NOT EXISTS $db.$func AS 'abc.mnl.xyz'"
      doAs(bob) {
        val e = intercept[AccessControlException](sql(create0))
        assert(e.getMessage === errorMessage("create", s"$db/$func"))
      }
      doAs(kent) {
        val e = intercept[AccessControlException](sql(create0))
        assert(e.getMessage === errorMessage("create", s"$db/$func"))
      }
      doAs(admin, assert(Try(sql(create0)).isSuccess))
    }
  }

  test("show tables") {
    val db = "default2"
    val table = "src"
    withCleanTmpResources(
      Seq(
        (s"$db.$table", "table"),
        (s"$db.${table}for_show", "table"),
        (s"$db", "database"))) {
      doAs(admin, sql(s"CREATE DATABASE IF NOT EXISTS $db"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db.$table (key int) USING $format"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db.${table}for_show (key int) USING $format"))

      doAs(admin, assert(sql(s"show tables from $db").collect().length === 2))
      doAs(bob, assert(sql(s"show tables from $db").collect().length === 0))
      doAs(invisibleUser, assert(sql(s"show tables from $db").collect().length === 0))
      doAs(invisibleUser, assert(sql(s"show tables from $db").limit(1).isEmpty))
    }
  }

  test("show tables lists the local temporary views of the session") {
    val db = "default2"
    val table = "src"
    val tempView = "show_tables_temp_view"
    val globalTempView = "show_tables_global_temp_view"
    withCleanTmpResources(Seq((s"$db.$table", "table"), (s"$db", "database"))) {
      doAs(admin, sql(s"CREATE DATABASE IF NOT EXISTS $db"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db.$table (key int) USING $format"))
      withTempView(tempView) {
        withGlobalTempView(globalTempView) {
          doAs(admin, sql(s"CREATE TEMPORARY VIEW $tempView AS SELECT * FROM $db.$table"))
          doAs(admin, sql(s"CREATE GLOBAL TEMPORARY VIEW $globalTempView AS SELECT 1"))
          // the local temporary view is listed without a check, while the table and
          // the global temporary view are still checked
          def shownTables(namespace: String): Seq[String] =
            doAs(bob, sql(s"SHOW TABLES FROM $namespace").collect().map(_.getString(1)).toSeq)
          assert(shownTables(db) === Seq(tempView))
          assert(shownTables("global_temp") === Seq(tempView))
          // so does the extended listing
          val shownExtendedTables = doAs(bob) {
            sql(s"SHOW TABLE EXTENDED FROM $db LIKE '*'").collect().map(_.getString(1)).toSeq
          }
          assert(shownExtendedTables === Seq(tempView))
          // queries on the local temporary view are still checked against its table
          intercept[AccessControlException](doAs(bob, sql(s"SELECT * FROM $tempView").collect()))
        }
      }
    }
  }

  test("show databases") {
    val db = "default2"

    withCleanTmpResources(Seq((db, "database"))) {
      doAs(admin, sql(s"CREATE DATABASE IF NOT EXISTS $db"))
      doAs(admin, assert(sql(s"SHOW DATABASES").collect().length == 2))
      doAs(admin, assert(sql(s"SHOW DATABASES").collectAsList().get(0).getString(0) == defaultDb))
      doAs(admin, assert(sql(s"SHOW DATABASES").collectAsList().get(1).getString(0) == s"$db"))

      doAs(bob, assert(sql(s"SHOW DATABASES").collect().length == 1))
      doAs(bob, assert(sql(s"SHOW DATABASES").collectAsList().get(0).getString(0) == defaultDb))
      doAs(invisibleUser, assert(sql(s"SHOW DATABASES").limit(1).isEmpty))
    }
  }

  test("show functions") {
    val default = defaultDb
    val db3 = "default3"
    val function1 = "function1"

    withCleanTmpResources(Seq(
      (s"$default.$function1", "function"),
      (s"$db3.$function1", "function"),
      (db3, "database"))) {
      doAs(admin, sql(s"CREATE FUNCTION $function1 AS 'Function1'"))
      doAs(admin, assert(sql(s"show user functions $default.$function1").collect().length == 1))
      doAs(bob, assert(sql(s"show user functions $default.$function1").collect().length == 0))

      doAs(admin, sql(s"CREATE DATABASE IF NOT EXISTS $db3"))
      doAs(admin, sql(s"CREATE FUNCTION $db3.$function1 AS 'Function1'"))

      doAs(admin, assert(sql(s"show user functions $db3.$function1").collect().length == 1))
      doAs(bob, assert(sql(s"show user functions $db3.$function1").collect().length == 0))

      doAs(admin, assert(sql(s"show system functions").collect().length > 0))
      doAs(bob, assert(sql(s"show system functions").collect().length > 0))

      val adminSystemFunctionCount = doAs(admin, sql(s"show system functions").collect().length)
      val bobSystemFunctionCount = doAs(bob, sql(s"show system functions").collect().length)
      assert(adminSystemFunctionCount == bobSystemFunctionCount)
    }
  }

  test("show columns") {
    val db = defaultDb
    val table = "src"
    val col = "key"
    val create = s"CREATE TABLE IF NOT EXISTS $db.$table ($col int, value int) USING $format"

    withCleanTmpResources(Seq((s"$db.$table", "table"))) {
      doAs(admin, sql(create))

      doAs(admin, assert(sql(s"SHOW COLUMNS IN $table").count() == 2))
      doAs(admin, assert(sql(s"SHOW COLUMNS IN $db.$table").count() == 2))
      doAs(admin, assert(sql(s"SHOW COLUMNS IN $table IN $db").count() == 2))

      doAs(kent, assert(sql(s"SHOW COLUMNS IN $table").count() == 1))
      doAs(kent, assert(sql(s"SHOW COLUMNS IN $db.$table").count() == 1))
      doAs(kent, assert(sql(s"SHOW COLUMNS IN $table IN $db").count() == 1))
    }
  }

  test("show table extended") {
    val db = "default_bob"
    val table = "table"

    withCleanTmpResources(Seq(
      (s"$db.${table}_use1", "table"),
      (s"$db.${table}_use2", "table"),
      (s"$db.${table}_select1", "table"),
      (s"$db.${table}_select2", "table"),
      (s"$db.${table}_select3", "table"),
      (s"$db", "database"))) {
      doAs(admin, sql(s"CREATE DATABASE IF NOT EXISTS $db"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db.${table}_use1 (key int) USING $format"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db.${table}_use2 (key int) USING $format"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db.${table}_select1 (key int) USING $format"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db.${table}_select2 (key int) USING $format"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db.${table}_select3 (key int) USING $format"))

      doAs(
        admin,
        assert(sql(s"show table extended from $db like '$table*'").collect().length === 5))
      doAs(
        bob,
        assert(sql(s"show tables from $db").collect().length === 5))
      doAs(
        bob,
        assert(sql(s"show table extended from $db like '$table*'").collect().length === 3))
      doAs(
        invisibleUser,
        assert(sql(s"show table extended from $db like '$table*'").collect().length === 0))
    }
  }

  test("[KYUUBI #3430] AlterTableRenameCommand should skip permission check if it's tempview") {
    val tempView = "temp_view"
    val tempView2 = "temp_view2"
    val globalTempView = "global_temp_view"
    val globalTempView2 = "global_temp_view2"

    // create or replace view
    doAs(denyUser, sql(s"CREATE TEMPORARY VIEW $tempView AS select * from values(1)"))
    doAs(
      denyUser,
      sql(s"CREATE GLOBAL TEMPORARY VIEW $globalTempView AS SELECT * FROM values(1)"))

    // rename view
    doAs(denyUser2, sql(s"ALTER VIEW $tempView RENAME TO $tempView2"))
    doAs(
      denyUser2,
      sql(s"ALTER VIEW global_temp.$globalTempView RENAME TO global_temp.$globalTempView2"))

    doAs(admin, sql(s"DROP VIEW IF EXISTS $tempView2"))
    doAs(admin, sql(s"DROP VIEW IF EXISTS global_temp.$globalTempView2"))
    doAs(admin, assert(sql("show tables from global_temp").collect().length == 0))
  }

  test("[KYUUBI #3426] Drop temp view should be skipped permission check") {
    val tempView = "temp_view"
    val globalTempView = "global_temp_view"
    doAs(denyUser, sql(s"CREATE TEMPORARY VIEW $tempView AS select * from values(1)"))

    doAs(
      denyUser,
      sql(s"CREATE OR REPLACE TEMPORARY VIEW $tempView" +
        s" AS select * from values(1)"))

    doAs(
      denyUser,
      sql(s"CREATE GLOBAL TEMPORARY VIEW $globalTempView AS SELECT * FROM values(1)"))

    doAs(
      denyUser,
      sql(s"CREATE OR REPLACE GLOBAL TEMPORARY VIEW $globalTempView" +
        s" AS select * from values(1)"))

    // global_temp will contain the temporary view, even if it is not global
    doAs(admin, assert(sql("show tables from global_temp").collect().length == 2))

    doAs(denyUser2, sql(s"DROP VIEW IF EXISTS $tempView"))
    doAs(denyUser2, sql(s"DROP VIEW IF EXISTS global_temp.$globalTempView"))

    doAs(admin, assert(sql("show tables from global_temp").collect().length == 0))
  }

  test("[KYUUBI #3428] AlterViewAsCommand should be skipped permission check") {
    val tempView = "temp_view"
    val globalTempView = "global_temp_view"

    // create or replace view
    doAs(denyUser, sql(s"CREATE TEMPORARY VIEW $tempView AS select * from values(1)"))
    doAs(
      denyUser,
      sql(s"CREATE OR REPLACE TEMPORARY VIEW $tempView" +
        s" AS select * from values(1)"))
    doAs(
      denyUser,
      sql(s"CREATE GLOBAL TEMPORARY VIEW $globalTempView AS SELECT * FROM values(1)"))
    doAs(
      denyUser,
      sql(s"CREATE OR REPLACE GLOBAL TEMPORARY VIEW $globalTempView" +
        s" AS select * from values(1)"))

    // rename view
    doAs(denyUser2, sql(s"ALTER VIEW $tempView AS SELECT * FROM values(1)"))
    doAs(denyUser2, sql(s"ALTER VIEW global_temp.$globalTempView AS SELECT * FROM values(1)"))

    doAs(admin, sql(s"DROP VIEW IF EXISTS $tempView"))
    doAs(admin, sql(s"DROP VIEW IF EXISTS global_temp.$globalTempView"))
    doAs(admin, assert(sql("show tables from global_temp").collect().length == 0))
  }

  test("[KYUUBI #3343] pass temporary view creation") {
    val tempView = "temp_view"
    val globalTempView = "global_temp_view"

    withTempView(tempView) {
      doAs(
        denyUser,
        assert(Try(sql(s"CREATE TEMPORARY VIEW $tempView AS select * from values(1)")).isSuccess))

      doAs(
        denyUser,
        Try(sql(s"CREATE OR REPLACE TEMPORARY VIEW $tempView" +
          s" AS select * from values(1)")).isSuccess)
    }

    withGlobalTempView(globalTempView) {
      doAs(
        denyUser,
        Try(
          sql(
            s"CREATE GLOBAL TEMPORARY VIEW $globalTempView AS SELECT * FROM values(1)")).isSuccess)

      doAs(
        denyUser,
        Try(sql(s"CREATE OR REPLACE GLOBAL TEMPORARY VIEW $globalTempView" +
          s" AS select * from values(1)")).isSuccess)
    }
    doAs(admin, assert(sql("show tables from global_temp").collect().length == 0))
  }

  test("[KYUUBI #5172] Check USE permissions for DESCRIBE FUNCTION") {
    val fun = s"$defaultDb.function1"

    withCleanTmpResources(Seq((s"$fun", "function"))) {
      doAs(admin, sql(s"CREATE FUNCTION $fun AS 'Function1'"))
      doAs(admin, sql(s"DESC FUNCTION $fun").collect().length == 1)
      val e = intercept[AccessControlException](doAs(denyUser, sql(s"DESC FUNCTION $fun")))
      assert(e.getMessage === errorMessage("_any", "default/function1", denyUser))
    }
  }

  // Force a shuffle join and a runtime bloom filter regardless of the table size.
  private def withRuntimeBloomFilter(f: => Unit): Unit = {
    val confs = Map(
      "spark.sql.autoBroadcastJoinThreshold" -> "-1",
      "spark.sql.optimizer.runtime.bloomFilter.enabled" -> "true",
      "spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold" -> "1")
    try {
      confs.foreach { case (k, v) => spark.conf.set(k, v) }
      f
    } finally {
      confs.keys.foreach(spark.conf.unset)
    }
  }

  private def runtimeBloomFilterCount(query: String): Int = {
    "might_contain".r.findAllIn(sql(query).queryExecution.optimizedPlan.toString).size
  }

  test("permanent views with runtime bloom filters should not be optimized twice") {
    val fact = s"$defaultDb.pvm_bloom_fact"
    val dim = s"$defaultDb.pvm_bloom_dim"
    val filteredView = s"$defaultDb.pvm_bloom_filtered_view"
    val unionView = s"$defaultDb.pvm_bloom_union_view"
    val filteredQuery = s"SELECT k1, k2 FROM $dim WHERE cur = 'USD'"
    val unionQuery = s"$filteredQuery UNION ALL SELECT k1, k2 FROM $dim"

    def joinQuery(filtered: String, union: String): String =
      s"""
         |SELECT t.k1, t.amt
         |FROM $fact t
         |JOIN $filtered x ON t.k2 = x.k2
         |LEFT JOIN $union y ON t.k1 = y.k1 AND t.k2 = y.k2
         |WHERE t.amt > 0
         |""".stripMargin

    withCleanTmpResources(Seq(
      (filteredView, "view"),
      (unionView, "view"),
      (fact, "table"),
      (dim, "table"))) {
      doAs(admin) {
        sql(s"CREATE TABLE $fact (k1 INT, k2 INT, amt INT) USING parquet")
        sql(s"INSERT INTO $fact VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)")
        sql(s"CREATE TABLE $dim (k1 INT, k2 INT, cur STRING) USING parquet")
        sql(s"INSERT INTO $dim VALUES (1, 1, 'USD'), (2, 2, 'KRW')")
        sql(s"CREATE VIEW $filteredView AS $filteredQuery")
        sql(s"CREATE VIEW $unionView AS $unionQuery")

        withRuntimeBloomFilter {
          val query = joinQuery(filteredView, unionView)
          val expected = runtimeBloomFilterCount(joinQuery(s"($filteredQuery)", s"($unionQuery)"))
          assert(expected > 0)
          assert(runtimeBloomFilterCount(query) === expected)
          assert(sql(query).collect().toSeq === Seq(Row(1, 10), Row(1, 10)))
        }
      }
    }
  }

  // A query that gets several runtime bloom filters while reading a single table.
  private def bloomFilterQuery(source: String): String =
    s"""
       |SELECT t.k1, t.k2
       |FROM $source t
       |JOIN (SELECT k2 FROM $source WHERE cur = 'USD') x ON t.k2 = x.k2
       |LEFT JOIN (
       |  SELECT k1, k2 FROM $source WHERE cur = 'USD'
       |  UNION ALL
       |  SELECT k1, k2 FROM $source
       |) y ON t.k1 = y.k1 AND t.k2 = y.k2
       |WHERE t.k1 > 0
       |""".stripMargin

  test("permanent view with runtime bloom filters only requires the view's privilege") {
    val source = s"$defaultDb.pvm_bloom_source"
    val permView = s"$defaultDb.perm_view"

    withCleanTmpResources(Seq((permView, "view"), (source, "table"))) {
      doAs(admin) {
        sql(s"CREATE TABLE $source (k1 INT, k2 INT, cur STRING) USING parquet")
        sql(s"INSERT INTO $source VALUES (1, 1, 'USD'), (2, 2, 'KRW')")
        sql(s"CREATE VIEW $permView AS ${bloomFilterQuery(source)}")
      }

      withRuntimeBloomFilter {
        val query = s"SELECT k1, k2 FROM $permView"
        val expected = doAs(admin, runtimeBloomFilterCount(bloomFilterQuery(source)))
        assert(expected > 0)
        assert(doAs(permViewOnlyUser, runtimeBloomFilterCount(query)) === expected)
        checkAnswer(permViewOnlyUser, query, Seq(Row(1, 1), Row(1, 1)))
        val e = intercept[AccessControlException](doAs(denyUser, sql(query).collect()))
        assert(e.getMessage.contains("on [default/perm_view/"))
      }
    }
  }

  test("subqueries of a permanent view with runtime bloom filters should be fully optimized") {
    val source = s"$defaultDb.pvm_bloom_source"
    val view = s"$defaultDb.pvm_bloom_subquery_view"
    // EXISTS can not be planned unless a batch after operator optimization rewrites it.
    val viewQuery =
      s"""
         |${bloomFilterQuery(source)} AND t.k2 <= (
         |  SELECT max(a.k2) FROM $source a
         |  WHERE EXISTS (SELECT 1 FROM $source b WHERE a.k1 = b.k1))
         |""".stripMargin

    withCleanTmpResources(Seq((view, "view"), (source, "table"))) {
      doAs(admin) {
        sql(s"CREATE TABLE $source (k1 INT, k2 INT, cur STRING) USING parquet")
        sql(s"INSERT INTO $source VALUES (1, 1, 'USD'), (2, 2, 'KRW')")
        sql(s"CREATE VIEW $view AS $viewQuery")

        withRuntimeBloomFilter {
          val query = s"SELECT k1, k2 FROM $view"
          val expected = runtimeBloomFilterCount(viewQuery)
          assert(expected > 0)
          assert(runtimeBloomFilterCount(query) === expected)
          assert(sql(query).collect().toSeq === Seq(Row(1, 1), Row(1, 1)))
        }
      }
    }
  }
}

class InMemoryCatalogRangerSparkExtensionSuite extends RangerSparkExtensionSuite {
  override protected val catalogImpl: String = "in-memory"

  test("row filter and data masking lookup once per scan with batched column masks") {
    val table = s"$defaultDb.src"
    withCleanTmpResources(Seq((table, "table"))) {
      doAs(admin) {
        sql(
          s"CREATE TABLE $table (key int, value1 int, value2 string, value3 string, " +
            s"value4 date) USING $format")
        sql(s"INSERT INTO $table VALUES (1, 1, 'hello', 'world1', date '2026-05-20'), " +
          "(20, 2, 'world', 'world2', date '2025-11-11')")
      }

      SparkRangerAdminPlugin.initialize()
      val props = new Properties
      SparkRangerAdminPlugin.config.iterator.asScala
        .filter(e => e.getKey.startsWith("ranger.") || e.getKey.startsWith("xasecure."))
        .foreach(e => props.put(e.getKey, e.getValue))
      props.setProperty(
        "ranger.authorizer.impl.class",
        classOf[RecordingEmbeddedAuthorizer].getName)
      try {
        SparkRangerAdminPlugin.reset()
        SparkRangerAdminPlugin.initialize(props)

        // admin has neither a row filter nor any data masks on default.src; resolution
        // passes must still query Ranger only once for the row filter and once (batched)
        // for all 5 columns
        RecordingEmbeddedAuthorizer.requests.clear()
        doAs(admin, assert(sql(s"SELECT * FROM $table").collect().length === 2))
        val adminReqs = RecordingEmbeddedAuthorizer.requests.asScala.toSeq
        val adminRowFilterReqs = adminReqs.filter { r =>
          r.getAccess.getResource.getName == s"database:$defaultDb" &&
          Option(r.getAccess.getResource.getSubResources)
            .exists(_.asScala.toSet == Set("table:src"))
        }
        val adminMaskReqs = adminReqs.filter { r =>
          r.getAccess.getResource.getName == s"table:$defaultDb/src" &&
          Option(r.getAccess.getResource.getSubResources)
            .exists(_.asScala.exists(_.startsWith("column:")))
        }
        assert(adminRowFilterReqs.size === 1)
        assert(adminMaskReqs.size === 1)
        assert(adminMaskReqs.head.getAccess.getResource.getSubResources.asScala.toSet ===
          Set("column:key", "column:value1", "column:value2", "column:value3", "column:value4"))

        // unmasked/unfiltered self-join shares the per-analysis cache (1 row filter +
        // 1 batched data mask lookup total for the query)
        RecordingEmbeddedAuthorizer.requests.clear()
        doAs(admin) {
          assert(sql(s"SELECT a.key, b.key FROM $table a JOIN $table b ON a.key = b.key")
            .collect().length === 2)
        }
        val selfJoinReqs = RecordingEmbeddedAuthorizer.requests.asScala.toSeq
        assert(selfJoinReqs.count(r => r.getAccess.getResource.getName == s"database:$defaultDb")
          === 1)
        assert(selfJoinReqs.count(r =>
          r.getAccess.getResource.getName == s"table:$defaultDb/src" &&
            Option(r.getAccess.getResource.getSubResources).exists(_.asScala.nonEmpty)) === 1)

        // a subquery is resolved by a nested analysis, which shares the cache of the
        // outer query and runs the post-hoc resolution rules
        RecordingEmbeddedAuthorizer.requests.clear()
        doAs(admin) {
          assert(sql(s"SELECT key FROM $table WHERE key IN (SELECT key FROM $table)")
            .collect().length === 2)
        }
        val subqueryReqs = RecordingEmbeddedAuthorizer.requests.asScala.toSeq
        assert(subqueryReqs.count(r => r.getAccess.getResource.getName == s"database:$defaultDb")
          === 1)
        assert(subqueryReqs.count(r =>
          r.getAccess.getResource.getName == s"table:$defaultDb/src" &&
            Option(r.getAccess.getResource.getSubResources).exists(_.asScala.nonEmpty)) === 1)

        // a subsequent query on the same thread must not reuse the previous query's cache,
        // even after an AnalysisException aborts the previous analysis
        intercept[Exception](doAs(admin, sql(s"SELECT missing_col FROM $table").collect()))
        RecordingEmbeddedAuthorizer.requests.clear()
        doAs(admin, assert(sql(s"SELECT key FROM $table").collect().length === 2))
        val nextQueryReqs = RecordingEmbeddedAuthorizer.requests.asScala.toSeq
        assert(nextQueryReqs.count(r => r.getAccess.getResource.getName == s"database:$defaultDb")
          === 1)
        assert(nextQueryReqs.count(r =>
          r.getAccess.getResource.getName == s"table:$defaultDb/src" &&
            Option(r.getAccess.getResource.getSubResources).exists(_.asScala.nonEmpty)) === 1)

        // bob has both a row filter (key < 20) and data masks on value1..value4
        RecordingEmbeddedAuthorizer.requests.clear()
        val bobRows = doAs(bob, sql(s"SELECT key, value2 FROM $table").collect())
        assert(bobRows === Array(Row(1, "xxxxx")))
        val bobReqs = RecordingEmbeddedAuthorizer.requests.asScala.toSeq
        assert(bobReqs.count(r => r.getAccess.getResource.getName == s"database:$defaultDb") === 1)
        assert(bobReqs.count(r =>
          r.getAccess.getResource.getName == s"table:$defaultDb/src" &&
            Option(r.getAccess.getResource.getSubResources).exists(_.asScala.nonEmpty)) === 1)
      } finally {
        SparkRangerAdminPlugin.reset()
        SparkRangerAdminPlugin.initialize()
      }
    }
  }

  test("insert is authorized once, before it is executed") {
    val source = s"$defaultDb.src"
    val target = s"$defaultDb.masked_insert_target"
    withCleanTmpResources(Seq((source, "table"), (target, "table"))) {
      doAs(admin) {
        sql(s"CREATE TABLE $source (key int, value1 int, value2 int) USING $format")
        sql(s"INSERT INTO $source VALUES (1, 10, 100)")
        sql(s"CREATE TABLE $target (key int, value1 int) USING $format")
      }

      SparkRangerAdminPlugin.initialize()
      val props = new Properties
      SparkRangerAdminPlugin.config.iterator.asScala
        .filter(e => e.getKey.startsWith("ranger.") || e.getKey.startsWith("xasecure."))
        .foreach(e => props.put(e.getKey, e.getValue))
      props.setProperty(
        "ranger.authorizer.impl.class",
        classOf[RecordingEmbeddedAuthorizer].getName)
      try {
        SparkRangerAdminPlugin.reset()
        SparkRangerAdminPlugin.initialize(props)

        // admin has no data mask, maskedColumnUser has one on value1
        Seq(admin, maskedColumnUser).foreach { user =>
          RecordingEmbeddedAuthorizer.requests.clear()
          val insert =
            doAs(user, sql(s"INSERT INTO $target SELECT key, value1 FROM $source"))
          val targetRequests = RecordingEmbeddedAuthorizer.requests.asScala.toSeq
            .count(_.getAccess.getResource.getName == s"table:$target".replace('.', '/'))
          assert(targetRequests === 1)

          // fetching the result of the executed command does not authorize it again
          RecordingEmbeddedAuthorizer.requests.clear()
          doAs(user, insert.collect())
          assert(RecordingEmbeddedAuthorizer.requests.isEmpty)
        }
      } finally {
        SparkRangerAdminPlugin.reset()
        SparkRangerAdminPlugin.initialize()
      }
    }
  }
}

class HiveCatalogRangerSparkExtensionSuite extends RangerSparkExtensionSuite {
  override protected val catalogImpl: String = "hive"
  override protected val extraSparkConf: SparkConf = new SparkConf()
    .set("spark.kyuubi.authz.udf.enabled", "true")

  test("resource owner must be set for DropTable on v1 (Hive) tables") {
    val table = "DropTable"
    withCleanTmpResources(Seq((table, "table"))) {
      doAs(admin, sql(s"CREATE TABLE $table (i int)"))
      val parsed = spark.sessionState.sqlParser.parsePlan(s"DROP TABLE $table")
      val plan = spark.sessionState.executePlan(parsed).analyzed
      val (_, outputs, _) = PrivilegesBuilder.build(plan, spark)
      assert(outputs.size === 1)
      val po = outputs.head
      assert(po.owner === Some(defaultTableOwner))
    }
  }

  test("table stats must be specified") {
    val table = "hive_src"
    withCleanTmpResources(Seq((table, "table"))) {
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $table (id int) STORED AS TEXTFILE"))
      doAs(
        admin, {
          val hiveTableRelation = sql(s"SELECT * FROM $table")
            .queryExecution.optimizedPlan.collectLeaves().head.asInstanceOf[HiveTableRelation]
          assert(getField[Option[Statistics]](hiveTableRelation, "tableStats").nonEmpty)
        })
    }
  }

  test("HiveTableRelation should be able to be converted to LogicalRelation") {
    val table = "hive_src"
    withCleanTmpResources(Seq((table, "table"))) {
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $table (id int) STORED AS PARQUET"))
      doAs(
        admin, {
          val relation = sql(s"SELECT * FROM $table")
            .queryExecution.optimizedPlan.collectLeaves().head
          assert(relation.isInstanceOf[LogicalRelation])
        })
    }
  }

  test("Pass through JoinSelection") {
    val db = "test"
    val table1 = "table1"
    val table2 = "table2"

    withCleanTmpResources(Seq(
      (s"$db.$table2", "table"),
      (s"$db.$table1", "table"),
      (s"$db", "database"))) {
      doAs(
        admin, {
          sql(s"CREATE DATABASE IF NOT EXISTS $db")
          sql(s"CREATE TABLE IF NOT EXISTS $db.$table1(id int) STORED AS PARQUET")
          sql(s"INSERT INTO $db.$table1 SELECT 1")
          sql(s"CREATE TABLE IF NOT EXISTS $db.$table2(id int, name string) STORED AS PARQUET")
          sql(s"INSERT INTO $db.$table2 SELECT 1, 'a'")
          val join = s"SELECT a.id, b.name FROM $db.$table1 a JOIN $db.$table2 b ON a.id=b.id"
          assert(sql(join).collect().length == 1)
        })
    }
  }

  test("[KYUUBI #3343] check persisted view creation") {
    val table = "hive_src"
    val adminPermView = "admin_perm_view"
    val permView = "perm_view"

    withCleanTmpResources(Seq(
      (adminPermView, "view"),
      (permView, "view"),
      (table, "table"))) {
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $table (id int)"))

      doAs(admin, sql(s"CREATE VIEW ${adminPermView} AS SELECT * FROM $table"))

      val e1 = intercept[AccessControlException](
        doAs(someone, sql(s"CREATE VIEW $permView AS SELECT 1 as a")))
      assert(e1.getMessage.contains(s"does not have [create] privilege on [default/$permView]"))

      val e2 = intercept[AccessControlException](
        doAs(someone, sql(s"CREATE VIEW $permView AS SELECT * FROM $table")))
      assert(e2.getMessage.contains(s"does not have [select] privilege on [default/$table/id]"))
    }
  }

  test("[KYUUBI #3326] check persisted view and skip shadowed table") {
    val db1 = defaultDb
    val table = "hive_src"
    val permView = "perm_view"

    withCleanTmpResources(Seq(
      (s"$db1.$table", "table"),
      (s"$db1.$permView", "view"))) {
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table (id int, name string)"))
      doAs(admin, sql(s"CREATE VIEW $db1.$permView AS SELECT * FROM $db1.$table"))

      // KYUUBI #3326: with no privileges to the permanent view or the source table
      val e1 = intercept[AccessControlException](
        doAs(
          someone, {
            sql(s"select * from $db1.$permView").collect()
          }))
      assert(e1.getMessage.contains(s"does not have [select] privilege on [$db1/$permView/id]"))
    }
  }

  test("KYUUBI #4504: query permanent view with privilege to permanent view only") {
    val db1 = defaultDb
    val table = "hive_src"
    val permView = "perm_view"
    val userPermViewOnly = permViewOnlyUser

    withCleanTmpResources(Seq(
      (s"$db1.$table", "table"),
      (s"$db1.$permView", "view"))) {
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table (id int, name string)"))
      doAs(admin, sql(s"CREATE VIEW $db1.$permView AS SELECT * FROM $db1.$table"))

      // query all columns of the permanent view
      // with access privileges to the permanent view but no privilege to the source table
      val sql1 = s"SELECT * FROM $db1.$permView"
      doAs(userPermViewOnly, { sql(sql1).collect() })

      // query the second column of permanent view with multiple columns
      // with access privileges to the permanent view but no privilege to the source table
      val sql2 = s"SELECT name FROM $db1.$permView"
      doAs(userPermViewOnly, { sql(sql2).collect() })
    }
  }

  test("[KYUUBI #3371] support throws all disallowed privileges in exception") {
    val db1 = defaultDb
    val srcTable1 = "hive_src1"
    val srcTable2 = "hive_src2"
    val sinkTable1 = "hive_sink1"

    withCleanTmpResources(Seq(
      (s"$db1.$srcTable1", "table"),
      (s"$db1.$srcTable2", "table"),
      (s"$db1.$sinkTable1", "table"))) {
      doAs(
        admin,
        sql(s"CREATE TABLE IF NOT EXISTS $db1.$srcTable1" +
          s" (id int, name string, city string)"))

      doAs(
        admin,
        sql(s"CREATE TABLE IF NOT EXISTS $db1.$srcTable2" +
          s" (id int, age int)"))

      doAs(
        admin,
        sql(s"CREATE TABLE IF NOT EXISTS $db1.$sinkTable1" +
          s" (id int, age int, name string, city string)"))

      val insertSql1 = s"INSERT INTO $sinkTable1" +
        s" SELECT tb1.id as id, tb2.age as age, tb1.name as name, tb1.city as city" +
        s" FROM $db1.$srcTable1 as tb1" +
        s" JOIN $db1.$srcTable2 as tb2" +
        s" on tb1.id = tb2.id"

      withSingleCallEnabled {
        val e = intercept[AccessControlException](doAs(someone, sql(insertSql1)))
        assert(e.getMessage.contains(s"does not have" +
          s" [select] privilege on" +
          s" [$db1/$srcTable1/city,$db1/$srcTable1/id,$db1/$srcTable1/name," +
          s"$db1/$srcTable2/age,$db1/$srcTable2/id]," +
          s" [update] privilege on [$db1/$sinkTable1]"))
      }
    }
  }

  test("[KYUUBI #3411] skip checking cache table") {
    val db1 = defaultDb
    val srcTable1 = "hive_src1"
    val cacheTable1 = "cacheTable1"
    val cacheTable2 = "cacheTable2"
    val cacheTable3 = "cacheTable3"
    val cacheTable4 = "cacheTable4"

    withCleanTmpResources(Seq(
      (s"$db1.$srcTable1", "table"),
      (s"$db1.$cacheTable1", "cache"),
      (s"$db1.$cacheTable2", "cache"),
      (s"$db1.$cacheTable3", "cache"),
      (s"$db1.$cacheTable4", "cache"))) {

      doAs(
        admin,
        sql(s"CREATE TABLE IF NOT EXISTS $db1.$srcTable1" +
          s" (id int, name string, city string)"))

      withSingleCallEnabled {
        val e1 = intercept[AccessControlException](
          doAs(someone, sql(s"CACHE TABLE $cacheTable2 select * from $db1.$srcTable1")))
        assert(
          e1.getMessage.contains(s"does not have [select] privilege on " +
            s"[$db1/$srcTable1/city,$db1/$srcTable1/id,$db1/$srcTable1/name]"))
      }
      doAs(admin, sql(s"CACHE TABLE $cacheTable3 SELECT 1 AS a, 2 AS b "))
      doAs(someone, sql(s"CACHE TABLE $cacheTable4 select 1 as a, 2 as b "))
    }
  }

  test("a nondeterministic view referenced twice through a CTE is computed once") {
    val view = s"$defaultDb.pvm_nondeterministic_view"
    withCleanTmpResources(Seq((view, "view"))) {
      doAs(admin) {
        sql(s"CREATE VIEW $view AS SELECT id, uuid() AS r FROM range(20)")
        val query = sql(s"WITH c AS (SELECT * FROM $view) " +
          "SELECT a.id, a.r AS l, b.r AS r FROM c a JOIN c b ON a.id = b.id")
        // Spark keeps a nondeterministic CTE out of line when it is referenced more than once:
        // each reference is planned under a rebalance shuffle and the physical plan reuses one
        // Exchange. Inlining it would evaluate uuid() separately for each reference.
        assert(
          query.queryExecution.optimizedPlan.exists(_.isInstanceOf[RepartitionByExpression]),
          "Expected the nondeterministic CTE to stay out of line")
        val rows = query.collect()
        assert(rows.length == 20)
        assert(rows.forall(row => row.getString(1) == row.getString(2)))
        assert(
          query.queryExecution.executedPlan.toString.contains("ReusedExchange"),
          "Expected both CTE references to share one Exchange")
      }
    }
  }

  test("a nondeterministic view referenced twice through a CTE yields the same values") {
    val view = s"$defaultDb.pvm_reflect_nondeterministic_view"
    withCleanTmpResources(Seq((view, "view"))) {
      doAs(admin) {
        // uuid() and rand() are seeded at analysis time, so inlined copies of the view happen to
        // agree. reflect() draws a fresh value on every evaluation, so they do not.
        sql(s"CREATE VIEW $view AS " +
          "SELECT id, reflect('java.util.UUID', 'randomUUID') AS r FROM range(20)")
        val rows = sql(s"WITH c AS (SELECT * FROM $view) " +
          "SELECT a.id, a.r AS l, b.r AS r FROM c a JOIN c b ON a.id = b.id").collect()
        assert(rows.length == 20)
        assert(
          rows.forall(row => row.getString(1) == row.getString(2)),
          "Expected both CTE references to see the same evaluation of the view")
      }
    }
  }

  test("[KYUUBI #7738] cached permanent view is reused when referenced twice in one query") {
    val db1 = defaultDb
    val srcTable = "pvm_cache_src"
    val view = "pvm_cache_view"

    withCleanTmpResources(Seq((s"$db1.$view", "view"), (s"$db1.$srcTable", "table"))) {
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$srcTable (id int, k int)"))
      doAs(admin, sql(s"CREATE OR REPLACE VIEW $db1.$view AS SELECT id, k FROM $db1.$srcTable"))

      doAs(admin) {
        val df = spark.table(s"$db1.$view")
        df.cache()
        try {
          df.count()
          // The same cached relation appears twice in one plan, so the analyzer replaces one of
          // them with PermanentViewMarker.newInstance(). Both occurrences should still be served
          // from the cache.
          val optimized = df.join(df.select("k").distinct(), "k").queryExecution.optimizedPlan
          assert(optimized.collect { case r: InMemoryRelation => r }.size === 2)
          assert(optimized.collect { case r: HiveTableRelation => r }.isEmpty)
          assert(optimized.collect { case r: LogicalRelation => r }.isEmpty)

          // Reusing an already analysed plan feeds a renewed marker back in, so newInstance()
          // nests one Project inside another. Every layer has to be seen through.
          val reused = df.join(df.select("k").distinct(), "k")
          val nested = reused.join(reused.select("k").distinct(), "k")
            .queryExecution.optimizedPlan
          assert(nested.collect { case r: InMemoryRelation => r }.size === 4)
          assert(nested.collect { case r: HiveTableRelation => r }.isEmpty)
          assert(nested.collect { case r: LogicalRelation => r }.isEmpty)
        } finally {
          df.unpersist()
        }
      }
    }
  }

  test("[KYUUBI #3608] Support {OWNER} variable for queries") {
    val db = defaultDb
    val table = "owner_variable"

    val select = s"SELECT key FROM $db.$table"

    withCleanTmpResources(Seq((s"$db.$table", "table"))) {
      doAs(
        defaultTableOwner,
        assert(Try {
          sql(s"CREATE TABLE $db.$table (key int, value int) USING $format")
        }.isSuccess))

      doAs(
        defaultTableOwner,
        assert(Try {
          sql(select).collect()
        }.isSuccess))

      doAs(
        createOnlyUser, {
          val e = intercept[AccessControlException](sql(select).collect())
          assert(e.getMessage === errorMessage("select", s"$db/$table/key"))
        })
    }
  }

  test("apply row filters and data masks to the table owner") {
    val table = s"$defaultDb.src"
    withCleanTmpResources(Seq((table, "table"))) {
      doAs(admin) {
        sql(s"CREATE TABLE $table (key int, value2 string) USING $format")
        sql(s"INSERT INTO $table VALUES (1, 'hello'), (20, 'world')")
      }
      val tableId = spark.sessionState.sqlParser.parseTableIdentifier(table)
      val meta = spark.sessionState.catalog.getTableMetadata(tableId)
      spark.sessionState.catalog.alterTable(meta.copy(owner = tableOwnerUser))
      // the owner is allowed by the {OWNER} variable, which the row filter and
      // data mask lookups do not resolve
      checkAnswer(tableOwnerUser, s"SELECT key, value2 FROM $table", Seq(Row(1, "xxxxx")))
    }
  }

  test("modified query plan should correctly report stats") {
    val db = "stats_test"
    val table = "stats"
    withCleanTmpResources(
      Seq(
        (s"$db.$table", "table"),
        (s"$db", "database"))) {
      doAs(admin, sql(s"CREATE DATABASE IF NOT EXISTS $db"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db.$table (key int) USING $format"))
      sql("SHOW DATABASES").queryExecution.optimizedPlan.stats
      sql(s"SHOW TABLES IN $db").queryExecution.optimizedPlan.stats
    }
  }

  test("[KYUUBI #4658] insert overwrite hive directory") {
    val db1 = defaultDb
    val table = "src"

    withCleanTmpResources(Seq((s"$db1.$table", "table"))) {
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table (id int, name string)"))
      val e = intercept[AccessControlException](
        doAs(
          someone,
          sql(
            s"""INSERT OVERWRITE DIRECTORY '/tmp/test_dir' ROW FORMAT DELIMITED FIELDS
               | TERMINATED BY ','
               | SELECT * FROM $db1.$table;""".stripMargin)))
      assert(e.getMessage.contains(s"does not have [select] privilege on [$db1/$table/id]"))
    }
  }

  test("[KYUUBI #4658] insert overwrite datasource directory") {
    val db1 = defaultDb
    val table = "src"

    withCleanTmpResources(Seq((s"$db1.$table", "table"))) {
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table (id int, name string)"))
      val e = intercept[AccessControlException](
        doAs(
          someone,
          sql(
            s"""INSERT OVERWRITE DIRECTORY '/tmp/test_dir'
               | USING parquet
               | SELECT * FROM $db1.$table;""".stripMargin)))
      assert(e.getMessage.contains(
        s"does not have [write] privilege on [[/tmp/test_dir, /tmp/test_dir/]]"))
    }
  }

  test("[KYUUBI #5417] should not check scalar-subquery in permanent view") {
    val db1 = defaultDb
    val table1 = "table1"
    val table2 = "table2"
    val view1 = "view1"
    withCleanTmpResources(
      Seq((s"$db1.$table1", "table"), (s"$db1.$table2", "table"), (s"$db1.$view1", "view"))) {
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int)"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table2 (id int, scope int)"))

      val e1 = intercept[AccessControlException] {
        doAs(
          someone,
          sql(
            s"""
               |WITH temp AS (
               |    SELECT max(scope) max_scope
               |    FROM $db1.$table1)
               |SELECT id as new_id FROM $db1.$table2
               |WHERE scope = (SELECT max_scope FROM temp)
               |""".stripMargin).show())
      }
      // Will first check subquery privilege.
      assert(e1.getMessage.contains(s"does not have [select] privilege on [$db1/$table1/scope]"))

      doAs(
        admin,
        sql(
          s"""
             |CREATE VIEW $db1.$view1
             |AS
             |WITH temp AS (
             |    SELECT max(scope) max_scope
             |    FROM $db1.$table1)
             |SELECT id as new_id FROM $db1.$table2
             |WHERE scope = (SELECT max_scope FROM temp)
             |""".stripMargin))
      // Will just check permanent view privilege.
      val e2 = intercept[AccessControlException](
        doAs(someone, sql(s"SELECT * FROM $db1.$view1".stripMargin).show()))
      assert(e2.getMessage.contains(s"does not have [select] privilege on [$db1/$view1/new_id]"))
    }
  }

  test("[KYUUBI #5417] should not check in-subquery in permanent view") {
    val db1 = defaultDb
    val table1 = "table1"
    val table2 = "table2"
    val view1 = "view1"
    withCleanTmpResources(
      Seq((s"$db1.$table1", "table"), (s"$db1.$table2", "table"), (s"$db1.$view1", "view"))) {
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int)"))
      doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table2 (id int, scope int)"))

      val e1 = intercept[AccessControlException] {
        doAs(
          someone,
          sql(
            s"""
               |WITH temp AS (
               |    SELECT max(scope) max_scope
               |    FROM $db1.$table1)
               |SELECT id as new_id FROM $db1.$table2
               |WHERE scope in (SELECT max_scope FROM temp)
               |""".stripMargin).show())
      }
      // Will first check subquery privilege.
      assert(e1.getMessage.contains(s"does not have [select] privilege on [$db1/$table1/scope]"))

      doAs(
        admin,
        sql(
          s"""
             |CREATE VIEW $db1.$view1
             |AS
             |WITH temp AS (
             |    SELECT max(scope) max_scope
             |    FROM $db1.$table1)
             |SELECT id as new_id FROM $db1.$table2
             |WHERE scope in (SELECT max_scope FROM temp)
             |""".stripMargin))
      // Will just check permanent view privilege.
      val e2 = intercept[AccessControlException](
        doAs(someone, sql(s"SELECT * FROM $db1.$view1".stripMargin).show()))
      assert(e2.getMessage.contains(s"does not have [select] privilege on [$db1/$view1/new_id]"))
    }
  }

  test("[KYUUBI #5475] Check permanent view's subquery should check view's correct privilege") {
    val db1 = defaultDb
    val table1 = "table1"
    val table2 = "table2"
    val view1 = "view1"
    withSingleCallEnabled {
      withCleanTmpResources(
        Seq((s"$db1.$table1", "table"), (s"$db1.$table2", "table"), (s"$db1.$view1", "view"))) {
        doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1(id int, scope int)"))
        doAs(
          admin,
          sql(
            s"""
               | CREATE TABLE IF NOT EXISTS $db1.$table2(
               |  id int,
               |  name string,
               |  age int,
               |  scope int)
               | """.stripMargin))
        doAs(
          admin,
          sql(
            s"""
               |CREATE VIEW $db1.$view1
               |AS
               |WITH temp AS (
               |    SELECT max(scope) max_scope
               |    FROM $db1.$table1)
               |SELECT id, name, max(scope) as max_scope, sum(age) sum_age
               |FROM $db1.$table2
               |WHERE scope in (SELECT max_scope FROM temp)
               |GROUP BY id, name
               |""".stripMargin))
        // Will just check permanent view privilege.
        val e2 = intercept[AccessControlException](
          doAs(
            someone,
            sql(s"SELECT id as new_id, name, max_scope FROM $db1.$view1".stripMargin).show()))
        assert(e2.getMessage.contains(
          s"does not have [select] privilege on " +
            s"[$db1/$view1/id,$db1/$view1/max_scope,$db1/$view1/name]"))
      }
    }
  }

  test("[KYUUBI #5492] saveAsTable create DataSource table miss db info") {
    val table1 = "table1"
    withSingleCallEnabled {
      withCleanTmpResources(Seq.empty) {
        val df = doAs(
          admin,
          sql(s"SELECT * FROM VALUES(1, 100),(2, 200),(3, 300) AS t(id, scope)")).persist()
        interceptEndsWith[AccessControlException](
          doAs(someone, df.write.mode("overwrite").saveAsTable(table1)))(
          s"does not have [create] privilege on [$defaultDb/$table1]")
      }
    }
  }

  test("[KYUUBI #5472] Permanent View should pass column when child plan no output ") {
    val db1 = defaultDb
    val table1 = "table1"
    val view1 = "view1"
    val view2 = "view2"
    withSingleCallEnabled {
      withCleanTmpResources(
        Seq((s"$db1.$table1", "table"), (s"$db1.$view1", "view"), (s"$db1.$view2", "view"))) {
        doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int)"))
        doAs(admin, sql(s"CREATE VIEW $db1.$view1 AS SELECT * FROM $db1.$table1"))
        doAs(
          admin,
          sql(
            s"""
               |CREATE VIEW $db1.$view2
               |AS
               |SELECT count(*) as cnt, sum(id) as sum_id FROM $db1.$table1
              """.stripMargin))
        checkAnswer(someone, s"SELECT count(*) FROM $db1.$table1", Row(0) :: Nil)

        checkAnswer(someone, s"SELECT count(*) FROM $db1.$view1", Row(0) :: Nil)

        checkAnswer(someone, s"SELECT count(*) FROM $db1.$view2", Row(1) :: Nil)

        interceptEndsWith[AccessControlException](
          doAs(someone, sql(s"SELECT count(id) FROM $db1.$table1 WHERE id > 10").show()))(
          s"does not have [select] privilege on [$db1/$table1/id]")

        interceptEndsWith[AccessControlException](
          doAs(someone, sql(s"SELECT count(id) FROM $db1.$view1 WHERE id > 10").show()))(
          s"does not have [select] privilege on [$db1/$view1/id]")

        interceptEndsWith[AccessControlException](
          doAs(someone, sql(s"SELECT count(sum_id) FROM $db1.$view2 WHERE sum_id > 10").show()))(
          s"does not have [select] privilege on [$db1/$view2/sum_id]")

        interceptEndsWith[AccessControlException](
          doAs(someone, sql(s"SELECT count(scope) FROM $db1.$table1 WHERE id > 10").show()))(
          s"does not have [select] privilege on [$db1/$table1/scope,$db1/$table1/id]")

        interceptEndsWith[AccessControlException](
          doAs(someone, sql(s"SELECT count(scope) FROM $db1.$view1 WHERE id > 10").show()))(
          s"does not have [select] privilege on [$db1/$view1/scope,$db1/$view1/id]")

        interceptEndsWith[AccessControlException](
          doAs(someone, sql(s"SELECT count(cnt) FROM $db1.$view2 WHERE sum_id > 10").show()))(
          s"does not have [select] privilege on [$db1/$view2/cnt,$db1/$view2/sum_id]")
      }
    }
  }

  test("[KYUUBI #5503][AUTHZ] Check plan auth checked should not set tag to all child nodes") {
    val db1 = defaultDb
    val table1 = "table1"
    val table2 = "table2"
    val perm_view = "perm_view"
    withSingleCallEnabled {
      withCleanTmpResources(
        Seq(
          (s"$db1.$table1", "table"),
          (s"$db1.$table2", "table"),
          (s"$db1.$perm_view", "view"))) {
        doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int)"))
        doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table2 (id int, scope int)"))
        doAs(admin, sql(s"CREATE VIEW $db1.$perm_view AS SELECT * FROM $db1.$table2"))
        interceptEndsWith[AccessControlException](
          doAs(
            someone,
            sql(
              s"""
                 |SELECT t1.id
                 |FROM $db1.$table1 t1,
                 |LATERAL (
                 |  SELECT *
                 |  FROM $db1.$perm_view t2
                 |  WHERE t1.id = t2.id
                 |)
                 |""".stripMargin).show()))(
          s"does not have [select] privilege on " +
            s"[$db1/$perm_view/id,$db1/$perm_view/scope]")
        interceptEndsWith[AccessControlException](
          doAs(
            permViewOnlyUser,
            sql(
              s"""
                 |SELECT t1.id
                 |FROM $db1.$table1 t1,
                 |LATERAL (
                 |  SELECT *
                 |  FROM $db1.$perm_view t2
                 |  WHERE t1.id = t2.id
                 |)
                 |""".stripMargin).show()))(
          s"does not have [select] privilege on " +
            s"[$db1/$table1/id]")

        interceptEndsWith[AccessControlException](
          doAs(
            someone,
            sql(
              s"""
                 |SELECT t1.id
                 |FROM $db1.$table1 t1,
                 |LATERAL (
                 |  SELECT *
                 |  FROM $db1.$table2 t2
                 |  WHERE t1.id = t2.id
                 |)
                 |""".stripMargin).show()))(
          s"does not have [select] privilege on " +
            s"[$db1/$table2/id,$db1/$table2/scope]")
        interceptEndsWith[AccessControlException](
          doAs(
            table2OnlyUser,
            sql(
              s"""
                 |SELECT t1.id
                 |FROM $db1.$table1 t1,
                 |LATERAL (
                 |  SELECT *
                 |  FROM $db1.$table2 t2
                 |  WHERE t1.id = t2.id
                 |)
                 |""".stripMargin).show()))(
          s"does not have [select] privilege on " +
            s"[$db1/$table1/id]")
      }
    }
  }

  test("InsertIntoHiveDirCommand") {
    val db1 = defaultDb
    val table1 = "table1"
    withTempDir { path =>
      withSingleCallEnabled {
        withCleanTmpResources(Seq((s"$db1.$table1", "table"))) {
          doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int)"))
          interceptEndsWith[AccessControlException](doAs(
            someone,
            sql(
              s"""
                 |INSERT OVERWRITE DIRECTORY '$path'
                 |ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
                 |SELECT * FROM $db1.$table1""".stripMargin)))(
            s"does not have [select] privilege on [$db1/$table1/id,$db1/$table1/scope], " +
              s"[write] privilege on [[$path, $path/]]")
        }
      }
    }
  }

  test("InsertIntoDataSourceDirCommand") {
    val db1 = defaultDb
    val table1 = "table1"
    withTempDir { path =>
      withSingleCallEnabled {
        withCleanTmpResources(Seq((s"$db1.$table1", "table"))) {
          doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int)"))
          interceptEndsWith[AccessControlException](doAs(
            someone,
            sql(
              s"""
                 |INSERT OVERWRITE DIRECTORY '$path'
                 |USING parquet
                 |SELECT * FROM $db1.$table1""".stripMargin)))(
            s"does not have [write] privilege on [[$path, $path/]]")
        }
      }
    }
  }

  test("SaveIntoDataSourceCommand") {
    withTempDir { path =>
      withSingleCallEnabled {
        val df = sql("SELECT 1 as id, 'Tony' as name")
        interceptEndsWith[AccessControlException](doAs(
          someone,
          df.write.format("console").mode("append").save(path.toString)))(
          s"does not have [write] privilege on [[$path, $path/]]")
      }
    }
  }

  test("HadoopFsRelation") {
    val db1 = defaultDb
    val table1 = "table1"
    withTempDir { path =>
      withSingleCallEnabled {
        withCleanTmpResources(Seq((s"$db1.$table1", "table"))) {
          doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int)"))
          doAs(
            admin,
            sql(
              s"""
                 |INSERT OVERWRITE DIRECTORY '$path'
                 |USING parquet
                 |SELECT * FROM $db1.$table1""".stripMargin))

          interceptEndsWith[AccessControlException](
            doAs(
              someone,
              sql(
                s"""
                   |INSERT OVERWRITE DIRECTORY '$path'
                   |USING parquet
                   |SELECT * FROM $db1.$table1""".stripMargin)))(
            s"does not have [write] privilege on [[$path, $path/]]")

          doAs(admin, sql(s"SELECT * FROM parquet.`$path`".stripMargin).explain(true))
          interceptEndsWith[AccessControlException](
            doAs(someone, sql(s"SELECT * FROM parquet.`$path`".stripMargin).explain(true)))(
            s"does not have [read] privilege on " +
              s"[[file:$path, file:$path/]]")
        }
      }
    }
  }

  test("LoadDataCommand") {
    // Spark 4.0 rejects `LOAD DATA` for datasource tables, so make the table Hive-native
    // (STORED AS TEXTFILE); RuleAuthorization authorizes LoadDataCommand before eager execution.
    val db1 = defaultDb
    val table1 = "table1"
    withSingleCallEnabled {
      withTempDir { path =>
        withCleanTmpResources(Seq((s"$db1.$table1", "table"))) {
          doAs(
            admin,
            sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int) STORED AS TEXTFILE"))
          val loadDataSql =
            s"""
               |LOAD DATA LOCAL INPATH '$path'
               |OVERWRITE INTO TABLE $db1.$table1
               |""".stripMargin
          doAs(admin, sql(loadDataSql).explain(true))
          interceptEndsWith[AccessControlException](
            doAs(someone, sql(loadDataSql).explain(true)))(
            s"does not have [read] privilege on [[$path, $path/]], " +
              s"[update] privilege on [$db1/$table1]")
        }
      }
    }
  }

  test("Add resource command") {
    withTempDir { path =>
      withSingleCallEnabled {
        val supportedCommand = Seq("JAR", "FILE", "ARCHIVE")
        supportedCommand.foreach { cmd =>
          interceptEndsWith[AccessControlException](
            doAs(someone, sql(s"ADD $cmd $path")))(
            s"does not have [read] privilege on [[$path, $path/]]")
        }
      }
    }
  }

  test("CreateDatabaseCommand/AlterDatabaseSetLocationCommand") {
    val db1 = "db1"
    withSingleCallEnabled {
      withTempDir { path1 =>
        withTempDir { path2 =>
          withCleanTmpResources(Seq((s"$db1", "database"))) {
            interceptEndsWith[AccessControlException](
              doAs(someone, sql(s"CREATE DATABASE $db1 LOCATION '$path1'")))(
              s"does not have [create] privilege on [$db1], " +
                s"[write] privilege on [[$path1, $path1/]]")
            doAs(admin, sql(s"CREATE DATABASE $db1 LOCATION '$path1'"))
            interceptEndsWith[AccessControlException](
              doAs(someone, sql(s"ALTER DATABASE $db1 SET LOCATION '$path2'")))(
              s"does not have [alter] privilege on [$db1], " +
                s"[write] privilege on [[$path2, $path2/]]")
            val e = intercept[UndeclaredThrowableException](
              doAs(admin, sql(s"ALTER DATABASE $db1 SET LOCATION '$path2'")))
            assert(e.getCause.getMessage.contains("does not support altering database location"))
          }
        }
      }
    }
  }

  test("AlterTableSetLocationCommand/AlterTableAddPartitionCommand") {
    val db1 = defaultDb
    val table1 = "table1"
    val table2 = "table2"
    withSingleCallEnabled {
      withTempDir { path1 =>
        withCleanTmpResources(Seq((s"$db1.$table1", "table"), (s"$db1.$table2", "table"))) {
          doAs(
            admin,
            sql(
              s"""
                 |CREATE TABLE IF NOT EXISTS $db1.$table1(
                 |id int,
                 |scope int,
                 |day string)
                 |PARTITIONED BY (day)
                 |""".stripMargin))
          interceptEndsWith[AccessControlException](
            doAs(someone, sql(s"ALTER TABLE $db1.$table1 SET LOCATION '$path1'")))(
            s"does not have [alter] privilege on [$db1/$table1], " +
              s"[write] privilege on [[$path1, $path1/]]")

          withTempDir { path2 =>
            withTempDir { path3 =>
              interceptEndsWith[AccessControlException](
                doAs(
                  someone,
                  sql(
                    s"""
                       |ALTER TABLE $db1.$table1
                       |ADD
                       |PARTITION (day='2023-01-01') LOCATION '$path2'
                       |PARTITION (day='2023-01-02') LOCATION '$path3'
                       |""".stripMargin)))(
                s"does not have [alter] privilege on [$db1/$table1/day], " +
                  s"[write] privilege on [[$path2, $path2/],[$path3, $path3/]]")
            }
          }
        }
      }
    }
  }

  test("Table Command location privilege") {
    val db1 = defaultDb
    val table1 = "table1"
    val table2 = "table2"
    withSingleCallEnabled {
      withTempDir { path =>
        withCleanTmpResources(Seq((s"$db1.$table1", "table"), (s"$db1.$table2", "table"))) {
          interceptEndsWith[AccessControlException](doAs(
            someone,
            sql(
              s"""
                 |CREATE TABLE IF NOT EXISTS $db1.$table1(id int, scope int)
                 |LOCATION '$path'""".stripMargin)))(
            s"does not have [create] privilege on [$db1/$table1], " +
              s"[write] privilege on [[file://$path, file://$path/]]")
          doAs(
            admin,
            sql(
              s"""
                 |CREATE TABLE IF NOT EXISTS $db1.$table1(id int, scope int)
                 |LOCATION '$path'""".stripMargin))
          interceptEndsWith[AccessControlException](
            doAs(
              someone,
              sql(
                s"""
                   |CREATE TABLE $db1.$table2
                   |LIKE $db1.$table1
                   |LOCATION '$path'
                   |""".stripMargin)))(
            s"does not have [select] privilege on [$db1/$table1], " +
              s"[create] privilege on [$db1/$table2], " +
              s"[write] privilege on [[$path, $path/]]")
          interceptEndsWith[AccessControlException](
            doAs(
              someone,
              sql(
                s"""
                   |CREATE TABLE $db1.$table2
                   |LOCATION '$path'
                   |AS
                   |SELECT * FROM $db1.$table1
                   |""".stripMargin)))(
            if (isSparkV40OrGreater) {
              // Spark 4.0 no longer propagates CTAS output columns into the create privilege
              s"does not have [select] privilege on [$db1/$table1/id,$db1/$table1/scope], " +
                s"[create] privilege on [$db1/$table2], " +
                s"[write] privilege on [[file://$path, file://$path/]]"
            } else {
              s"does not have [select] privilege on [$db1/$table1/id,$db1/$table1/scope], " +
                s"[create] privilege on [$db1/$table2/id,$db1/$table2/scope], " +
                s"[write] privilege on [[file://$path, file://$path/]]"
            })
        }
      }
    }
  }

  test("[KYUUBI #5677][AUTHZ] Typeof expression miss column information") {
    val db1 = defaultDb
    val table1 = "table1"
    withSingleCallEnabled {
      withCleanTmpResources(Seq((s"$db1.$table1", "table"))) {
        doAs(
          admin,
          sql(
            s"""
               |CREATE TABLE IF NOT EXISTS $db1.$table1(
               |id int,
               |scope int,
               |day string)
               |""".stripMargin))
        doAs(admin, sql(s"INSERT INTO $db1.$table1 SELECT 1, 2, 'TONY'"))
        interceptEndsWith[AccessControlException](
          doAs(
            someone,
            sql(s"SELECT typeof(id), typeof(typeof(day)) FROM $db1.$table1").collect()))(
          s"does not have [select] privilege on [$db1/$table1/day,$db1/$table1/id]")
        interceptEndsWith[AccessControlException](
          doAs(
            someone,
            sql(
              s"""
                 |SELECT
                 |typeof(cast(id as string)),
                 |typeof(substring(day, 1, 3))
                 |FROM $db1.$table1""".stripMargin).collect()))(
          s"does not have [select] privilege on [$db1/$table1/day,$db1/$table1/id]")
        checkAnswer(
          admin,
          s"""
             |SELECT
             |typeof(id),
             |typeof(typeof(day)),
             |typeof(cast(id as string)),
             |typeof(substring(day, 1, 3))
             |FROM $db1.$table1""".stripMargin,
          Seq(Row("int", "string", "string", "string")))
      }
    }
  }

  test("[KYUUBI #7568][AUTHZ] Typeof expression is eliminated below the root plan node") {
    // RuleEliminateTypeOf must walk the whole plan, mirroring RuleApplyTypeOfMarker which
    // marks with transformAllExpressions. When only the root node is visited, a TypeOfPlaceHolder
    // living under Sort/Union/Aggregate survives into execution and fails with
    // CLASS_NOT_OVERRIDE_EXPECTED_METHOD, since the placeholder implements no eval.
    val db1 = defaultDb
    val table1 = "table1"
    withSingleCallEnabled {
      withCleanTmpResources(Seq((s"$db1.$table1", "table"))) {
        doAs(
          admin,
          sql(
            s"""
               |CREATE TABLE IF NOT EXISTS $db1.$table1(
               |id int,
               |scope int,
               |day string)
               |""".stripMargin))
        doAs(admin, sql(s"INSERT INTO $db1.$table1 SELECT 1, 2, 'TONY'"))

        // root is Sort
        checkAnswer(
          admin,
          s"SELECT typeof(id) AS t FROM $db1.$table1 ORDER BY t",
          Seq(Row("int")))

        // root is Union. UNION ALL has no order guarantee, and an ORDER BY would put a Sort
        // above the Union, so sort the collected rows instead to keep Union as the root node.
        doAs(
          admin,
          assert(sql(
            s"""
               |SELECT typeof(id) FROM $db1.$table1
               |UNION ALL
               |SELECT typeof(day) FROM $db1.$table1""".stripMargin)
            .collect().sortBy(_.getString(0)) === Seq(Row("int"), Row("string"))))

        // root is Aggregate
        checkAnswer(
          admin,
          s"SELECT typeof(id), count(*) FROM $db1.$table1 GROUP BY typeof(id)",
          Seq(Row("int", 1)))

        // typeof inside a subquery
        checkAnswer(
          admin,
          s"SELECT t FROM (SELECT typeof(scope) AS t FROM $db1.$table1) x WHERE t = 'int'",
          Seq(Row("int")))
      }
    }
  }

  test("[KYUUBI #5692][Bug] Authz not skip explain command") {
    val db1 = defaultDb
    val table1 = "table1"
    withSingleCallEnabled {
      withCleanTmpResources(Seq((s"$db1.$table1", "table"))) {
        doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int)"))
        val explainSql =
          s"""
             |EXPLAIN
             |SELECT id FROM $db1.$table1
             |""".stripMargin
        doAs(admin, sql(explainSql))
        val result = doAs(someone, sql(explainSql).collect()).head.getString(0)
        assert(!result.contains("Error occurred during query planning"))
        assert(!result.contains(s"does not have [select] privilege on [$db1/$table1/id]"))
        interceptEndsWith[AccessControlException](
          doAs(someone, sql(s"SELECT id FROM $db1.$table1").collect()))(
          s"does not have [select] privilege on [$db1/$table1/id]")
      }
    }
  }

  test("[KYUUBI #5793][BUG] PVM with nested scala-subquery should not src table privilege") {
    val db1 = defaultDb
    val table1 = "table1"
    val table2 = "table2"
    val table3 = "table3"
    val view1 = "perm_view"
    withSingleCallEnabled {
      withCleanTmpResources(
        Seq(
          (s"$db1.$table1", "table"),
          (s"$db1.$table2", "table"),
          (s"$db1.$table3", "table"),
          (s"$db1.$view1", "view"))) {
        doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1(id int, scope int)"))
        doAs(
          admin,
          sql(
            s"""
               | CREATE TABLE IF NOT EXISTS $db1.$table2(
               |  id int,
               |  name string,
               |  age int,
               |  scope int)
               | """.stripMargin))
        doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table3(id int, scope int)"))
        doAs(
          admin,
          sql(
            s"""
               |CREATE VIEW $db1.$view1
               |AS
               |SELECT id, name, max(scope) as max_scope, sum(age) sum_age
               |FROM $db1.$table2
               |WHERE scope in (
               |    SELECT max(scope) max_scope
               |    FROM $db1.$table1
               |    WHERE id IN (SELECT id FROM $db1.$table3)
               |)
               |GROUP BY id, name
               |""".stripMargin))

        checkAnswer(permViewOnlyUser, s"SELECT * FROM $db1.$view1", Array.empty[Row])
      }
    }
  }

  test("[KYUUBI #5594][AUTHZ] BuildQuery should respect sort agg input") {
    val db1 = defaultDb
    val table1 = "table1"
    val view1 = "view1"
    withSingleCallEnabled {
      withCleanTmpResources(Seq((s"$db1.$table1", "table"), (s"$db1.$view1", "view"))) {
        doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int)"))
        doAs(admin, sql(s"CREATE VIEW $db1.$view1 AS SELECT * FROM $db1.$table1"))
        checkAnswer(
          someone,
          s"SELECT count(*) FROM $db1.$table1 WHERE id > 1",
          Row(0) :: Nil)
        checkAnswer(
          someone,
          s"SELECT count(*) FROM $db1.$view1 WHERE id > 1",
          Row(0) :: Nil)
        interceptContains[AccessControlException](
          doAs(
            someone,
            sql(s"SELECT count(id) FROM $db1.$view1 WHERE id > 1").collect()))(
          s"does not have [select] privilege on [$db1/$view1/id]")
      }
    }
  }

  test("Test view lineage") {
    def extractLineage(sql: String): Lineage = {
      val parsed = spark.sessionState.sqlParser.parsePlan(sql)
      val qe = spark.sessionState.executePlan(parsed)
      val analyzed = qe.analyzed
      SparkSQLLineageParseHelper(spark).transformToLineage(0, analyzed).get
    }

    val db1 = defaultDb
    val table1 = "table1"
    val view1 = "view1"
    withSingleCallEnabled {
      withCleanTmpResources(Seq((s"$db1.$table1", "table"), (s"$db1.$view1", "view"))) {
        doAs(admin, sql(s"CREATE TABLE IF NOT EXISTS $db1.$table1 (id int, scope int)"))
        doAs(admin, sql(s"CREATE VIEW $db1.$view1 AS SELECT * FROM $db1.$table1"))

        val lineage = doAs(
          admin,
          extractLineage(s"SELECT id FROM $db1.$view1 WHERE id > 1"))
        assert(lineage.inputTables.size == 1)
        assert(lineage.inputTables.head === s"spark_catalog.$db1.$table1")
        assert(lineage.columnLineage.size == 1)
        assert(lineage.columnLineage.head.originalColumns.head === s"spark_catalog.$db1.$table1.id")
      }
    }
  }

  test("[KYUUBI #7186] Introduce RuleFunctionAuthorization") {
    val db = defaultDb
    val kyuubiFunc = "kyuubi_func1"
    withCleanTmpResources(Seq(
      (kyuubiFunc, "function"))) {
      val createKyuubiFunc =
        s"""
           |CREATE FUNCTION IF NOT EXISTS
           |  $db.$kyuubiFunc
           |  AS 'org.apache.hadoop.hive.ql.udf.generic.GenericUDFMaskHash'
           |""".stripMargin
      doAs(kent) {
        val e = intercept[AccessControlException](sql(createKyuubiFunc))
        assert(e.getMessage === errorMessage("create", s"$db/$kyuubiFunc"))
      }
      doAs(bob, assert(Try(sql(createKyuubiFunc)).isSuccess))
      doAs(admin, assert(Try(sql(createKyuubiFunc)).isSuccess))

      val selectKyuubiFunc =
        s"""
           |SELECT $db.$kyuubiFunc("KYUUBUI_TEST_STRING")""".stripMargin
      doAs(alice) {
        val e = intercept[AccessControlException](sql(selectKyuubiFunc))
        assert(e.getMessage === errorMessage("select", s"$db/$kyuubiFunc"))
      }
      doAs(kent, assert(Try(sql(selectKyuubiFunc)).isSuccess))
      doAs(bob, assert(Try(sql(selectKyuubiFunc)).isSuccess))
      doAs(admin, assert(Try(sql(selectKyuubiFunc)).isSuccess))
    }
  }
}
