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

import java.util.Properties

import scala.collection.JavaConverters._

import org.apache.hadoop.security.UserGroupInformation

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.plugin.spark.authz.{AccessControlException, OperationType}
import org.apache.kyuubi.plugin.spark.authz.ObjectType._
import org.apache.kyuubi.plugin.spark.authz.RangerTestUsers._
import org.apache.kyuubi.plugin.spark.authz.ranger.AccessType._

/**
 * The tests exercise the Ranger PDP remote authorizer (the default), which sends
 * authorization requests to a Ranger PDP server via REST APIs.
 *
 * By default, the requests go to [[MockPdpServer]] backed by the same policies used
 * by the other suites. To validate against a real Ranger PDP server, start one
 * configured with the same service (hive_jenkins) and policies, then run this suite
 * with the Ranger PDP server url and the Ranger PDP client settings, e.g. the
 * authentication settings, specified as system properties, e.g.
 * {{{
 * build/mvn test -pl extensions/spark/kyuubi-spark-authz -am -Dtest=none \
 *   -DforkMode=never \
 *   -DwildcardSuites=org.apache.kyuubi.plugin.spark.authz.ranger.RangerRemoteAuthorizerSuite \
 *   -Dranger.authz.remote.pdp.url=https://ranger-pdp.org:8585 \
 *   -Dranger.authz.remote.authn.type=header \
 *   -Dranger.authz.remote.authn.header.X-Forwarded-User=ranger
 * }}}
 *
 * The plugin reads the security-critical Ranger configurations from the configuration
 * resources only, so the suite passes them to the plugin explicitly; the system
 * properties above are consumed by this suite.
 *
 * Note that `-DforkMode=never` is required to run the tests in the maven JVM so
 * that the system properties reach the suite.
 */
class RangerRemoteAuthorizerSuite extends KyuubiFunSuite {

  private val RemoteAuthorizer = "org.apache.ranger.authz.remote.RangerRemoteAuthorizer"

  // when a real Ranger PDP server is given via the system property,
  // the mock server is not started
  private lazy val mockPdp: Option[MockPdpServer] =
    if (System.getProperty("ranger.authz.remote.pdp.url") == null) {
      Some(new MockPdpServer)
    } else {
      None
    }

  private def pdpUrl: String =
    System.getProperty("ranger.authz.remote.pdp.url", mockPdp.map(_.url).orNull)

  private def ugiOf(user: String): UserGroupInformation =
    UserGroupInformation.createRemoteUser(user)

  private def tableReq(user: String, db: String, table: String, accessType: AccessType) =
    AccessRequest(
      AccessResource(TABLE, db, table, null),
      ugiOf(user),
      OperationType.QUERY,
      accessType)

  private def uriReq(user: String, path: String) =
    AccessRequest(
      AccessResource(URI, path, null, null),
      ugiOf(user),
      OperationType.LOAD,
      READ)

  private def initializeRemoteAuthorizer(): Unit = {
    // ensures the Ranger configuration resources are loaded
    SparkRangerAdminPlugin.initialize()
    val properties = new Properties
    // the Ranger PDP client settings, e.g. the authentication settings,
    // can be specified as system properties of the test JVM
    System.getProperties.asScala
      .filter { case (key, _) => key.startsWith("ranger.authz.remote.") }
      .foreach { case (key, value) => properties.put(key, value) }
    properties.setProperty("ranger.authorizer.impl.class", RemoteAuthorizer)
    properties.setProperty("ranger.authz.remote.pdp.url", pdpUrl)
    SparkRangerAdminPlugin.reset()
    SparkRangerAdminPlugin.initialize(properties)
  }

  override def afterAll(): Unit = {
    SparkRangerAdminPlugin.reset()
    SparkRangerAdminPlugin.initialize()
    mockPdp.foreach(_.close())
    super.afterAll()
  }

  // the authorizer may be re-initialized by other suites running in the same JVM
  override def beforeEach(): Unit = {
    initializeRemoteAuthorizer()
    super.beforeEach()
  }

  test("verify allowed access") {
    SparkRangerAdminPlugin.verify(Seq(tableReq(bob, "default", "src", SELECT)))
    SparkRangerAdminPlugin.verify(
      Seq(
        AccessRequest(
          AccessResource(COLUMN, "default", "src", "key"),
          ugiOf(kent),
          OperationType.QUERY,
          SELECT)))
  }

  test("verify denied access") {
    val e = intercept[AccessControlException] {
      SparkRangerAdminPlugin.verify(Seq(tableReq(someone, "default", "src", SELECT)))
    }
    assert(e.getMessage.contains(s"does not have [select] privilege on [default/src]"))
  }

  test("verify multiple denied accesses in single call") {
    val config = SparkRangerAdminPlugin.config
    config.setBoolean("ranger.plugin.spark.authorize.in.single.call", true)
    try {
      initializeRemoteAuthorizer()
      val requests = Seq(
        tableReq(someone, "default", "src", SELECT),
        tableReq(someone, "default", "perm_view", SELECT))
      val e = intercept[AccessControlException] {
        SparkRangerAdminPlugin.verify(requests)
      }
      assert(e.getMessage.contains("[select] privilege on [default/src,default/perm_view]"))
    } finally {
      config.unset("ranger.plugin.spark.authorize.in.single.call")
      initializeRemoteAuthorizer()
    }
  }

  test("get filter expr") {
    val filterExpr =
      SparkRangerAdminPlugin.getFilterExpr(tableReq(bob, "default", "src", SELECT))
    assert(filterExpr.nonEmpty && filterExpr.get == "key<20")
  }

  test("get filter expr with a column-only grant") {
    val filterExpr = SparkRangerAdminPlugin.getFilterExpr(
      tableReq(columnOnlyRowFilterUser, "default", "src", SELECT))
    assert(filterExpr.nonEmpty && filterExpr.get == "key<20")
  }

  test("get filter expr when the table access is denied") {
    // the user can only read the table through a permanent view
    val req = tableReq(permViewOnlyUser, "default", "src", SELECT)
    assert(!SparkRangerAdminPlugin.isAccessAllowed(req))
    assert(SparkRangerAdminPlugin.getFilterExpr(req).contains("key<20"))
  }

  test("get mask expr when the table access is denied") {
    // the user can only read the table through a permanent view
    val maskedExpr = SparkRangerAdminPlugin.getMaskingExpr(
      AccessRequest(
        AccessResource(COLUMN, "default", "src", "value2"),
        ugiOf(permViewOnlyUser),
        OperationType.QUERY,
        SELECT))
    assert(maskedExpr.nonEmpty)
  }

  test("get filter expr and mask expr for a table owner") {
    val owner = Some(tableOwnerUser)
    val tableRequest = AccessRequest(
      AccessResource(TABLE, "default", "src", null, owner = owner),
      ugiOf(tableOwnerUser),
      OperationType.QUERY,
      SELECT)
    // the owner is allowed even though the row filter and data mask lookups
    // do not pass the owner attribute to Ranger
    SparkRangerAdminPlugin.verify(Seq(tableRequest))
    assert(SparkRangerAdminPlugin.getFilterExpr(
      tableReq(tableOwnerUser, "default", "src", SELECT)).contains("key<20"))

    val columnRequest = AccessRequest(
      AccessResource(COLUMN, "default", "src", "value2", owner = owner),
      ugiOf(tableOwnerUser),
      OperationType.QUERY,
      SELECT)
    SparkRangerAdminPlugin.verify(Seq(columnRequest))
    val columnLookupRequest = AccessRequest(
      AccessResource(COLUMN, "default", "src", "value2"),
      ugiOf(tableOwnerUser),
      OperationType.QUERY,
      SELECT)
    assert(SparkRangerAdminPlugin.getMaskingExpr(columnLookupRequest).nonEmpty)
  }

  test("get mask expr") {
    val maskedExpr = SparkRangerAdminPlugin.getMaskingExpr(
      AccessRequest(
        AccessResource(COLUMN, "default", "src", "value1"),
        ugiOf(bob),
        OperationType.QUERY,
        SELECT))
    assert(maskedExpr.nonEmpty && maskedExpr.get == "md5(cast(value1 as string))")

    val showFirst4Expr = SparkRangerAdminPlugin.getMaskingExpr(
      AccessRequest(
        AccessResource(COLUMN, "default", "src", "value3"),
        ugiOf(bob),
        OperationType.QUERY,
        SELECT))
    assert(showFirst4Expr.nonEmpty && showFirst4Expr.get.contains("regexp_replace"))
  }

  test("get mask exprs for multiple columns in a single call") {
    val req = AccessRequest(
      AccessResource.forColumns("default", "src", Seq("key", "value1", "value2", "value3")),
      ugiOf(bob),
      OperationType.QUERY,
      SELECT)
    val maskExprs = SparkRangerAdminPlugin.getMaskingExprs(req)
    assert(!maskExprs.contains("key"))
    assert(maskExprs("value1") === "md5(cast(value1 as string))")
    assert(maskExprs("value2").startsWith("regexp_replace("))
    assert(maskExprs("value3").contains("regexp_replace"))
  }

  test("verify a table in the empty namespace") {
    // e.g. jdbcns.root_tbl in a JDBCTableCatalog; the blank database matches
    // the wildcard policies as it did on master
    Seq(SELECT, CREATE, DROP).foreach { accessType =>
      SparkRangerAdminPlugin.verify(Seq(tableReq(admin, "", "root_tbl", accessType)))
      val e = intercept[AccessControlException] {
        SparkRangerAdminPlugin.verify(Seq(tableReq(someone, "", "root_tbl", accessType)))
      }
      assert(e.getMessage.contains(
        s"does not have [${accessType.toString.toLowerCase}] privilege on [root_tbl]"))
    }
    // SHOW TABLES filters out tables for which the user has no access
    assert(SparkRangerAdminPlugin.isAccessAllowed(tableReq(admin, "", "root_tbl", USE)))
    assert(!SparkRangerAdminPlugin.isAccessAllowed(tableReq(someone, "", "root_tbl", USE)))
  }

  test("access allowed for any access type") {
    assert(SparkRangerAdminPlugin.isAccessAllowed(
      tableReq(bob, "default_bob", "table_use1", USE)))
    assert(!SparkRangerAdminPlugin.isAccessAllowed(
      tableReq(someone, "default_bob", "table_use1", USE)))
  }

  test("verify allowed uri") {
    SparkRangerAdminPlugin.verify(Seq(uriReq(admin, "/tmp/data")))
  }

  test("allow an exact url path without a wildcard policy") {
    SparkRangerAdminPlugin.verify(Seq(uriReq(urlExactPathUser, "/tmp/exact")))
  }

  test("verify denied uri") {
    val e = intercept[AccessControlException] {
      SparkRangerAdminPlugin.verify(Seq(uriReq(someone, "/tmp/data")))
    }
    assert(e.getMessage.contains("does not have [read] privilege on [[/tmp/data, /tmp/data/]]"))
  }

  test("deny on one uri variant wins") {
    val e = intercept[AccessControlException] {
      SparkRangerAdminPlugin.verify(Seq(uriReq(urlDenyUser, "/data/secret")))
    }
    assert(e.getMessage.contains(
      "does not have [read] privilege on [[/data/secret, /data/secret/]]"))

    // the deny is not recursive, so a child path remains allowed
    SparkRangerAdminPlugin.verify(Seq(uriReq(urlDenyUser, "/data/secret/file")))
  }
}
