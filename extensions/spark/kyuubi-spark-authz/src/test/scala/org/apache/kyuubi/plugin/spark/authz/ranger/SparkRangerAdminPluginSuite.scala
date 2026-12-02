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

import java.net.URLClassLoader
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.Properties
import java.util.concurrent.ConcurrentLinkedQueue

import scala.collection.JavaConverters._

import org.apache.hadoop.security.UserGroupInformation
import org.apache.ranger.authz.api.RangerAuthorizer
import org.apache.ranger.authz.embedded.RangerEmbeddedAuthorizer
import org.apache.ranger.authz.model.{RangerAuthzRequest, RangerAuthzResult, RangerMultiAuthzRequest, RangerMultiAuthzResult, RangerResourcePermissions, RangerResourcePermissionsRequest}

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.plugin.spark.authz.{AccessControlException, ObjectType, OperationType}
import org.apache.kyuubi.plugin.spark.authz.RangerTestNamespace._
import org.apache.kyuubi.plugin.spark.authz.RangerTestUsers._
import org.apache.kyuubi.plugin.spark.authz.ranger.SparkRangerAdminPlugin._

/**
 * An authorizer that returns no result for any authorization request.
 */
class NoResultAuthorizer(properties: Properties) extends RangerAuthorizer(properties) {
  override def init(): Unit = ()
  override def close(): Unit = {}
  override def authorize(request: RangerAuthzRequest): RangerAuthzResult = null
  override def authorize(request: RangerMultiAuthzRequest): RangerMultiAuthzResult = null
  override def getResourcePermissions(
      request: RangerResourcePermissionsRequest): RangerResourcePermissions = null
}

/**
 * An authorizer that returns a non-null result without sub-resource results.
 */
class NoSubResourceResultAuthorizer(properties: Properties) extends RangerAuthorizer(properties) {
  override def init(): Unit = ()
  override def close(): Unit = {}
  override def authorize(request: RangerAuthzRequest): RangerAuthzResult =
    new RangerAuthzResult("request", RangerAuthzResult.AccessDecision.DENY)
  override def authorize(request: RangerMultiAuthzRequest): RangerMultiAuthzResult = null
  override def getResourcePermissions(
      request: RangerResourcePermissionsRequest): RangerResourcePermissions = null
}

/**
 * An authorizer that returns no result for a uri with a trailing slash, and allows
 * every other request.
 */
class TrailingSlashNoResultAuthorizer(properties: Properties)
  extends RangerAuthorizer(properties) {
  override def init(): Unit = ()
  override def close(): Unit = {}
  override def authorize(request: RangerAuthzRequest): RangerAuthzResult =
    if (request.getAccess.getResource.getName.endsWith("/")) {
      null
    } else {
      new RangerAuthzResult("request", RangerAuthzResult.AccessDecision.ALLOW)
    }
  override def authorize(request: RangerMultiAuthzRequest): RangerMultiAuthzResult = null
  override def getResourcePermissions(
      request: RangerResourcePermissionsRequest): RangerResourcePermissions = null
}

/**
 * An embedded authorizer wrapper that records every single-request authorization
 * call so tests can verify call batching and deduplication.
 */
/**
 * An authorizer that keeps the properties it is created with, to verify how the
 * plugin builds them from the Ranger configuration resources.
 */
object PropertiesCapturingAuthorizer {
  @volatile var properties: Properties = _
}

class PropertiesCapturingAuthorizer(properties: Properties)
  extends RangerAuthorizer(properties) {
  PropertiesCapturingAuthorizer.properties = properties
  override def init(): Unit = ()
  override def close(): Unit = {}
  override def authorize(request: RangerAuthzRequest): RangerAuthzResult = null
  override def authorize(request: RangerMultiAuthzRequest): RangerMultiAuthzResult = null
  override def getResourcePermissions(
      request: RangerResourcePermissionsRequest): RangerResourcePermissions = null
}

object RecordingEmbeddedAuthorizer {
  val requests = new ConcurrentLinkedQueue[RangerAuthzRequest]()
  val multiRequests = new ConcurrentLinkedQueue[RangerMultiAuthzRequest]()
}

class RecordingEmbeddedAuthorizer(properties: Properties) extends RangerAuthorizer(properties) {
  private val delegate = new RangerEmbeddedAuthorizer(properties)
  override def init(): Unit = delegate.init()
  override def close(): Unit = delegate.close()
  override def authorize(request: RangerAuthzRequest): RangerAuthzResult = {
    RecordingEmbeddedAuthorizer.requests.add(request)
    delegate.authorize(request)
  }
  override def authorize(request: RangerMultiAuthzRequest): RangerMultiAuthzResult = {
    RecordingEmbeddedAuthorizer.multiRequests.add(request)
    delegate.authorize(request)
  }
  override def getResourcePermissions(
      request: RangerResourcePermissionsRequest): RangerResourcePermissions =
    delegate.getResourcePermissions(request)
}

/**
 * An authorizer that omits the last requested sub-resource from the response,
 * to verify batched lookups fail closed on partial sub-resource results.
 */
class PartialSubResourceResultAuthorizer(properties: Properties)
  extends RangerAuthorizer(properties) {
  override def init(): Unit = ()
  override def close(): Unit = {}
  override def authorize(request: RangerAuthzRequest): RangerAuthzResult = {
    val permission = new RangerAuthzResult.PermissionResult("select")
    Option(request.getAccess.getResource.getSubResources).toSeq
      .flatMap(_.asScala)
      .dropRight(1)
      .foreach { name =>
        permission.addSubResourceResult(
          name,
          new RangerAuthzResult.ResultInfo(null, null, null, null))
      }
    val result = new RangerAuthzResult("request", RangerAuthzResult.AccessDecision.ALLOW)
    result.setPermissions(java.util.Collections.singletonMap("select", permission))
    result
  }
  override def authorize(request: RangerMultiAuthzRequest): RangerMultiAuthzResult = null
  override def getResourcePermissions(
      request: RangerResourcePermissionsRequest): RangerResourcePermissions = null
}

/**
 * Adds the given data mask to the permission result of every sub-resource in the
 * request, as the Ranger authorizer does for a column request.
 */
private object SubResourceMask {
  def add(
      request: RangerAuthzRequest,
      permission: RangerAuthzResult.PermissionResult,
      dataMask: RangerAuthzResult.DataMaskResult): Unit = {
    Option(request.getAccess.getResource.getSubResources).toSeq
      .flatMap(_.asScala)
      .foreach { name =>
        permission.addSubResourceResult(
          name,
          new RangerAuthzResult.ResultInfo(null, dataMask, null, null))
      }
  }
}

/**
 * An authorizer that returns a NOT_DETERMINED result with an unknown mask type
 * and no masked value, to verify that masking fails closed.
 */
class UnknownMaskAuthorizer(properties: Properties) extends RangerAuthorizer(properties) {
  override def init(): Unit = ()
  override def close(): Unit = {}
  override def authorize(request: RangerAuthzRequest): RangerAuthzResult = {
    val dataMask = new RangerAuthzResult.DataMaskResult()
    dataMask.setMaskType("MASK_WITHOUT_VALUE")
    val permission = new RangerAuthzResult.PermissionResult("select")
    SubResourceMask.add(request, permission, dataMask)
    val result = new RangerAuthzResult("request", RangerAuthzResult.AccessDecision.NOT_DETERMINED)
    result.setPermissions(java.util.Collections.singletonMap("select", permission))
    result
  }
  override def authorize(request: RangerMultiAuthzRequest): RangerMultiAuthzResult = null
  override def getResourcePermissions(
      request: RangerResourcePermissionsRequest): RangerResourcePermissions = null
}

/**
 * An authorizer that returns a MASK_NONE data mask, which must leave the column
 * unmasked.
 */
class MaskNoneAuthorizer(properties: Properties) extends RangerAuthorizer(properties) {
  override def init(): Unit = ()
  override def close(): Unit = {}
  override def authorize(request: RangerAuthzRequest): RangerAuthzResult = {
    val dataMask = new RangerAuthzResult.DataMaskResult()
    dataMask.setMaskType("MASK_NONE")
    val permission = new RangerAuthzResult.PermissionResult("select")
    SubResourceMask.add(request, permission, dataMask)
    val result = new RangerAuthzResult("request", RangerAuthzResult.AccessDecision.ALLOW)
    result.setPermissions(java.util.Collections.singletonMap("select", permission))
    result
  }
  override def authorize(request: RangerMultiAuthzRequest): RangerMultiAuthzResult = null
  override def getResourcePermissions(
      request: RangerResourcePermissionsRequest): RangerResourcePermissions = null
}

class SparkRangerAdminPluginSuite extends KyuubiFunSuite {

  private val RemoteAuthorizer = "org.apache.ranger.authz.remote.RangerRemoteAuthorizer"

  private def tableSelectRequest(user: String, database: String, table: String): AccessRequest =
    AccessRequest(
      AccessResource(ObjectType.TABLE, database, table, null),
      UserGroupInformation.createRemoteUser(user),
      OperationType.QUERY,
      AccessType.SELECT)

  /**
   * initializes the plugin with the given authorizer properties,
   * and restores the default authorizer after running the body
   */
  private def withAuthorizer(properties: Properties)(body: => Unit): Unit = {
    SparkRangerAdminPlugin.initialize()
    try {
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize(properties)
      body
    } finally {
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
    }
  }

  test("get filter expression") {
    val bob = UserGroupInformation.createRemoteUser("bob")
    val are = AccessResource(ObjectType.TABLE, defaultDb, "src", null)
    def buildAccessRequest(ugi: UserGroupInformation): AccessRequest = {
      AccessRequest(are, ugi, OperationType.QUERY, AccessType.SELECT)
    }
    val maybeString = getFilterExpr(buildAccessRequest(bob))
    assert(maybeString.get === "key<20")
    Seq(admin, alice).foreach { user =>
      val ugi = UserGroupInformation.createRemoteUser(user)
      val maybeString = getFilterExpr(buildAccessRequest(ugi))
      assert(maybeString.isEmpty)
    }
  }

  test("get data masker") {
    val bob = UserGroupInformation.createRemoteUser("bob")
    def buildAccessRequest(ugi: UserGroupInformation, column: String): AccessRequest = {
      val are = AccessResource(ObjectType.COLUMN, defaultDb, "src", column)
      AccessRequest(are, ugi, OperationType.QUERY, AccessType.SELECT)
    }
    assert(getMaskingExpr(buildAccessRequest(bob, "value1")).get === "md5(cast(value1 as string))")
    assert(getMaskingExpr(buildAccessRequest(bob, "value2")).get ===
      "regexp_replace(regexp_replace(regexp_replace(regexp_replace(value2, '[A-Z]', 'X')," +
      " '[a-z]', 'x'), '[0-9]', 'n'), '[^A-Za-z0-9]', 'U')")
    assert(getMaskingExpr(buildAccessRequest(bob, "value3")).get contains "regexp_replace")
    assert(getMaskingExpr(buildAccessRequest(bob, "value4")).get === "date_trunc('YEAR', value4)")
    assert(getMaskingExpr(buildAccessRequest(bob, "value5")).get ===
      "concat(regexp_replace(regexp_replace(regexp_replace(regexp_replace(" +
      "left(value5, length(value5) - 4), '[A-Z]', 'X'), '[a-z]', 'x')," +
      " '[0-9]', 'n'), '[^A-Za-z0-9]', 'U'), right(value5, 4))")

    Seq(admin, alice).foreach { user =>
      val ugi = UserGroupInformation.createRemoteUser(user)
      val maybeString = getMaskingExpr(buildAccessRequest(ugi, "value1"))
      assert(maybeString.isEmpty)
    }
  }

  test("get data maskers for multiple columns in a single authorizer call") {
    SparkRangerAdminPlugin.initialize()
    val props = new Properties
    SparkRangerAdminPlugin.config.iterator.asScala
      .filter(e => e.getKey.startsWith("ranger.") || e.getKey.startsWith("xasecure."))
      .foreach(e => props.put(e.getKey, e.getValue))
    props.setProperty("ranger.authorizer.impl.class", classOf[RecordingEmbeddedAuthorizer].getName)
    withAuthorizer(props) {
      RecordingEmbeddedAuthorizer.requests.clear()
      val req = AccessRequest(
        AccessResource.forColumns(
          defaultDb,
          "src",
          Seq("key", "value1", "value2", "value3", "value4", "value5")),
        UserGroupInformation.createRemoteUser(bob),
        OperationType.QUERY,
        AccessType.SELECT)
      val maskExprs = getMaskingExprs(req)
      assert(RecordingEmbeddedAuthorizer.requests.size() === 1)
      assert(!maskExprs.contains("key"))
      assert(maskExprs("value1") === "md5(cast(value1 as string))")
      assert(maskExprs("value2").startsWith("regexp_replace("))
      assert(maskExprs("value3").contains("regexp_replace"))
      assert(maskExprs("value4") === "date_trunc('YEAR', value4)")
      assert(maskExprs("value5").startsWith("concat("))
      // the single column lookup rejects a request for multiple columns
      intercept[AccessControlException](getMaskingExpr(req))
    }
  }

  test("check the requests of a listing in batched calls") {
    SparkRangerAdminPlugin.initialize()
    val props = new Properties
    SparkRangerAdminPlugin.config.iterator.asScala
      .filter(e => e.getKey.startsWith("ranger.") || e.getKey.startsWith("xasecure."))
      .foreach(e => props.put(e.getKey, e.getValue))
    props.setProperty("ranger.authorizer.impl.class", classOf[RecordingEmbeddedAuthorizer].getName)
    withAuthorizer(props) {
      val ugi = UserGroupInformation.createRemoteUser(bob)
      // more requests than a single call takes, alternating allowed and denied ones
      val requests = (0 until 1001).map { idx =>
        val database = if (idx % 2 == 0) defaultDb else "show_batch_denied_db"
        AccessRequest(
          AccessResource(ObjectType.TABLE, database, "src", null),
          ugi,
          OperationType.SHOWTABLES,
          AccessType.USE)
      }
      val expected = requests.map(request => isAccessAllowed(request))
      assert(expected.contains(true) && expected.contains(false))
      RecordingEmbeddedAuthorizer.requests.clear()
      RecordingEmbeddedAuthorizer.multiRequests.clear()
      assert(isAccessAllowed(requests) === expected)
      assert(RecordingEmbeddedAuthorizer.requests.isEmpty)
      assert(RecordingEmbeddedAuthorizer.multiRequests.size() === 2)
      assert(isAccessAllowed(Seq.empty[AccessRequest]).isEmpty)
    }
  }

  test("get row filter with a column-only grant") {
    val req = tableSelectRequest(columnOnlyRowFilterUser, defaultDb, "src")
    assert(getFilterExpr(req).contains("key<20"))
  }

  test("get row filter when the table access is denied") {
    // the user can only read the table through a permanent view
    val req = tableSelectRequest(permViewOnlyUser, defaultDb, "src")
    assert(!isAccessAllowed(req))
    assert(getFilterExpr(req).contains("key<20"))
  }

  test("get data masker when the table access is denied") {
    // the user can only read the table through a permanent view
    val req = AccessRequest(
      AccessResource(ObjectType.COLUMN, defaultDb, "src", "value2"),
      UserGroupInformation.createRemoteUser(permViewOnlyUser),
      OperationType.QUERY,
      AccessType.SELECT)
    assert(!isAccessAllowed(req))
    assert(getMaskingExpr(req).nonEmpty)
  }

  test("get row filter and data masker for a table owner") {
    val owner = Some(tableOwnerUser)
    val tableReq = AccessRequest(
      AccessResource(ObjectType.TABLE, defaultDb, "src", null, owner = owner),
      UserGroupInformation.createRemoteUser(tableOwnerUser),
      OperationType.QUERY,
      AccessType.SELECT)
    // the owner is allowed even though the row filter and data mask lookups
    // do not pass the owner attribute to Ranger
    verify(Seq(tableReq))
    assert(getFilterExpr(tableSelectRequest(tableOwnerUser, defaultDb, "src")).contains("key<20"))

    val columnReq = AccessRequest(
      AccessResource(ObjectType.COLUMN, defaultDb, "src", "value2", owner = owner),
      UserGroupInformation.createRemoteUser(tableOwnerUser),
      OperationType.QUERY,
      AccessType.SELECT)
    verify(Seq(columnReq))
    val columnLookupReq = AccessRequest(
      AccessResource(ObjectType.COLUMN, defaultDb, "src", "value2"),
      UserGroupInformation.createRemoteUser(tableOwnerUser),
      OperationType.QUERY,
      AccessType.SELECT)
    assert(getMaskingExpr(columnLookupReq).nonEmpty)
  }

  test("MASK_NONE leaves the column unmasked") {
    val properties = new Properties
    properties.setProperty("ranger.authorizer.impl.class", classOf[MaskNoneAuthorizer].getName)
    withAuthorizer(properties) {
      val req = AccessRequest(
        AccessResource(ObjectType.COLUMN, defaultDb, "src", "value1"),
        UserGroupInformation.createRemoteUser(bob),
        OperationType.QUERY,
        AccessType.SELECT)
      assert(getMaskingExpr(req).isEmpty)
    }
  }

  test("unknown mask type fails closed") {
    val properties = new Properties
    properties.setProperty("ranger.authorizer.impl.class", classOf[UnknownMaskAuthorizer].getName)
    withAuthorizer(properties) {
      val req = AccessRequest(
        AccessResource(ObjectType.COLUMN, defaultDb, "src", "value1"),
        UserGroupInformation.createRemoteUser(bob),
        OperationType.QUERY,
        AccessType.SELECT)
      assert(getMaskingExpr(req).contains("NULL"))
    }
  }

  test("fail fast when use.usergroups.from.userstore.enabled is set") {
    SparkRangerAdminPlugin.initialize()
    val config = SparkRangerAdminPlugin.config
    config.setBoolean("ranger.plugin.spark.use.usergroups.from.userstore.enabled", true)
    try {
      SparkRangerAdminPlugin.reset()
      val e = intercept[IllegalArgumentException] {
        SparkRangerAdminPlugin.initialize()
      }
      assert(e.getMessage.contains("use.usergroups.from.userstore.enabled"))
    } finally {
      config.unset("ranger.plugin.spark.use.usergroups.from.userstore.enabled")
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
    }
  }

  test("fail fast when the Ranger service name is missing") {
    SparkRangerAdminPlugin.initialize()
    val config = SparkRangerAdminPlugin.config
    val serviceName = config.get("ranger.plugin.spark.service.name")
    config.unset("ranger.plugin.spark.service.name")
    try {
      SparkRangerAdminPlugin.reset()
      val e = intercept[IllegalArgumentException] {
        SparkRangerAdminPlugin.initialize()
      }
      assert(e.getMessage ===
        "ranger.plugin.spark.service.name must be configured in ranger-spark-security.xml")
    } finally {
      config.set("ranger.plugin.spark.service.name", serviceName)
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
    }
  }

  test("expand references in the Ranger configuration resources") {
    SparkRangerAdminPlugin.initialize()
    val config = SparkRangerAdminPlugin.config
    val implClass = config.get("ranger.authorizer.impl.class")
    val testKeys = Seq("ranger.test.pdp.host", "ranger.authz.remote.pdp.url", "ranger.test.tmp.dir")
    config.set("ranger.authorizer.impl.class", classOf[PropertiesCapturingAuthorizer].getName)
    config.set("ranger.test.pdp.host", "pdp.example")
    config.set("ranger.authz.remote.pdp.url", "http://${ranger.test.pdp.host}:6500")
    // JVM system properties fill references, as in other Hadoop configuration files
    config.set("ranger.test.tmp.dir", "${java.io.tmpdir}/ranger")
    try {
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
      val props = PropertiesCapturingAuthorizer.properties
      assert(props.getProperty("ranger.authz.remote.pdp.url") === "http://pdp.example:6500")
      assert(props.getProperty("ranger.test.tmp.dir") ===
        System.getProperty("java.io.tmpdir") + "/ranger")
    } finally {
      testKeys.foreach(config.unset)
      config.set("ranger.authorizer.impl.class", implClass)
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
    }
  }

  test("send the cluster name and type of the plugin in the request context") {
    SparkRangerAdminPlugin.initialize()
    val config = SparkRangerAdminPlugin.config
    val props = new Properties
    config.iterator.asScala
      .filter(e => e.getKey.startsWith("ranger.") || e.getKey.startsWith("xasecure."))
      .foreach(e => props.put(e.getKey, e.getValue))
    props.setProperty("ranger.authorizer.impl.class", classOf[RecordingEmbeddedAuthorizer].getName)
    // the cluster type is read from the fallback key of the legacy plugin
    config.set("ranger.plugin.spark.access.cluster.name", "test_cluster")
    config.set("ranger.plugin.spark.ambari.cluster.type", "test_type")
    try {
      withAuthorizer(props) {
        RecordingEmbeddedAuthorizer.requests.clear()
        isAccessAllowed(tableSelectRequest(bob, defaultDb, "src"))
        val additionalInfo =
          RecordingEmbeddedAuthorizer.requests.asScala.head.getContext.getAdditionalInfo
        assert(additionalInfo.get("clusterName") === "test_cluster")
        assert(additionalInfo.get("clusterType") === "test_type")
      }
    } finally {
      config.unset("ranger.plugin.spark.access.cluster.name")
      config.unset("ranger.plugin.spark.ambari.cluster.type")
    }
  }

  test("check a whitespace-only database name") {
    SparkRangerAdminPlugin.initialize()
    val ugi = UserGroupInformation.createRemoteUser(bob)
    val database = AccessResource(ObjectType.DATABASE, " ", null, null)
    assert(!isAccessAllowed(
      AccessRequest(database, ugi, OperationType.SHOWDATABASES, AccessType.USE)))
    val table = AccessResource(ObjectType.TABLE, " ", "src", null)
    assert(getFilterExpr(AccessRequest(table, ugi, OperationType.QUERY, AccessType.SELECT)).isEmpty)
  }

  test("fail fast when ranger.plugin.tag.attr.additional.date.formats is set") {
    SparkRangerAdminPlugin.initialize()
    val config = SparkRangerAdminPlugin.config
    config.set("ranger.plugin.tag.attr.additional.date.formats", "dd.MM.yyyy")
    try {
      SparkRangerAdminPlugin.reset()
      val e = intercept[IllegalArgumentException] {
        SparkRangerAdminPlugin.initialize()
      }
      assert(e.getMessage.startsWith(
        "ranger.plugin.tag.attr.additional.date.formats is no longer supported"))
    } finally {
      config.unset("ranger.plugin.tag.attr.additional.date.formats")
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
    }
  }

  test("deny accesses when the authorizer returns no result") {
    val properties = new Properties
    properties.setProperty("ranger.authorizer.impl.class", classOf[NoResultAuthorizer].getName)
    withAuthorizer(properties) {
      val e = intercept[AccessControlException] {
        verify(Seq(tableSelectRequest(bob, defaultDb, "src")))
      }
      assert(e.getMessage.contains(s"Permission denied: user [$bob] does not have " +
        s"[select] privilege on [$defaultDb/src]"))
    }
  }

  test("deny accesses when the authorizer returns no result in single call") {
    val properties = new Properties
    properties.setProperty("ranger.authorizer.impl.class", classOf[NoResultAuthorizer].getName)
    withAuthorizer(properties) {
      // the single call mode is read from the Ranger configuration resources
      val config = SparkRangerAdminPlugin.config
      config.setBoolean("ranger.plugin.spark.authorize.in.single.call", true)
      try {
        val e = intercept[AccessControlException] {
          verify(Seq(
            tableSelectRequest(bob, defaultDb, "src"),
            tableSelectRequest(bob, defaultDb, "perm_view")))
        }
        assert(e.getMessage.contains(s"Permission denied: user [$bob] does not have " +
          s"[select] privilege on [$defaultDb/src,$defaultDb/perm_view]"))
      } finally {
        config.unset("ranger.plugin.spark.authorize.in.single.call")
      }
    }
  }

  test("deny row filter and data mask lookups without a result or sub-resource result") {
    Seq(classOf[NoResultAuthorizer], classOf[NoSubResourceResultAuthorizer]).foreach { cls =>
      val properties = new Properties
      properties.setProperty("ranger.authorizer.impl.class", cls.getName)
      withAuthorizer(properties) {
        val ugi = UserGroupInformation.createRemoteUser(bob)
        val column = AccessResource(ObjectType.COLUMN, defaultDb, "src", "value1")
        val e1 = intercept[AccessControlException] {
          getFilterExpr(tableSelectRequest(bob, defaultDb, "src"))
        }
        assert(e1.getMessage.contains(s"no authorization result for user [$bob], " +
          s"resource [$defaultDb/src]"))
        val e2 = intercept[AccessControlException] {
          getMaskingExpr(AccessRequest(column, ugi, OperationType.QUERY, AccessType.SELECT))
        }
        assert(e2.getMessage.contains(s"no authorization result for user [$bob], " +
          s"resource [$defaultDb/src/value1]"))
        val columns = AccessResource.forColumns(defaultDb, "src", Seq("value1", "value2"))
        val e3 = intercept[AccessControlException] {
          getMaskingExprs(AccessRequest(columns, ugi, OperationType.QUERY, AccessType.SELECT))
        }
        assert(e3.getMessage.contains(s"no authorization result for user [$bob]"))
      }
    }

    val partialProps = new Properties
    partialProps.setProperty(
      "ranger.authorizer.impl.class",
      classOf[PartialSubResourceResultAuthorizer].getName)
    withAuthorizer(partialProps) {
      val ugi = UserGroupInformation.createRemoteUser(bob)
      val columns = AccessResource.forColumns(defaultDb, "src", Seq("value1", "value2"))
      val e = intercept[AccessControlException] {
        getMaskingExprs(AccessRequest(columns, ugi, OperationType.QUERY, AccessType.SELECT))
      }
      assert(e.getMessage.contains(s"no authorization result for user [$bob]"))
    }
  }

  test("Ranger configuration resources are read from the plugin class loader") {
    SparkRangerAdminPlugin.initialize()
    val config = SparkRangerAdminPlugin.config
    assert(config.get("xasecure.policymgr.clientssl.truststore") === "/tmp/test-truststore.jks")
    // ranger-spark-policymgr-ssl.xml takes precedence over ranger-spark-security.xml
    assert(config.get("ranger.plugin.spark.test.config.source") ===
      "ranger-spark-policymgr-ssl.xml")
    // and the resources of the service take precedence over the ones of the service type,
    // except for the service name that selects them
    assert(config.get("ranger.plugin.spark.test.service.config.source") ===
      "ranger-spark-hive_jenkins-security.xml")
    assert(config.get("ranger.plugin.spark.service.name") === "hive_jenkins")

    // a resource on the thread context class loader, e.g. in a user jar, is not read
    val userConfDir = Files.createTempDirectory("ranger-user-conf-")
    val userAuditXml = userConfDir.resolve("ranger-spark-audit.xml")
    Files.write(
      userAuditXml,
      ("""<configuration>
         |  <property>
         |    <name>ranger.authz.remote.pdp.url</name>
         |    <value>http://localhost:1</value>
         |  </property>
         |</configuration>""".stripMargin).getBytes(StandardCharsets.UTF_8))
    val originalCl = Thread.currentThread().getContextClassLoader
    val userCl = new URLClassLoader(Array(userConfDir.toUri.toURL), originalCl)
    try {
      Thread.currentThread().setContextClassLoader(userCl)
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.config = null
      SparkRangerAdminPlugin.initialize()
      assert(SparkRangerAdminPlugin.config.get("ranger.authz.remote.pdp.url") === null)
    } finally {
      Thread.currentThread().setContextClassLoader(originalCl)
      userCl.close()
      Files.deleteIfExists(userAuditXml)
      Files.deleteIfExists(userConfDir)
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.config = null
      SparkRangerAdminPlugin.initialize()
    }
  }

  test("read Ranger configuration resources from the working directory") {
    // ranger-spark-audit.xml is not on the class path of the tests
    val auditXml = Paths.get("ranger-spark-audit.xml")
    assert(!Files.exists(auditXml))
    Files.write(
      auditXml,
      ("""<configuration>
         |  <property>
         |    <name>ranger.plugin.spark.test.working.dir</name>
         |    <value>true</value>
         |  </property>
         |</configuration>""".stripMargin).getBytes(StandardCharsets.UTF_8))
    try {
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.config = null
      SparkRangerAdminPlugin.initialize()
      assert(SparkRangerAdminPlugin.config.get("ranger.plugin.spark.test.working.dir") === "true")
    } finally {
      Files.deleteIfExists(auditXml)
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.config = null
      SparkRangerAdminPlugin.initialize()
    }
  }

  test("deny a uri access when a uri variant has no result") {
    val properties = new Properties
    properties.setProperty(
      "ranger.authorizer.impl.class",
      classOf[TrailingSlashNoResultAuthorizer].getName)
    withAuthorizer(properties) {
      val req = AccessRequest(
        AccessResource(ObjectType.URI, "/tmp/data", null, null),
        UserGroupInformation.createRemoteUser(bob),
        OperationType.QUERY,
        AccessType.READ)
      val e = intercept[AccessControlException](verify(Seq(req)))
      assert(e.getMessage.contains(s"Permission denied: user [$bob] does not have " +
        "[read] privilege on [[/tmp/data, /tmp/data/]]"))
      assert(!isAccessAllowed(req))
    }
  }

  test("Ranger configuration is not read from Hadoop default resources") {
    SparkRangerAdminPlugin.initialize()
    // defined in core-default.xml
    assert(SparkRangerAdminPlugin.config.get("fs.defaultFS") === null)
  }

  test("Ranger configuration is not read from system properties") {
    System.setProperty("ranger.authorizer.impl.class", RemoteAuthorizer)
    // an unreachable Ranger PDP server, to detect an unwanted switch to the remote
    // authorizer by a failed access check
    System.setProperty("ranger.authz.remote.pdp.url", "http://localhost:1")
    try {
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
      // the embedded authorizer pinned in the configuration resources is used,
      // so the access is evaluated against the local policies
      assert(isAccessAllowed(tableSelectRequest(admin, defaultDb, "src")))
    } finally {
      System.clearProperty("ranger.authorizer.impl.class")
      System.clearProperty("ranger.authz.remote.pdp.url")
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
    }
  }

  test("the Ranger PDP remote authorizer is the default") {
    SparkRangerAdminPlugin.initialize()
    val config = SparkRangerAdminPlugin.config
    val originalImplClass = config.get("ranger.authorizer.impl.class")
    val originalPdpUrl = config.get("ranger.authz.remote.pdp.url")
    config.unset("ranger.authorizer.impl.class")
    config.set("ranger.authz.remote.pdp.url", "http://localhost:1")
    try {
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
      assert(SparkRangerAdminPlugin.authorizerClassName === RemoteAuthorizer)
    } finally {
      config.set("ranger.authorizer.impl.class", originalImplClass)
      if (originalPdpUrl == null) {
        config.unset("ranger.authz.remote.pdp.url")
      } else {
        config.set("ranger.authz.remote.pdp.url", originalPdpUrl)
      }
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
    }
  }

  test("fail to initialize when the Ranger PDP url is missing for the remote authorizer") {
    SparkRangerAdminPlugin.initialize()
    val config = SparkRangerAdminPlugin.config
    val originalImplClass = config.get("ranger.authorizer.impl.class")
    config.set("ranger.authorizer.impl.class", RemoteAuthorizer)
    try {
      SparkRangerAdminPlugin.reset()
      val e = intercept[IllegalArgumentException] {
        SparkRangerAdminPlugin.initialize()
      }
      assert(e.getMessage.contains("ranger.authz.remote.pdp.url"))
    } finally {
      config.set("ranger.authorizer.impl.class", originalImplClass)
      SparkRangerAdminPlugin.reset()
      SparkRangerAdminPlugin.initialize()
    }
  }
}
