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

import java.io.File
import java.util.Properties

import scala.collection.JavaConverters._
import scala.collection.mutable.{ArrayBuffer, LinkedHashMap}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.util.ShutdownHookManager
import org.apache.ranger.authz.api.{RangerAuthorizer, RangerAuthorizerFactory}
import org.apache.ranger.authz.model._
import org.apache.ranger.authz.model.RangerAccessContext.{CONTEXT_INFO_CLUSTER_NAME, CONTEXT_INFO_CLUSTER_TYPE}
import org.apache.ranger.authz.model.RangerAuthzResult.AccessDecision
import org.apache.ranger.authz.remote.RangerRemoteAuthorizer
import org.slf4j.LoggerFactory

import org.apache.kyuubi.plugin.spark.authz.AccessControlException
import org.apache.kyuubi.plugin.spark.authz.ObjectType
import org.apache.kyuubi.plugin.spark.authz.ranger.AccessType._

/**
 * The entry point of Ranger authorization for Spark SQL, which delegates
 * authorization requests to a Ranger authorizer:
 * <ul>
 *   <li>org.apache.ranger.authz.remote.RangerRemoteAuthorizer (default):
 *       sends requests to a Ranger PDP server via REST APIs, with a thin client
 *       that does not download policies to the client side.</li>
 *   <li>org.apache.ranger.authz.embedded.RangerEmbeddedAuthorizer:
 *       evaluates requests locally against the policies pulled from
 *       the Ranger admin server, as the previous Ranger plugin did.</li>
 * </ul>
 *
 * The authorizer implementation is selected by `ranger.authorizer.impl.class`.
 */
object SparkRangerAdminPlugin {
  final private val LOG = LoggerFactory.getLogger(getClass)

  /**
   * The service type of the Spark SQL service definition registered in
   * Ranger admin.
   */
  final val SERVICE_TYPE: String = "spark"

  final private val APP_TYPE: String = "sparkSql"

  final private val KEY_IMPL_CLASS = "ranger.authorizer.impl.class"
  final private val KEY_PDP_URL = "ranger.authz.remote.pdp.url"
  final private val KEY_SERVICE_NAME = s"ranger.plugin.$SERVICE_TYPE.service.name"
  final private val KEY_CLUSTER_NAME = s"ranger.plugin.$SERVICE_TYPE.access.cluster.name"
  final private val KEY_AMBARI_CLUSTER_NAME = s"ranger.plugin.$SERVICE_TYPE.ambari.cluster.name"
  final private val KEY_CLUSTER_TYPE = s"ranger.plugin.$SERVICE_TYPE.access.cluster.type"
  final private val KEY_AMBARI_CLUSTER_TYPE = s"ranger.plugin.$SERVICE_TYPE.ambari.cluster.type"
  final private val KEY_AUTHORIZE_IN_SINGLE_CALL =
    s"ranger.plugin.$SERVICE_TYPE.authorize.in.single.call"
  final private val KEY_USE_USERGROUPS_FROM_USERSTORE =
    s"ranger.plugin.$SERVICE_TYPE.use.usergroups.from.userstore.enabled"
  final private val KEY_TAG_ATTR_DATE_FORMATS = "ranger.plugin.tag.attr.additional.date.formats"

  final private val REMOTE_AUTHORIZER_CLASS: String = classOf[RangerRemoteAuthorizer].getName

  final private val CONFIG_PREFIXES = Seq("ranger.", "xasecure.")

  // a resource overrides the ones before it, in the order of the legacy plugin
  final private val CONFIG_RESOURCE_SUFFIXES =
    Seq("audit.xml", "security.xml", "policymgr-ssl.xml")

  private def configResources(prefix: String): Seq[String] =
    CONFIG_RESOURCE_SUFFIXES.map(suffix => s"$prefix-$suffix")

  @volatile private var authorizer: RangerAuthorizer = null

  /**
   * The Ranger configurations loaded from the Hadoop configuration resources,
   * e.g. ranger-spark-security.xml.
   */
  @volatile private[ranger] var config: Configuration = null

  /**
   * For a Spark SQL query, it may contain 0 or more privilege objects to verify, e.g. a typical
   * JOIN operator may have two tables and their columns to verify.
   *
   * This configuration controls whether to verify the privilege objects in single call or
   * to verify them one by one.
   */
  def authorizeInSingleCall: Boolean =
    ensureConfig().getBoolean(KEY_AUTHORIZE_IN_SINGLE_CALL, false)

  def getServiceType: String = SERVICE_TYPE

  private def serviceName: String = ensureConfig().get(KEY_SERVICE_NAME)

  /**
   * authorizer initialization
   * with cleanup shutdown hook registered
   */
  def initialize(): Unit = {
    ensureConfig()
    validateUnsupportedConfig()
    val props = new Properties
    config.iterator.asScala
      .filter(entry => CONFIG_PREFIXES.exists(entry.getKey.startsWith))
      // the iterator returns raw values, so get them again to expand references
      .foreach(entry => props.put(entry.getKey, config.get(entry.getKey)))
    // The Ranger authorizer factory defaults to the embedded authorizer, but the
    // plugin default is the Ranger PDP remote authorizer. Set it explicitly when
    // the configuration does not select an implementation.
    if (!props.containsKey(KEY_IMPL_CLASS)) {
      props.put(KEY_IMPL_CLASS, REMOTE_AUTHORIZER_CLASS)
    }
    validateRequiredConfig(props)
    initialize(props)
  }

  /**
   * Fails fast for configuration that the Ranger 2.9 authorization API no longer
   * supports, instead of silently ignoring it.
   */
  private def validateUnsupportedConfig(): Unit = {
    if (config.getBoolean(KEY_USE_USERGROUPS_FROM_USERSTORE, false)) {
      throw new IllegalArgumentException(
        s"$KEY_USE_USERGROUPS_FROM_USERSTORE is no longer supported. " +
          "Set ranger.authz.default.use.rangerGroups=true and " +
          "ranger.authz.default.use.only.rangerGroups=true on the Ranger PDP server in " +
          "Ranger PDP mode, or in ranger-spark-security.xml in embedded mode.")
    }
    // The Ranger 2.9 authorization API does not forward this setting to the policy engine,
    // in either mode, which then treats a tag attribute date in another format as expired.
    if (Option(config.get(KEY_TAG_ATTR_DATE_FORMATS)).exists(_.trim.nonEmpty)) {
      throw new IllegalArgumentException(
        s"$KEY_TAG_ATTR_DATE_FORMATS is no longer supported, as the Ranger 2.9 authorization " +
          "API ignores it. Tag attribute dates must use the yyyy/MM/dd or the Atlas " +
          "yyyy-MM-dd'T'HH:mm:ss.SSS'Z' format, otherwise Ranger treats them as expired.")
    }
  }

  /**
   * Fails fast when the Ranger configuration resources lack a configuration the
   * authorizer needs: the Ranger service name, and the Ranger PDP server address for
   * the Ranger PDP mode, which is the default authorizer implementation.
   */
  private def validateRequiredConfig(props: Properties): Unit = {
    if (Option(props.getProperty(KEY_SERVICE_NAME)).forall(_.trim.isEmpty)) {
      throw new IllegalArgumentException(
        s"$KEY_SERVICE_NAME must be configured in ranger-$SERVICE_TYPE-security.xml")
    }
    val implClass = props.getProperty(KEY_IMPL_CLASS, REMOTE_AUTHORIZER_CLASS)
    if (implClass == REMOTE_AUTHORIZER_CLASS && props.getProperty(KEY_PDP_URL) == null) {
      throw new IllegalArgumentException(
        s"$KEY_PDP_URL must be configured in ranger-$SERVICE_TYPE-security.xml")
    }
  }

  private def ensureConfig(): Configuration = {
    if (config == null) {
      synchronized {
        if (config == null) {
          // Hadoop default resources, e.g. core-site.xml, are not loaded, so that only the
          // Ranger configuration resources configure the authorizer.
          val newConfig = new Configuration(false)
          configResources(s"ranger-$SERVICE_TYPE").foreach(addResourceIfReadable(newConfig, _))
          // the resources of the service, e.g. ranger-spark-<service>-security.xml, override
          // the ones of the service type, but not the service name that selects them, as in
          // the legacy plugin
          Option(newConfig.get(KEY_SERVICE_NAME)).filter(_.nonEmpty).foreach { service =>
            configResources(s"ranger-$SERVICE_TYPE-$service")
              .foreach(addResourceIfReadable(newConfig, _))
            newConfig.set(KEY_SERVICE_NAME, service)
          }
          config = newConfig
        }
      }
    }
    config
  }

  private def addResourceIfReadable(conf: Configuration, resource: String): Unit = {
    // Look up with the class loader of the plugin, not the thread context class loader,
    // which also contains user jars (e.g. spark.jars in client mode) that could provide
    // the resource, and then in the working directory, as the legacy plugin did.
    Option(getClass.getClassLoader.getResource(resource))
      .orElse(Some(new File(resource)).filter(_.isFile).map(_.toURI.toURL))
      .foreach(url => conf.addResource(url))
  }

  private[ranger] def initialize(props: Properties): Unit = synchronized {
    if (authorizer == null) {
      props.put("ranger.authz.app.type", APP_TYPE)
      val newAuthorizer = RangerAuthorizerFactory.createAuthorizer(props)
      newAuthorizer.init()
      registerCleanupShutdownHook(newAuthorizer)
      authorizer = newAuthorizer
      LOG.info(
        s"initialized ranger authorizer, service: $serviceName, " +
          s"impl: ${newAuthorizer.getClass.getName}")
    }
  }

  private[ranger] def authorizerClassName: String =
    if (authorizer == null) null else authorizer.getClass.getName

  /**
   * Reset the authorizer to the uninitialized state, so that the next
   * [[initialize]] call re-creates it. Intended for tests only.
   */
  private[ranger] def reset(): Unit = synchronized {
    if (authorizer != null) {
      try authorizer.close()
      catch {
        case e: Exception => LOG.warn("failed to close ranger authorizer", e)
      }
      authorizer = null
    }
  }

  private def registerCleanupShutdownHook(authorizer: RangerAuthorizer): Unit = {
    ShutdownHookManager.get().addShutdownHook(
      () => {
        if (authorizer != null) {
          LOG.info(s"clean up ranger authorizer, impl: ${authorizer.getClass.getName}")
          try authorizer.close()
          catch {
            case e: Exception => LOG.warn("failed to close ranger authorizer", e)
          }
        }
      },
      Integer.MAX_VALUE)
  }

  private def checkInitialized(): RangerAuthorizer = {
    if (authorizer == null) {
      initialize()
    }
    authorizer
  }

  private def userInfo(req: AccessRequest): RangerUserInfo =
    new RangerUserInfo(req.user, null, req.userGroups.asJava, null)

  private def permissionOf(accessType: AccessType): String = accessType match {
    // the Ranger any-access marker (RangerPolicyEngine.ANY_ACCESS) allows any access
    // type matched by policies, e.g. for SHOW commands
    case USE => "_any"
    case _ => accessType.toString.toLowerCase
  }

  private def firstNonEmptyConfig(keys: String*): Option[String] =
    keys.iterator.map(key => ensureConfig().get(key)).find(value => value != null && value.nonEmpty)

  private def context(): RangerAccessContext = {
    val additionalInfo = new java.util.HashMap[String, AnyRef]
    // Send the cluster name and type of the plugin, read with the fallbacks of the legacy
    // plugin, so that a shared Ranger PDP server does not evaluate its own instead.
    firstNonEmptyConfig(KEY_CLUSTER_NAME, KEY_AMBARI_CLUSTER_NAME)
      .foreach(additionalInfo.put(CONTEXT_INFO_CLUSTER_NAME, _))
    firstNonEmptyConfig(KEY_CLUSTER_TYPE, KEY_AMBARI_CLUSTER_TYPE)
      .foreach(additionalInfo.put(CONTEXT_INFO_CLUSTER_TYPE, _))
    // The Ranger PDP server shares one plugin per service among its clients, created with
    // the service type of the first request, so leave the type to the server, which reads
    // it from ranger.authz.service.<service>.servicetype. The embedded authorizer reads the
    // ranger.plugin.spark.* settings for the service type.
    val serviceType = authorizer match {
      case _: RangerRemoteAuthorizer => null
      case _ => SERVICE_TYPE
    }
    val ctx = new RangerAccessContext(serviceType, serviceName)
    ctx.setAccessTime(System.currentTimeMillis)
    ctx.setAdditionalInfo(additionalInfo)
    ctx
  }

  private def toAuthzRequest(
      req: AccessRequest,
      resourceInfo: RangerResourceInfo): RangerAuthzRequest = {
    val access = new RangerAccessInfo(
      resourceInfo,
      req.opType.toString,
      java.util.Collections.singleton(permissionOf(req.accessType)))
    new RangerAuthzRequest(userInfo(req), access, context())
  }

  private def toAuthzRequest(req: AccessRequest): RangerAuthzRequest =
    toAuthzRequest(req, req.resource.toResourceInfos.head)

  private def authorizeVariants(
      authorizer: RangerAuthorizer,
      req: AccessRequest): Option[RangerAuthzResult] = {
    val variantResults = req.resource.toResourceInfos.map { resourceInfo =>
      Option(authorizer.authorize(toAuthzRequest(req, resourceInfo)))
    }
    if (variantResults.exists(_.isEmpty)) {
      // a variant without result may be denied by a policy, so it cannot be
      // overridden by an ALLOW of another variant
      None
    } else {
      variantResults.find(_.exists(isDeniedByPolicy))
        .orElse(variantResults.find(_.exists(_.getDecision == AccessDecision.ALLOW)))
        .getOrElse(variantResults.head)
    }
  }

  /**
   * batch verifying RangerAccessRequests
   * and throws exception with all disallowed privileges
   * for accessType and resources
   */
  def verify(requests: Seq[AccessRequest]): Unit = {
    if (requests.nonEmpty) {
      val authorizer = checkInitialized()
      val user = userInfo(requests.head)
      val ctx = context()
      // a uri resource has two variants, the exact path and the path with a trailing
      // slash, which are authorized as alternatives by separate requests; the single
      // call authorizes a fixed set of accesses conjunctively, so it is used only when
      // the requests contain no uri resource
      val hasUri = requests.exists(_.resource.objectType == ObjectType.URI)
      val results = if (authorizeInSingleCall && !hasUri) {
        val accesses = requests.map(toAuthzRequest(_).getAccess).asJava
        (for {
          multiResult <-
            Option(authorizer.authorize(new RangerMultiAuthzRequest(user, accesses, ctx)))
          accessResults <- Option(multiResult.getAccesses)
        } yield accessResults.asScala.map(Option(_)).toSeq).getOrElse(Seq.empty)
      } else {
        requests.map(authorizeVariants(authorizer, _))
      }

      // a missing result means the authorizer could not evaluate the request,
      // which is denied instead of skipped
      val indices = results.padTo(requests.length, None).zipWithIndex.collect {
        case (result, idx) if result.forall(_.getDecision != AccessDecision.ALLOW) => idx
      }
      if (indices.nonEmpty) {
        val accessTypeToResource =
          indices.foldLeft(LinkedHashMap.empty[String, ArrayBuffer[String]])((m, idx) => {
            val req = requests(idx)
            val accessType = permissionOf(req.accessType)
            val resource = req.resource.getAsString
            m.getOrElseUpdate(accessType, ArrayBuffer.empty[String])
              .append(resource)
            m
          })
        val errorMsg = accessTypeToResource
          .map { case (accessType, resources) =>
            s"[$accessType] ${resources.mkString("privilege on [", ",", "]")}"
          }.mkString(", ")
        throw new AccessControlException(
          s"Permission denied: user [${requests.head.user}] does not have $errorMsg")
      }
    }
  }

  /**
   * A missing result means the authorizer could not evaluate the request, which must not
   * be treated as allowed or as having no row filter or data mask.
   */
  private def noResult(req: AccessRequest): AccessControlException =
    new AccessControlException(
      s"Permission denied: no authorization result for user [${req.user}], " +
        s"resource [${req.resource.getAsString}]")

  /**
   * An unmatched request is reported as DENY with policy id -1 by Ranger, while a
   * policy that explicitly denies the request has a real policy id. Only the latter
   * must override an ALLOW from another uri variant.
   */
  private def isDeniedByPolicy(result: RangerAuthzResult): Boolean = {
    result.getDecision == AccessDecision.DENY &&
    Option(result.getPermissions).toSeq
      .flatMap(_.values().asScala)
      .exists { permission =>
        Option(permission.getAccess)
          .flatMap(access => Option(access.getPolicy))
          .exists(policy => policy.getId != null && policy.getId.longValue() != -1L)
      }
  }

  private def authorizeSubResources(
      req: AccessRequest,
      parentResource: String,
      subResources: Seq[String],
      accessType: AccessType): Map[String, RangerAuthzResult.ResultInfo] = {
    val attributes = Option(req.resource.getOwnerUser)
      .map(owner => java.util.Collections.singletonMap("OWNER", owner: AnyRef))
      .orNull
    val subResourceSet = new java.util.LinkedHashSet[String](subResources.size)
    subResources.foreach(subResourceSet.add)
    val resourceInfo = new RangerResourceInfo(
      parentResource,
      subResourceSet,
      null,
      attributes)
    val permission = permissionOf(accessType)
    val access = new RangerAccessInfo(
      resourceInfo,
      req.opType.toString,
      java.util.Collections.singleton(permission))
    val permResult = Option(
      checkInitialized().authorize(new RangerAuthzRequest(userInfo(req), access, context())))
      .flatMap(result => Option(result.getPermissions))
      .flatMap(permissions => Option(permissions.get(permission)))
      .getOrElse(throw noResult(req))
    subResources.map { subResource =>
      val resultInfo = Option(permResult.getSubResourceResult(subResource))
        .getOrElse(throw noResult(req))
      subResource -> resultInfo
    }.toMap
  }

  def getFilterExpr(req: AccessRequest): Option[String] = {
    // Ranger clears the row filter from the top-level result when the access is
    // denied, even if the result still carries the row filter of a sub-resource.
    // The table is therefore authorized as a sub-resource of its database, which
    // keeps the row filter for a user who can only read the table through a view
    // or as its owner. The select permission is used because Ranger authorizes
    // row filter policies for select, not for the any-access marker.
    val (parentResource, tableSubResource) = req.resource.rowFilterResource
    val result = authorizeSubResources(req, parentResource, Seq(tableSubResource), SELECT)(
      tableSubResource)
    Option(result.getRowFilter)
      .map(_.getFilterExpr)
      .filter(filterExpr => filterExpr != null && filterExpr.nonEmpty)
  }

  def getMaskingExpr(req: AccessRequest): Option[String] = req.resource.getColumns match {
    case Seq(column) => getMaskingExprs(req).get(column)
    case _ =>
      throw new AccessControlException(
        s"Access denied: invalid [${req.resource.objectType}] resource for a data mask")
  }

  /**
   * Returns data masking expressions keyed by column name for all columns in the
   * request, evaluated in a single authorizer call via column sub-resources.
   */
  def getMaskingExprs(req: AccessRequest): Map[String, String] = {
    // As for the row filter, the data mask is cleared from the top-level result
    // when the access is denied, so the columns are authorized as sub-resources
    // of their table to keep the masks for view-only users and table owners.
    val (parentResource, columnSubResources) = req.resource.dataMaskResources
    val results = authorizeSubResources(
      req,
      parentResource,
      columnSubResources.map(_._2),
      SELECT)
    columnSubResources.flatMap { case (col, subResource) =>
      toMaskingExpr(col, results(subResource)).map(col -> _)
    }.toMap
  }

  private def toMaskingExpr(
      col: String,
      result: RangerAuthzResult.ResultInfo): Option[String] = {
    Option(result.getDataMask)
      .filter(dm => dm.getMaskType != null && !"MASK_NONE".equalsIgnoreCase(dm.getMaskType))
      .map { dm =>
        val maskType = dm.getMaskType
        if ("MASK_NULL".equalsIgnoreCase(maskType)) {
          "NULL"
        } else if ("CUSTOM".equalsIgnoreCase(maskType)) {
          val maskVal = dm.getMaskedValue
          if (maskVal == null) {
            "NULL"
          } else {
            s"${maskVal.replace("{col}", col)}"
          }
        } else {
          maskType match {
            case "MASK" => regexp_replace(col)
            case "MASK_SHOW_FIRST_4" =>
              regexp_replace(col, hasLen = true)
            case "MASK_SHOW_LAST_4" =>
              val left = regexp_replace(s"left($col, length($col) - 4)")
              s"concat($left, right($col, 4))"
            case "MASK_HASH" => s"md5(cast($col as string))"
            case "MASK_DATE_SHOW_YEAR" => s"date_trunc('YEAR', $col)"
            case _ => Option(dm.getMaskedValue)
                .filter(_.nonEmpty)
                .map(maskedValue => s"${maskedValue.replace("{col}", col)}")
                .getOrElse("NULL")
          }
        }
      }
      .filter(_ != null)
  }

  private def regexp_replace(expr: String, hasLen: Boolean = false): String = {
    val pos = if (hasLen) ", 5" else ""
    val upper = s"regexp_replace($expr, '[A-Z]', 'X'$pos)"
    val lower = s"regexp_replace($upper, '[a-z]', 'x'$pos)"
    val digits = s"regexp_replace($lower, '[0-9]', 'n'$pos)"
    val other = s"regexp_replace($digits, '[^A-Za-z0-9]', 'U'$pos)"
    other
  }

  /**
   * verifying whether the user has any access to the resource,
   * used for filtering outputs of SHOW commands
   */
  def isAccessAllowed(req: AccessRequest): Boolean = {
    authorizeVariants(checkInitialized(), req)
      .exists(_.getDecision == AccessDecision.ALLOW)
  }

  /**
   * The maximum number of accesses in a single call of [[isAccessAllowed(Seq)]], which
   * bounds the size of a request to the Ranger PDP server.
   */
  final private val MAX_ACCESSES_PER_CALL = 1000

  /**
   * verifying whether the user has any access to each resource, used for filtering the
   * outputs of SHOW commands. The requests are authorized in single calls instead of one
   * by one, so that a listing does not make a call per object in Ranger PDP mode. The
   * requests must be for the same user and must not be uri requests, whose two variants
   * are authorized as alternatives.
   */
  def isAccessAllowed(requests: Seq[AccessRequest]): Seq[Boolean] = {
    require(
      !requests.exists(_.resource.objectType == ObjectType.URI),
      "uri requests are not supported")
    if (requests.isEmpty) {
      return Seq.empty
    }
    val authorizer = checkInitialized()
    val user = userInfo(requests.head)
    val ctx = context()
    requests.grouped(MAX_ACCESSES_PER_CALL).flatMap { batch =>
      val accesses = batch.map(toAuthzRequest(_).getAccess).asJava
      val results = Option(authorizer.authorize(new RangerMultiAuthzRequest(user, accesses, ctx)))
        .flatMap(multiResult => Option(multiResult.getAccesses))
        .map(_.asScala.toIndexedSeq)
        .getOrElse(IndexedSeq.empty)
      // a missing result means the authorizer could not evaluate the request, which is
      // denied instead of skipped
      batch.indices.map { idx =>
        results.lift(idx).exists(result =>
          result != null && result.getDecision == AccessDecision.ALLOW)
      }
    }.toIndexedSeq
  }
}
