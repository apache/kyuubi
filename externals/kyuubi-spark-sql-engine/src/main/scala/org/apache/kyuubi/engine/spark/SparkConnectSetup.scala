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

package org.apache.kyuubi.engine.spark

import java.nio.charset.StandardCharsets.UTF_8

import scala.util.control.NonFatal

import org.apache.spark.SparkConf

import org.apache.kyuubi.{KyuubiException, Logging}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.ha.HighAvailabilityConf.{HA_ENGINE_REF_ID, HA_NAMESPACE}
import org.apache.kyuubi.ha.client.DiscoveryPaths
import org.apache.kyuubi.util.JavaUtils
import org.apache.kyuubi.util.reflect.{DynFields, ReflectUtils}

/**
 * Starts Spark Connect in the driver of the gRPC engine and reads back where it listens.
 *
 * Spark Connect is started by Spark itself, through its driver plugin, from the Spark configs
 * written here before the `SparkContext` is created. The Connect classes are only reached by
 * reflection, so the engine neither needs them to compile nor depends on the way a Spark
 * version exposes them.
 */
object SparkConnectSetup extends Logging {

  final val PLUGINS_KEY = "spark.plugins"
  final val BINDING_PORT_KEY = "spark.connect.grpc.binding.port"
  final val AUTHENTICATE_TOKEN_KEY = "spark.connect.authenticate.token"
  final val AUTHENTICATE_TOKEN_ENV = "SPARK_CONNECT_AUTHENTICATE_TOKEN"
  // Who may read the token node, the identities of the servers, set by the server that launches
  // the engine. Mirrors GrpcEngineToken of the server, which the engine does not depend on.
  final val TOKEN_READERS_KEY = "spark.kyuubi.grpc.token.readers"

  final val CONNECT_PLUGIN_CLASS = "org.apache.spark.sql.connect.SparkConnectPlugin"
  final val CONNECT_SERVICE_CLASS = "org.apache.spark.sql.connect.service.SparkConnectService$"
  // Only the Spark versions that can check the token of a call ship this interceptor
  final val TOKEN_INTERCEPTOR_CLASS =
    "org.apache.spark.sql.connect.service.PreSharedKeyAuthenticationInterceptor"

  private def isLoadable(className: String): Boolean = {
    try {
      Class.forName(className, false, Thread.currentThread().getContextClassLoader)
      true
    } catch {
      case _: ClassNotFoundException | _: NoClassDefFoundError => false
    }
  }

  /**
   * Spark Connect is not part of every Spark distribution. A missing jar is told before the
   * engine starts, instead of as a failure to read the port it never opened.
   */
  def requireConnectAvailable(pluginClass: String = CONNECT_PLUGIN_CLASS): Unit = {
    if (!isLoadable(pluginClass)) {
      throw new KyuubiException(
        s"Spark Connect is not available: $pluginClass is not on the classpath. Add the " +
          "matching org.apache.spark:spark-connect jar to the jars of the Spark distribution " +
          "or to spark.jars.")
    }
  }

  /**
   * The Spark configs that make the driver start Spark Connect, keeping what the deployment set.
   * The port is ephemeral unless chosen, since engines of different users share a host.
   */
  def sparkConfOverrides(sparkConf: SparkConf): Seq[(String, String)] = {
    val plugins = sparkConf.get(PLUGINS_KEY, "").split(",").map(_.trim).filter(_.nonEmpty)
    val pluginOverride =
      if (plugins.contains(CONNECT_PLUGIN_CLASS)) Nil
      else Seq(PLUGINS_KEY -> (plugins :+ CONNECT_PLUGIN_CLASS).mkString(","))
    val portOverride =
      if (sparkConf.contains(BINDING_PORT_KEY)) Nil else Seq(BINDING_PORT_KEY -> "0")
    pluginOverride ++ portOverride
  }

  /**
   * Every call to the engine has to carry the token. Without one Spark Connect would listen
   * with no authentication at all, so the engine refuses to start instead.
   *
   * The config wins over the environment even when it is empty, as in Spark, whose interceptor
   * is built from the same lookup.
   */
  def requireAuthenticateToken(
      sparkConf: SparkConf,
      env: Map[String, String] = sys.env): Unit = {
    val token = sparkConf.getOption(AUTHENTICATE_TOKEN_KEY).orElse(env.get(AUTHENTICATE_TOKEN_ENV))
    if (!token.exists(_.nonEmpty)) {
      throw new KyuubiException(
        s"No Spark Connect token is configured. Set $AUTHENTICATE_TOKEN_KEY or the " +
          s"$AUTHENTICATE_TOKEN_ENV environment variable, the Kyuubi server does so when it " +
          "launches the engine. An engine without it would serve Spark Connect to anyone who " +
          "can reach its port.")
    }
  }

  /**
   * Requires the token where Spark can check it. A Spark that can not, as before 4.0, would
   * ignore the token and serve Spark Connect to whoever reaches the port, which is not something
   * the engine can fix, so it starts and says so. The Kyuubi server is the only thing that
   * authenticates there, so the port has to be reachable by it alone.
   */
  def checkAuthenticateToken(
      sparkConf: SparkConf,
      env: Map[String, String] = sys.env,
      tokenInterceptorClass: String = TOKEN_INTERCEPTOR_CLASS): Unit = {
    if (isLoadable(tokenInterceptorClass)) {
      requireAuthenticateToken(sparkConf, env)
    } else {
      warn(s"This Spark can not authenticate Spark Connect calls, so $AUTHENTICATE_TOKEN_KEY " +
        "is ignored and anyone who can reach the port of the engine can use it. Allow only " +
        "the Kyuubi servers to reach it.")
    }
  }

  /**
   * Publishes the token of this engine for the servers that did not launch it, in an ephemeral
   * node, so it is gone with the engine however that ends. It has to be there before the engine
   * registers itself, as a server that finds the engine looks for it. Only the readers the
   * launching server named can read it, the nodes of the discovery are readable by anyone.
   * An engine that was not launched by a Kyuubi server has no ref id to publish under, nor a
   * server to publish for.
   */
  def publishEngineToken(
      createEphemeralNode: (String, Array[Byte], Seq[String]) => Unit,
      kyuubiConf: KyuubiConf,
      sparkConf: SparkConf,
      env: Map[String, String] = sys.env): Unit = {
    val token = sparkConf.getOption(AUTHENTICATE_TOKEN_KEY).orElse(env.get(AUTHENTICATE_TOKEN_ENV))
    (kyuubiConf.get(HA_ENGINE_REF_ID), token.filter(_.nonEmpty)) match {
      case (Some(engineRefId), Some(t)) =>
        val readers = sparkConf.getOption(TOKEN_READERS_KEY).toSeq
          .flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty)
        val path = DiscoveryPaths.engineTokenPath(kyuubiConf.get(HA_NAMESPACE), engineRefId)
        createEphemeralNode(path, t.getBytes(UTF_8), readers)
        info(s"Published the token of the engine at $path")
      case _ =>
        info("The engine has no ref id or token, so its token is not published")
    }
  }

  /** The host and port clients reach Spark Connect on, once the plugin has started it. */
  def boundEndpoint(serviceClass: String = CONNECT_SERVICE_CLASS): (String, Int) = {
    try {
      val service =
        DynFields.builder().impl(serviceClass, "MODULE$").buildChecked[AnyRef]().get(null)
      (
        JavaUtils.findLocalInetAddress().getHostAddress,
        ReflectUtils.invokeAs[Int](service, "localPort"))
    } catch {
      case NonFatal(e) =>
        throw new KyuubiException(
          "Failed to read where Spark Connect listens. Spark Connect is started by " +
            s"$CONNECT_PLUGIN_CLASS, check that the spark-connect jar is on the classpath",
          e)
    }
  }
}
