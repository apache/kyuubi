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

import org.apache.spark.SparkConf

import org.apache.kyuubi.{KyuubiException, KyuubiFunSuite}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.engine.spark.SparkConnectSetup._
import org.apache.kyuubi.ha.HighAvailabilityConf.{HA_ENGINE_REF_ID, HA_NAMESPACE}

/** Stands in for the Spark Connect service, which has the same shape as the real one. */
object FakeLocalPortService {
  def localPort: Int = 15002
}

class SparkConnectSetupSuite extends KyuubiFunSuite {

  test("the plugin and an ephemeral port are configured") {
    val overrides = sparkConfOverrides(new SparkConf(false)).toMap
    assert(overrides === Map(PLUGINS_KEY -> CONNECT_PLUGIN_CLASS, BINDING_PORT_KEY -> "0"))
  }

  test("plugins and the port of the deployment are kept") {
    val conf = new SparkConf(false).set(PLUGINS_KEY, "a.B, c.D").set(BINDING_PORT_KEY, "15002")
    assert(sparkConfOverrides(conf).toMap ===
      Map(PLUGINS_KEY -> s"a.B,c.D,$CONNECT_PLUGIN_CLASS"))
    val withPlugin = new SparkConf(false).set(PLUGINS_KEY, s"a.B,$CONNECT_PLUGIN_CLASS")
    assert(sparkConfOverrides(withPlugin).toMap === Map(BINDING_PORT_KEY -> "0"))
  }

  test("a token from the config or the environment is accepted") {
    requireAuthenticateToken(new SparkConf(false).set(AUTHENTICATE_TOKEN_KEY, "t"), Map.empty)
    requireAuthenticateToken(new SparkConf(false), Map(AUTHENTICATE_TOKEN_ENV -> "t"))
  }

  test("an engine without a token does not start") {
    intercept[KyuubiException](requireAuthenticateToken(new SparkConf(false), Map.empty))
    // the config wins over the environment, even when empty, as in Spark
    intercept[KyuubiException](requireAuthenticateToken(
      new SparkConf(false).set(AUTHENTICATE_TOKEN_KEY, ""),
      Map(AUTHENTICATE_TOKEN_ENV -> "t")))
    intercept[KyuubiException](requireAuthenticateToken(
      new SparkConf(false),
      Map(AUTHENTICATE_TOKEN_ENV -> "")))
  }

  test("the port is read from the Connect service") {
    val (host, port) = boundEndpoint(FakeLocalPortService.getClass.getName)
    assert(port === 15002 && host.nonEmpty)
  }

  test("a missing Connect service is reported") {
    val e = intercept[KyuubiException](boundEndpoint("no.such.Service$"))
    assert(e.getMessage.contains(CONNECT_PLUGIN_CLASS))
  }

  test("a Spark without the token interceptor starts without a token") {
    val missing = "org.apache.kyuubi.NoSuchInterceptor"
    SparkConnectSetup.checkAuthenticateToken(new SparkConf(false), Map.empty, missing)
    // a Spark that checks the token still refuses to start without one
    intercept[KyuubiException] {
      SparkConnectSetup.checkAuthenticateToken(
        new SparkConf(false),
        Map.empty,
        classOf[SparkConnectSetupSuite].getName)
    }
    SparkConnectSetup.checkAuthenticateToken(
      new SparkConf(false).set(SparkConnectSetup.AUTHENTICATE_TOKEN_KEY, "t"),
      Map.empty,
      classOf[SparkConnectSetupSuite].getName)
  }

  test("a missing Spark Connect jar is reported before the engine starts") {
    SparkConnectSetup.requireConnectAvailable(classOf[SparkConnectSetupSuite].getName)
    val e = intercept[KyuubiException] {
      SparkConnectSetup.requireConnectAvailable("org.apache.kyuubi.NoSuchPlugin")
    }
    assert(e.getMessage.contains("spark-connect"))
  }

  private case class Published(path: String, data: String, readers: Seq[String])

  private def publishTo(published: scala.collection.mutable.Buffer[Published])(
      path: String,
      data: Array[Byte],
      readers: Seq[String]): Unit = published += Published(path, new String(data, "UTF-8"), readers)

  test("the engine publishes its token for the readers the server named, before it registers") {
    val published = scala.collection.mutable.Buffer[Published]()
    val kyuubiConf = KyuubiConf(false)
      .set(HA_NAMESPACE, "/kyuubi_1.14.0_USER_SPARK_SQL/alice/grpc")
      .set(HA_ENGINE_REF_ID, "ref1")
    val sparkConf = new SparkConf(false)
      .set(AUTHENTICATE_TOKEN_KEY, "t0ken")
      .set(TOKEN_READERS_KEY, "digest:server:hash, sasl:kyuubi ,")
    publishEngineToken(publishTo(published), kyuubiConf, sparkConf, Map.empty)
    assert(published === Seq(Published(
      "/kyuubi_1.14.0_USER_SPARK_SQL_token/alice/grpc/ref1",
      "t0ken",
      Seq("digest:server:hash", "sasl:kyuubi"))))
  }

  test("an engine that no server launched publishes no token") {
    val published = scala.collection.mutable.Buffer[Published]()
    val namespaced = KyuubiConf(false).set(HA_NAMESPACE, "/kyuubi_x/alice/grpc")
    // no ref id
    publishEngineToken(
      publishTo(published),
      namespaced,
      new SparkConf(false).set(AUTHENTICATE_TOKEN_KEY, "t0ken"),
      Map.empty)
    // no token
    publishEngineToken(
      publishTo(published),
      namespaced.clone.set(HA_ENGINE_REF_ID, "ref1"),
      new SparkConf(false),
      Map.empty)
    assert(published.isEmpty)
  }
}
