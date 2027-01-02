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

import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.util.UUID

import org.apache.kyuubi.{KyuubiException, KyuubiFunSuite}
import org.apache.kyuubi.config.KyuubiConf

class SparkBatchProcessBuilderSuite extends KyuubiFunSuite {

  private def newBuilder(conf: KyuubiConf): SparkBatchProcessBuilder = {
    new SparkBatchProcessBuilder(
      "kyuubi",
      conf,
      UUID.randomUUID().toString,
      "test",
      Some("test"),
      "test",
      Map.empty,
      Seq.empty,
      None)
  }

  test("SPARK-BATCH-K8S: reject k8s batch submission when deployMode is not cluster") {
    val conf = KyuubiConf(false)
    conf.set("spark.master", "k8s://https://kubernetes.default.svc:443")
    conf.set("spark.submit.deployMode", "client")
    val builder = newBuilder(conf)
    val e = intercept[KyuubiException](builder.validateConf())
    assert(e.getMessage.contains("requires"))
    assert(e.getMessage.contains("spark.submit.deployMode=cluster"))
  }

  test("SPARK-BATCH-K8S: reject k8s batch submission when deployMode is unset") {
    val conf = KyuubiConf(false)
    conf.set("spark.master", "k8s://https://kubernetes.default.svc:443")
    // spark.submit.deployMode intentionally left unset, defaults to Spark's own "client"
    val builder = newBuilder(conf)
    val e = intercept[KyuubiException](builder.validateConf())
    assert(e.getMessage.contains("spark.submit.deployMode=cluster"))
  }

  test("SPARK-BATCH-K8S: allow k8s batch submission when deployMode is cluster") {
    val conf = KyuubiConf(false)
    conf.set("spark.master", "k8s://https://kubernetes.default.svc:443")
    conf.set("spark.submit.deployMode", "cluster")
    val builder = newBuilder(conf)
    builder.validateConf() // should not throw
  }

  test("SPARK-BATCH-K8S: do not reject non-k8s masters regardless of deployMode") {
    val conf = KyuubiConf(false)
    conf.set("spark.master", "local[*]")
    val builder = newBuilder(conf)
    builder.validateConf() // should not throw, this check only targets k8s master

    val conf2 = KyuubiConf(false)
    conf2.set("spark.master", "yarn")
    conf2.set("spark.submit.deployMode", "client")
    val builder2 = newBuilder(conf2)
    builder2.validateConf() // should not throw, yarn client is out of this check's scope
  }

  // `spark.master` is absent from the conf and completed from the in-cluster Kubernetes
  // environment only while the submit command is built, so the environment is injected here.
  private class EnvAwareBatchProcessBuilder(
      conf: KyuubiConf,
      env: Map[String, String],
      batchConf: Map[String, String] = Map.empty,
      batchId: String = UUID.randomUUID().toString)
    extends SparkBatchProcessBuilder(
      "kyuubi",
      conf,
      batchId,
      "test",
      Some("test"),
      "test",
      batchConf,
      Seq.empty,
      None) {
    override private[spark] def kubernetesEnv: Map[String, String] = env

    def completeMaster(target: KyuubiConf): Unit = completeMasterUrl(target)
  }

  private def newBuilderWithEnv(
      conf: KyuubiConf,
      env: Map[String, String],
      batchConf: Map[String, String] = Map.empty,
      batchId: String = UUID.randomUUID().toString): EnvAwareBatchProcessBuilder = {
    new EnvAwareBatchProcessBuilder(conf, env, batchConf, batchId)
  }

  private def submitConfs(builder: SparkBatchProcessBuilder): Set[String] = {
    val args = builder.commands.toSeq
    args.zip(args.drop(1)).collect { case ("--conf", kv) => kv }.toSet
  }

  private val inClusterEnv = Map(
    "KUBERNETES_SERVICE_HOST" -> "kubernetes.default.svc",
    "KUBERNETES_SERVICE_PORT" -> "443")

  test("SPARK-BATCH-K8S: reject auto-detected k8s master when deployMode is unset") {
    val builder = newBuilderWithEnv(KyuubiConf(false), inClusterEnv)
    val e = intercept[KyuubiException](builder.validateConf())
    assert(e.getMessage.contains("spark.submit.deployMode=cluster"))
    assert(e.getMessage.contains("spark.master=k8s://https://kubernetes.default.svc:443"))
  }

  test("SPARK-BATCH-K8S: reject auto-detected k8s master when deployMode is client") {
    val conf = KyuubiConf(false)
    conf.set("spark.submit.deployMode", "client")
    val builder = newBuilderWithEnv(conf, inClusterEnv)
    val e = intercept[KyuubiException](builder.validateConf())
    assert(e.getMessage.contains("spark.submit.deployMode=cluster"))
  }

  test("SPARK-BATCH-K8S: allow auto-detected k8s master when deployMode is cluster") {
    val conf = KyuubiConf(false)
    conf.set("spark.submit.deployMode", "cluster")
    val builder = newBuilderWithEnv(conf, inClusterEnv)
    builder.validateConf() // should not throw
  }

  test("SPARK-BATCH-K8S: do not reject when neither spark.master nor k8s env is available") {
    val builder = newBuilderWithEnv(KyuubiConf(false), Map.empty)
    builder.validateConf() // should not throw, nothing indicates a k8s submission
  }

  test("SPARK-BATCH-K8S: a configured spark.master takes precedence over the k8s env") {
    val conf = KyuubiConf(false)
    conf.set("spark.master", "yarn")
    val builder = newBuilderWithEnv(conf, inClusterEnv)
    builder.validateConf() // should not throw, the environment must not override the master
  }

  test("the k8s master is detected only when both service host and port are defined") {
    val conf = KyuubiConf(false)
    assert(newBuilderWithEnv(conf, inClusterEnv).kubernetesMasterUrlFromEnv() ===
      Some("k8s://https://kubernetes.default.svc:443"))
    assert(newBuilderWithEnv(conf, Map("KUBERNETES_SERVICE_HOST" -> "h"))
      .kubernetesMasterUrlFromEnv().isEmpty)
    assert(newBuilderWithEnv(conf, Map("KUBERNETES_SERVICE_PORT" -> "443"))
      .kubernetesMasterUrlFromEnv().isEmpty)
    assert(newBuilderWithEnv(conf, Map.empty).kubernetesMasterUrlFromEnv().isEmpty)
  }

  test("spark.master is completed from the k8s env only when it is not configured") {
    val absent = new KyuubiConf(false)
    val builder = newBuilderWithEnv(KyuubiConf(false), inClusterEnv)
    builder.completeMaster(absent)
    assert(absent.getOption("spark.master") === Some("k8s://https://kubernetes.default.svc:443"))

    val configured = KyuubiConf(false)
    configured.set("spark.master", "yarn")
    val builder2 = newBuilderWithEnv(configured, inClusterEnv)
    val target = new KyuubiConf(false)
    builder2.completeMaster(target)
    assert(target.getOption("spark.master").isEmpty)
  }

  test("spark batch conf should be converted with `spark.` prefix") {
    val builder = new SparkBatchProcessBuilder(
      "kyuubi",
      KyuubiConf(false),
      UUID.randomUUID().toString,
      "test",
      Some("test"),
      "test",
      Map("kyuubi.key" -> "value"),
      Seq.empty,
      None)
    assert(builder.commands.toSeq.contains("spark.kyuubi.key=value"))
  }

  test("spark.kubernetes.file.upload.path supports placeholder") {
    val conf1 = KyuubiConf(false)
    conf1.set("spark.master", "k8s://test:12345")
    conf1.set("spark.submit.deployMode", "cluster")
    conf1.set("spark.kubernetes.file.upload.path", "hdfs:///spark-upload-{{YEAR}}{{MONTH}}{{DAY}}")
    val builder1 = new SparkBatchProcessBuilder(
      "",
      conf1,
      UUID.randomUUID().toString,
      "test",
      Some("test"),
      "test",
      Map("kyuubi.key" -> "value"),
      Seq.empty,
      None)
    val commands1 = builder1.toString.split(' ')
    val toady = DateTimeFormatter.ofPattern("yyyyMMdd").format(LocalDate.now())
    assert(commands1.contains(s"spark.kubernetes.file.upload.path=hdfs:///spark-upload-$toady"))
  }

  test("the cluster manager of a batch is completed from the k8s env only when not configured") {
    val clusterMode = Map("spark.submit.deployMode" -> "cluster")
    assert(newBuilderWithEnv(KyuubiConf(false), inClusterEnv, clusterMode).clusterManager() ===
      Some("k8s://https://kubernetes.default.svc:443"))
    assert(newBuilderWithEnv(KyuubiConf(false), Map.empty, clusterMode).clusterManager().isEmpty)

    // the master of the batch takes precedence, from the batch conf or the session conf
    val fromBatch = clusterMode + ("spark.master" -> "k8s://https://batch:443")
    assert(newBuilderWithEnv(KyuubiConf(false), inClusterEnv, fromBatch).clusterManager() ===
      Some("k8s://https://batch:443"))
    val sessionConf = KyuubiConf(false).set("spark.master", "yarn")
    assert(newBuilderWithEnv(sessionConf, inClusterEnv, clusterMode).clusterManager() ===
      Some("yarn"))
  }

  test("a batch without spark.master in a pod is handled by the kubernetes application manager") {
    val batchConf = Map("spark.submit.deployMode" -> "cluster")
    val withoutMaster = newBuilderWithEnv(KyuubiConf(false), inClusterEnv, batchConf)
    val withMaster = newBuilderWithEnv(
      KyuubiConf(false),
      inClusterEnv,
      batchConf + ("spark.master" -> "k8s://https://kubernetes.default.svc:443"))
    assert(withoutMaster.appMgrInfo().resourceManager ===
      Some("k8s://https://kubernetes.default.svc:443"))
    assert(withoutMaster.appMgrInfo() === withMaster.appMgrInfo())
  }

  test("a batch without spark.master in a pod gets the same options as with the master") {
    val batchConf = Map(
      "spark.submit.deployMode" -> "cluster",
      "spark.app.name" -> "test-app",
      "spark.kubernetes.namespace" -> "test-ns")
    val masterUrl = "k8s://https://kubernetes.default.svc:443"
    // the same batch id, which is part of the pod names and the unique tag
    val batchId = "test-batch-id"
    val withoutMaster = submitConfs(
      newBuilderWithEnv(KyuubiConf(false), inClusterEnv, batchConf, batchId))
    val withMaster = submitConfs(newBuilderWithEnv(
      KyuubiConf(false),
      inClusterEnv,
      batchConf + ("spark.master" -> masterUrl),
      batchId))
    // the master is still passed to spark-submit
    assert(withoutMaster.contains(s"spark.master=$masterUrl"))
    // the log path contains an index which differs between the builders
    def withoutLogPath(confs: Set[String]): Set[String] =
      confs.filterNot(_.startsWith("spark.kyuubi.engine.engineLog.path="))
    assert(withoutLogPath(withoutMaster) === withoutLogPath(withMaster))
    // options which are only added for Kubernetes
    assert(
      withoutMaster.contains(s"spark.kubernetes.driver.pod.name=kyuubi-test-app-$batchId-driver"))
    assert(
      withoutMaster.contains(s"spark.kubernetes.executor.podNamePrefix=kyuubi-test-app-$batchId"))
    assert(withoutMaster.contains("spark.kubernetes.submission.waitAppCompletion=true"))
    assert(!withoutMaster.exists(_.startsWith("spark.yarn.tags=")))
  }

  test("a batch with spark.master given by the client does not use the k8s env") {
    val batchConf = Map(
      "spark.submit.deployMode" -> "cluster",
      "spark.master" -> "k8s://https://client-given:443")
    val builder = newBuilderWithEnv(KyuubiConf(false), inClusterEnv, batchConf)
    assert(builder.appMgrInfo().resourceManager === Some("k8s://https://client-given:443"))
    val masters = submitConfs(builder).filter(_.startsWith("spark.master="))
    assert(masters === Set("spark.master=k8s://https://client-given:443"))
  }

  test("a batch without spark.master outside a pod is not recognized as a k8s application") {
    val batchConf = Map("spark.submit.deployMode" -> "cluster")
    val builder = newBuilderWithEnv(KyuubiConf(false), Map.empty, batchConf)
    assert(builder.appMgrInfo().resourceManager.isEmpty)
    assert(!submitConfs(builder).exists(_.startsWith("spark.master=")))
    assert(!submitConfs(builder).exists(_.startsWith("spark.kubernetes.driver.pod.name=")))
  }
}
