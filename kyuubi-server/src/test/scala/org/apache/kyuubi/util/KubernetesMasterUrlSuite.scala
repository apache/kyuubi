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

package org.apache.kyuubi.util

import java.net.URL

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf

class KubernetesMasterUrlSuite extends KyuubiFunSuite {

  private def requestHostOf(master: String): String = {
    requestHostOf(KyuubiConf(false).set(KyuubiConf.KUBERNETES_MASTER.key, master))
  }

  private def requestHostOf(conf: KyuubiConf): String = {
    val client = KubernetesUtils.buildKubernetesClient(conf).get
    try {
      new URL(client.getConfiguration.getMasterUrl).getHost
    } finally {
      client.close()
    }
  }

  test("[KYUUBI #6647] keep the master address which is already a URL") {
    assert(KubernetesUtils.normalizeMasterUrl("https://host:443") === "https://host:443")
    assert(KubernetesUtils.normalizeMasterUrl("http://host:8080") === "http://host:8080")
  }

  test("[KYUUBI #6647] strip the Spark style k8s:// prefix") {
    assert(KubernetesUtils.normalizeMasterUrl("k8s://https://host:443") === "https://host:443")
    assert(KubernetesUtils.normalizeMasterUrl("k8s://http://host:8080") === "http://host:8080")
  }

  test("[KYUUBI #6647] resolve the master address without scheme as https like Spark") {
    assert(KubernetesUtils.normalizeMasterUrl("host:443") === "https://host:443")
    assert(KubernetesUtils.normalizeMasterUrl("k8s://host:443") === "https://host:443")
  }

  test("[KYUUBI #6647] the Kubernetes client should connect to the configured host") {
    Seq("https://host:443", "host:443", "k8s://https://host:443", "k8s://host:443").foreach { m =>
      assert(requestHostOf(m) === "host", s"master address: $m")
    }
  }

  test("[KYUUBI #6647] the Kubernetes client of a context should connect to the configured host") {
    val conf = KyuubiConf(false)
      .set("kyuubi.kubernetes.ctx1.master.address", "k8s://cluster:443")
      .set("kyuubi.kubernetes.ctx1.ns1.master.address", "k8s://https://cluster-ns1:443")
    assert(requestHostOf(conf.getKubernetesConf(Some("ctx1"), None)) === "cluster")
    assert(requestHostOf(conf.getKubernetesConf(Some("ctx1"), Some("ns1"))) === "cluster-ns1")
  }
}
