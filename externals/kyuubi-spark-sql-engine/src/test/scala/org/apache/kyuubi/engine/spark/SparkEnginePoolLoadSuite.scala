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

import java.util.UUID

import org.scalatest.concurrent.PatienceConfiguration.Timeout
import org.scalatest.time.SpanSugar.convertIntToGrainOfTime

import org.apache.kyuubi.config.KyuubiConf.{ENGINE_POOL_ADAPTIVE_REPORT_INTERVAL, ENGINE_POOL_SELECT_POLICY, ENGINE_SHARE_LEVEL}
import org.apache.kyuubi.engine.ShareLevel
import org.apache.kyuubi.ha.client.{DiscoveryClient, EngineLoad}
import org.apache.kyuubi.operation.HiveJDBCTestHelper

trait SparkEnginePoolLoadSuite extends WithDiscoverySparkSQLEngine with HiveJDBCTestHelper {

  override def withKyuubiConf: Map[String, String] = super.withKyuubiConf ++ Map(
    ENGINE_SHARE_LEVEL.key -> ShareLevel.USER.toString,
    ENGINE_POOL_SELECT_POLICY.key -> "ADAPTIVE",
    ENGINE_POOL_ADAPTIVE_REPORT_INTERVAL.key -> "PT1s")

  override protected def jdbcUrl: String = getJdbcUrl

  override val namespace: String = s"/kyuubi/pool_load_test/${UUID.randomUUID()}/engine-pool-0"

  private def load(client: DiscoveryClient): EngineLoad =
    EngineLoad.decode(client.getData(EngineLoad.path(namespace)))

  test("ADAPTIVE pool engine reports its load and removes the report on stop") {
    withDiscoveryClient { client =>
      eventually(Timeout(20.seconds)) {
        assert(client.pathExists(EngineLoad.path(namespace)))
        assert(load(client).openSessions == 0)
      }
      withJdbcStatement() { _ =>
        eventually(Timeout(20.seconds)) {
          assert(load(client).openSessions == 1)
        }
      }
      engine.stop()
      assert(client.pathNonExists(EngineLoad.path(namespace)))
    }
  }
}

class ZookeeperSparkEnginePoolLoadSuite extends SparkEnginePoolLoadSuite
  with WithEmbeddedZookeeper {
  override def withKyuubiConf: Map[String, String] = super.withKyuubiConf ++ zookeeperConf
}

class EtcdSparkEnginePoolLoadSuite extends SparkEnginePoolLoadSuite with WithEtcdCluster {
  override def withKyuubiConf: Map[String, String] = super.withKyuubiConf ++ etcdConf
}
