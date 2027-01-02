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

package org.apache.kyuubi.engine.spark.operation

import org.apache.kyuubi.Utils
import org.apache.kyuubi.engine.spark.WithSparkSQLEngine

class FetchOrcStatementSuite extends WithSparkSQLEngine {

  override def withKyuubiConf: Map[String, String] = Map.empty

  test("rewinding reads the ORC result from the start again") {
    val path = Utils.createTempDir().resolve("result").toString
    val df = spark.range(0, 8, 1, 1).toDF("id")
    df.write.orc(path)

    val fetchOrcStatement = new FetchOrcStatement(spark)
    try {
      val iter = fetchOrcStatement.getIterator(path, df.schema)
      def fetch(size: Int): List[Long] = iter.take(size).toList.map(_.getLong(0))

      iter.fetchNext()
      assert(fetch(2) === List(0, 1))
      iter.fetchAbsolute(0)
      assert(fetch(2) === List(0, 1))

      iter.fetchNext()
      assert(fetch(2) === List(2, 3))
      iter.fetchPrior(2)
      assert(fetch(2) === List(0, 1))

      iter.fetchNext()
      assert(fetch(8) === List(2, 3, 4, 5, 6, 7))
      iter.fetchAbsolute(0)
      assert(fetch(2) === List(0, 1))
    } finally {
      fetchOrcStatement.close()
    }
  }
}
