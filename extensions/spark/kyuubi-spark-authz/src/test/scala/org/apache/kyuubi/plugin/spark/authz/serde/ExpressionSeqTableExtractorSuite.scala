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

package org.apache.kyuubi.plugin.spark.authz.serde

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Literal

import org.apache.kyuubi.KyuubiFunSuite

class ExpressionSeqTableExtractorSuite extends KyuubiFunSuite {

  private lazy val spark: SparkSession = SparkSession.builder()
    .master("local[1]")
    .appName(getClass.getSimpleName)
    .getOrCreate()

  override def afterAll(): Unit = {
    spark.stop()
    super.afterAll()
  }

  private val extractor = new ExpressionSeqTableExtractor

  private def extract(tableArgument: String): Table = {
    val maybeTable = extractor.apply(spark, Seq(Literal(tableArgument)))
    assert(maybeTable.nonEmpty)
    maybeTable.get
  }

  test("unquoted table argument") {
    assert(extract("tbl") === Table(None, None, "tbl", None))
    assert(extract("db.tbl") === Table(None, Some("db"), "tbl", None))
    assert(extract("cat.db.tbl") === Table(Some("cat"), Some("db"), "tbl", None))
  }

  test("quoted and unquoted table arguments give the same table") {
    val expected = Table(Some("local"), Some("db"), "tbl", None)
    assert(extract("local.db.tbl") === expected)
    assert(extract("`local`.`db`.`tbl`") === expected)
    assert(extract("local.`db`.tbl") === expected)
    assert(extract("`db`.`tbl`") === Table(None, Some("db"), "tbl", None))
  }

  test("quoted dots and escaped backticks stay inside their identifier part") {
    assert(extract("`cat`.`my.db`.`my.tbl`") ===
      Table(Some("cat"), Some("my.db"), "my.tbl", None))
    assert(extract("`my.db`.tbl") === Table(None, Some("my.db"), "tbl", None))
    assert(extract("`db`.`a``b`") === Table(None, Some("db"), "a`b", None))
  }

  test("table argument that is not a parsable identifier keeps the plain splitting") {
    assert(extract("db.my-tbl") === Table(None, Some("db"), "my-tbl", None))
  }
}
