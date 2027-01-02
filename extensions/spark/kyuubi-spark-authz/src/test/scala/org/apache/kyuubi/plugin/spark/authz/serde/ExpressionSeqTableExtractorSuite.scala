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
import org.apache.spark.sql.types.StringType

import org.apache.kyuubi.KyuubiFunSuite

class ExpressionSeqTableExtractorSuite extends KyuubiFunSuite {

  private lazy val spark: SparkSession = SparkSession.builder()
    .master("local[1]")
    .appName(getClass.getSimpleName)
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  override def afterAll(): Unit = {
    spark.stop()
    super.afterAll()
  }

  private val extractor = new ExpressionSeqTableExtractor

  private def extract(tableArgument: String): Option[Table] =
    extractor.apply(spark, Seq(Literal(tableArgument)))

  test("quoted and unquoted multipart identifiers extract the same table") {
    assert(extract("tbl") === Some(Table(None, None, "tbl", None)))
    assert(extract("`tbl`") === Some(Table(None, None, "tbl", None)))

    val twoPart = Some(Table(None, Some("db"), "tbl", None))
    assert(extract("db.tbl") === twoPart)
    assert(extract("`db`.`tbl`") === twoPart)

    val threePart = Some(Table(Some("local"), Some("db"), "tbl", None))
    assert(extract("local.db.tbl") === threePart)
    assert(extract("`local`.`db`.`tbl`") === threePart)
    assert(extract("local.`db`.tbl") === threePart)

    val fourPart = Some(Table(Some("cat"), Some("ns1.ns2"), "tbl", None))
    assert(extract("cat.ns1.ns2.tbl") === fourPart)
    assert(extract("`cat`.`ns1`.`ns2`.`tbl`") === fourPart)
  }

  test("special characters in namespaces and tables follow V2 quoting conventions") {
    assert(extract("`cat`.`my.db`.`my.tbl`") ===
      Some(Table(Some("cat"), Some("`my.db`"), "my.tbl", None)))
    assert(extract("`my-db`.`a``b`") ===
      Some(Table(None, Some("`my-db`"), "a`b", None)))
    assert(extract("`cat`.`ns.1`.ns2.`my.tbl`") ===
      Some(Table(Some("cat"), Some("`ns.1`.ns2"), "my.tbl", None)))
  }

  test("non-identifier arguments fall back to plain dot splitting without dropping tables") {
    assert(extractor.apply(spark, Seq.empty) === None)
    assert(extractor.apply(spark, Seq(Literal(null, StringType))) ===
      Some(Table(None, None, "null", None)))
    assert(extract("") === Some(Table(None, None, "", None)))
    assert(extract(".") === Some(Table(None, None, ".", None)))
    assert(extract("db.*") === Some(Table(None, Some("db"), "*", None)))
    assert(extract("db.my-tbl") === Some(Table(None, Some("db"), "my-tbl", None)))
    assert(extract("cat.ns1.ns2.*") === Some(Table(Some("cat"), Some("ns1.ns2"), "*", None)))
    assert(extract("`cat`.`my.db`.`my.tbl") ===
      Some(Table(Some("`cat`"), Some("`my.db`.`my"), "tbl", None)))
  }
}
