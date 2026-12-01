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

import scala.collection.JavaConverters._

import org.apache.ranger.authz.util.RangerResourceNameParser

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.plugin.spark.authz.AccessControlException
import org.apache.kyuubi.plugin.spark.authz.ObjectType._

class AccessResourceSuite extends KyuubiFunSuite {
  test("generate spark ranger resources") {
    val resource = AccessResource(DATABASE, "my_db_name", None)
    assert(resource.catalog.isEmpty)
    assert(resource.getDatabase === "my_db_name")
    assert(resource.getTable === null)
    assert(resource.getColumn === null)
    assert(resource.getColumns.isEmpty)

    val resource1 =
      AccessResource(DATABASE, null, "my_table_name", "my_col_1,my_col_2", Some("Bob"))
    assert(resource.catalog.isEmpty)
    assert(resource1.getDatabase === null)
    assert(resource1.getTable === null)
    assert(resource1.getColumn === null)
    assert(resource1.getColumns.isEmpty)
    assert(resource1.getOwnerUser === "Bob")

    val resource2 = AccessResource(FUNCTION, "my_db_name", "my_func_name", null)
    assert(resource.catalog.isEmpty)
    assert(resource2.getDatabase === "my_db_name")
    assert(resource2.getTable === null)
    assert(resource2.getUdf === "my_func_name")
    assert(resource1.getColumn === null)
    assert(resource1.getColumns.isEmpty)

    val resource3 = AccessResource(TABLE, "my_db_name", "my_table_name", "my_col_1,my_col_2")
    assert(resource.catalog.isEmpty)
    assert(resource3.getDatabase === "my_db_name")
    assert(resource3.getTable === "my_table_name")
    assert(resource3.getColumn === null)
    assert(resource3.getColumns.isEmpty)

    val resource4 = AccessResource(COLUMN, "my_db_name", "my_table_name", "my_col_1,my_col_2")
    assert(resource.catalog.isEmpty)
    assert(resource4.getDatabase === "my_db_name")
    assert(resource4.getTable === "my_table_name")
    // a comma is part of the column name, not a separator
    assert(resource4.getColumn === "my_col_1,my_col_2")
    assert(resource4.getColumns === Seq("my_col_1,my_col_2"))
  }

  test("KYUUBI #3605: generate spark ranger resources with catalog") {
    val catalog = Some("my_cat")

    val resource = AccessResource(DATABASE, "my_db_name", null, null, catalog = catalog)
    assert(resource.catalog.get === "my_cat")
    assert(resource.getDatabase === "my_db_name")
    assert(resource.getTable === null)
    assert(resource.getColumn === null)
    assert(resource.getColumns.isEmpty)

    val resource1 =
      AccessResource(COLUMN, "my_db_name", "my_table_name", "my_col_1,my_col_2", catalog = catalog)
    assert(resource.catalog.get === "my_cat")
    assert(resource1.getDatabase === "my_db_name")
    assert(resource1.getTable === "my_table_name")
    assert(resource1.getColumn === "my_col_1,my_col_2")
    assert(resource1.getColumns === Seq("my_col_1,my_col_2"))
  }

  test("treat a column name containing a comma as one resource value") {
    assert(AccessResource(COLUMN, "d", "t", "a,b").toResourceInfos.head.getName ===
      "column:d/t/a,b")
  }

  test("deny a column request without a column") {
    intercept[AccessControlException](AccessResource(COLUMN, "d", "t", null).toResourceInfos)
    intercept[AccessControlException](AccessResource(COLUMN, "d", "t", "").toResourceInfos)
  }

  test("escape RRN metacharacters in resource names") {
    assert(
      AccessResource(TABLE, "my/db", "my\\table", null).toResourceInfos.head.getName ===
        s"table:my\\/db/my\\\\table")

    assert(
      AccessResource(COLUMN, "d", "t", "c/1").toResourceInfos.head.getName === "column:d/t/c\\/1")

    val columns = AccessResource.forColumns("d", "t", Seq("c1", "c/2")).toResourceInfos.head
    assert(columns.getName === "table:d/t")
    // sub-resource values are read verbatim, so they are not RRN-escaped
    assert(columns.getSubResources.asScala.toSet ===
      Set("column:c1", "column:c/2"))

    assert(AccessResource(
      FUNCTION,
      "d",
      "u/f",
      null).toResourceInfos.head.getName === "udf:d/u\\/f")

    assert(AccessResource(URI, "/tmp/a b", null, null).toResourceInfos.map(_.getName) ===
      Seq(s"url:\\/tmp\\/a b", s"url:\\/tmp\\/a b/"))
  }

  test("generate two uri resource variants as alternatives") {
    assert(AccessResource(URI, "/tmp/data", null, null).toResourceInfos.map(_.getName) ===
      Seq(s"url:\\/tmp\\/data", s"url:\\/tmp\\/data/"))
  }

  test("keep the root uri path") {
    val resource = AccessResource(URI, "/", null, null)
    assert(resource.toResourceInfos.map(_.getName) === Seq("url:\\/"))
    assert(resource.getAsString === "[/]")
  }

  test("RRN metacharacter escaping round-trips through RangerResourceNameParser") {
    def parse(name: String, template: String): java.util.Map[String, String] =
      new RangerResourceNameParser(template).parseToMap(name.substring(name.indexOf(':') + 1))

    val tableComponents =
      parse(
        AccessResource(TABLE, "my/db", "my\\table", null).toResourceInfos.head.getName,
        "database/table")
    assert(tableComponents.get("database") === "my/db")
    assert(tableComponents.get("table") === "my\\table")

    val columnComponents =
      parse(
        AccessResource(COLUMN, "d", "t", "c/1").toResourceInfos.head.getName,
        "database/table/column")
    assert(columnComponents.get("column") === "c/1")

    val commaColumnComponents =
      parse(
        AccessResource(COLUMN, "d", "t", "a,b").toResourceInfos.head.getName,
        "database/table/column")
    assert(commaColumnComponents.get("column") === "a,b")

    val whitespaceComponents =
      parse(AccessResource(TABLE, " ", " ", null).toResourceInfos.head.getName, "database/table")
    assert(whitespaceComponents.get("database") === " ")
    assert(whitespaceComponents.get("table") === " ")
  }

  test("deny empty resource names") {
    intercept[AccessControlException](AccessResource(TABLE, "d", "", null).toResourceInfos)
    intercept[AccessControlException](AccessResource(COLUMN, "d", null, "c").toResourceInfos)
    intercept[AccessControlException](AccessResource(FUNCTION, "d", null, null).toResourceInfos)
    intercept[AccessControlException](AccessResource(URI, null, null, null).toResourceInfos)
  }

  test("keep whitespace-only resource names as literal values") {
    assert(AccessResource(TABLE, " ", " ", null).toResourceInfos.head.getName === "table: / ")
    assert(AccessResource(COLUMN, "d", "t", " ").toResourceInfos.head.getName === "column:d/t/ ")
    assert(AccessResource.forColumns("d", "t", Seq("c1", " ")).dataMaskResources ===
      (("table:d/t", Seq("c1" -> "column:c1", " " -> "column: "))))
    assert(AccessResource(TABLE, " ", "t", null).getAsString === " /t")
  }

  test("escape a whitespace-only single-level resource name") {
    // the RRN parser rejects a resource name that is blank as a whole
    assert(AccessResource(DATABASE, " ", null, null).toResourceInfos.head.getName ===
      "database:\\ ")
    assert(AccessResource(TABLE, " ", "t", null).rowFilterResource ===
      (("database:\\ ", "table:t")))
    assert(AccessResource(URI, " ", null, null).toResourceInfos.map(_.getName) ===
      Seq("url:\\ ", "url: /"))
    assert(new RangerResourceNameParser("database").parseToMap("\\ ").get("database") === " ")
  }

  test("empty database is checked against any database") {
    // e.g. USE <catalog>, which switches to the empty namespace of the catalog
    assert(AccessResource(DATABASE, "", null, null).toResourceInfos.head.getName === "database:*")
    assert(AccessResource(DATABASE, null, null, null).toResourceInfos.head.getName ===
      "database:*")
    assert(AccessResource(DATABASE, "", null, null).getAsString === "*")
  }

  test("empty table and column database is checked against any database") {
    // the empty namespace of a multi-level catalog, e.g. jdbcns.root_tbl
    assert(AccessResource(TABLE, "", "root_tbl", null).toResourceInfos.head.getName ===
      "table:*/root_tbl")
    assert(AccessResource(TABLE, null, "root_tbl", null).toResourceInfos.head.getName ===
      "table:*/root_tbl")
    assert(AccessResource(COLUMN, "", "root_tbl", "c").toResourceInfos.head.getName ===
      "column:*/root_tbl/c")
    assert(AccessResource(COLUMN, null, "root_tbl", "c").toResourceInfos.head.getName ===
      "column:*/root_tbl/c")
  }

  test("omit an empty database in the string representation") {
    assert(AccessResource(TABLE, "", "root_tbl", null).getAsString === "root_tbl")
    assert(AccessResource(TABLE, null, "root_tbl", null).getAsString === "root_tbl")
    assert(AccessResource(COLUMN, "", "root_tbl", "c").getAsString === "root_tbl/c")
    assert(AccessResource(COLUMN, null, "root_tbl", "c").getAsString === "root_tbl/c")
    assert(AccessResource(FUNCTION, "", "func", null).getAsString === "func")
    assert(AccessResource(FUNCTION, null, "func", null).getAsString === "func")
  }

  test("look up row filters and data masks through sub-resources") {
    val table = AccessResource(TABLE, "my/db", "t/1", null)
    assert(table.rowFilterResource === (("database:my\\/db", "table:t/1")))

    val column = AccessResource(COLUMN, "my/db", "t/1", "c/2")
    assert(column.dataMaskResources ===
      (("table:my\\/db/t\\/1", Seq("c/2" -> "column:c/2"))))

    val columns = AccessResource.forColumns("my/db", "t/1", Seq("c/2", "c1", "c/2"))
    assert(columns.dataMaskResources ===
      (("table:my\\/db/t\\/1", Seq("c/2" -> "column:c/2", "c1" -> "column:c1"))))

    intercept[AccessControlException](column.rowFilterResource)
    intercept[AccessControlException](table.dataMaskResources)
    intercept[AccessControlException](AccessResource(COLUMN, "d", "t", null).dataMaskResources)
    intercept[AccessControlException](
      AccessResource.forColumns("d", "t", Seq("c1", "")).dataMaskResources)
  }

  test("empty function database is checked against any database") {
    assert(AccessResource(FUNCTION, "", "func", null).toResourceInfos.head.getName === "udf:*/func")
    assert(AccessResource(
      FUNCTION,
      null,
      "func",
      null).toResourceInfos.head.getName === "udf:*/func")
  }

  test("empty view database is checked against any database") {
    // a local temporary view has no database in the SHOW TABLES output
    assert(AccessResource(VIEW, "", "temp_view", null).toResourceInfos.head.getName ===
      "table:*/temp_view")
    assert(AccessResource(VIEW, null, "temp_view", null).toResourceInfos.head.getName ===
      "table:*/temp_view")
    assert(AccessResource(
      VIEW,
      "my_db_name",
      "my_view_name",
      null).toResourceInfos.head.getName === "table:my_db_name/my_view_name")
  }
}
