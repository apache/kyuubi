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

package org.apache.kyuubi.spark.connector.hive

import org.apache.spark.sql.{AnalysisException, Row, SparkSession}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataTypes, StructField, StructType}

class HiveQuerySuite extends KyuubiHiveTest {

  def withTempNonPartitionedTable(
      spark: SparkSession,
      table: String,
      format: String = "PARQUET",
      hiveTable: Boolean = false)(f: => Unit): Unit = {
    spark.sql(
      s"""
         | CREATE TABLE IF NOT EXISTS
         | $table (id String, date String)
         | ${if (hiveTable) "STORED AS" else "USING"} $format
         |""".stripMargin).collect()
    try f
    finally spark.sql(s"DROP TABLE $table")
  }

  def withTempPartitionedTable(
      spark: SparkSession,
      table: String,
      format: String = "PARQUET",
      hiveTable: Boolean = false)(f: => Unit): Unit = {
    spark.sql(
      s"""
         | CREATE TABLE IF NOT EXISTS
         | $table (id String, year String, month string)
         | ${if (hiveTable) "STORED AS" else "USING"} $format
         | PARTITIONED BY (year, month)
         |""".stripMargin).collect()
    try f
    finally spark.sql(s"DROP TABLE $table")
  }

  def checkQueryResult(
      sql: String,
      sparkSession: SparkSession,
      excepted: Array[Row]): Unit = {
    val result = sparkSession.sql(sql).collect()
    assert(result sameElements excepted)
  }

  test("simple query") {
    withSparkSession() { spark =>
      val table = "hive.default.employee"
      withTempNonPartitionedTable(spark, table) {
        // can query an existing Hive table in three sections
        val result = spark.sql(
          s"""
             | SELECT * FROM $table
             |""".stripMargin)
        assert(result.collect().isEmpty)

        // error msg should contains catalog info if table is not exist
        val e = intercept[AnalysisException] {
          spark.sql(
            s"""
               | SELECT * FROM hive.ns1.tb1
               |""".stripMargin)
        }
        assert(e.message.contains(
          "[TABLE_OR_VIEW_NOT_FOUND] The table or view `hive`.`ns1`.`tb1` cannot be found.") ||
          e.message.contains("Table or view not found: hive.ns1.tb1"))
      }
    }
  }

  test("Non partitioned table insert") {
    withSparkSession() { spark =>
      val table = "hive.default.employee"
      withTempNonPartitionedTable(spark, table) {
        spark.sql(
          s"""
             | INSERT OVERWRITE
             | $table
             | VALUES("yi", "2022-08-08")
             |""".stripMargin).collect()

        checkQueryResult(s"select * from $table", spark, Array(Row.apply("yi", "2022-08-08")))
      }
    }
  }

  test("[KYUUBI #7942] reject row filters before overwriting a Hive table") {
    withSparkSession() { spark =>
      import org.apache.spark.SparkException
      import org.apache.spark.sql.functions.{col, lit}

      val table = "hive.default.overwrite_by_filter"
      withTempNonPartitionedTable(spark, table) {
        spark.sql(s"INSERT INTO $table VALUES ('1', 'old'), ('2', 'keep'), ('3', 'keep')")
        val replacement = spark.sql("SELECT '1' AS id, 'new' AS date")
        for (input <- Seq(replacement, replacement.limit(0))) {
          val error = intercept[SparkException] {
            input.writeTo(table).overwrite(col("id") === "1")
          }
          assert(error.getMessage.contains("does not support overwrite by expression"))
          checkAnswer(
            spark.table(table),
            Seq(Row("1", "old"), Row("2", "keep"), Row("3", "keep")))
        }

        replacement.writeTo(table).overwrite(lit(true))
        checkAnswer(spark.table(table), Seq(Row("1", "new")))
        replacement.limit(0).writeTo(table).overwrite(lit(true))
        assert(spark.table(table).collect().isEmpty)
      }
    }
  }

  test("[KYUUBI #7942] distinguish overwrite by partition filter from dynamic overwrite") {
    withSparkSession() { spark =>
      import org.apache.spark.sql.functions.{col, lit}

      val table = "hive.default.overwrite_by_partition"
      withTempPartitionedTable(spark, table) {
        spark.sql(s"INSERT INTO $table VALUES ('old', '2022', '01'), ('keep', '2022', '02')")
        val replacement = spark.sql("SELECT 'new' AS id, '2022' AS year, '01' AS month")
        intercept[KyuubiHiveConnectorException] {
          spark.sql(s"INSERT OVERWRITE $table PARTITION(year='2022', month='01') " +
            "SELECT 'new' WHERE false")
        }
        intercept[KyuubiHiveConnectorException] {
          spark.sql(s"INSERT OVERWRITE $table PARTITION(year='2022') VALUES ('new', '01')")
        }
        intercept[KyuubiHiveConnectorException] {
          replacement.writeTo(table).overwrite(col("month") <=> "02")
        }
        intercept[KyuubiHiveConnectorException] {
          replacement.writeTo(table).overwrite(lit(true))
        }
        checkAnswer(spark.table(table), Seq(Row("old", "2022", "01"), Row("keep", "2022", "02")))

        replacement.writeTo(table).overwritePartitions()
        replacement.limit(0).writeTo(table).overwritePartitions()
        checkAnswer(spark.table(table), Seq(Row("new", "2022", "01"), Row("keep", "2022", "02")))
      }
    }
  }

  test("[KYUUBI #7942] INSERT OVERWRITE keeps other months in dynamic mode") {
    withSparkSession() { spark =>
      val table = "hive.default.overwrite_month"
      val mode = SQLConf.PARTITION_OVERWRITE_MODE.key
      withTempPartitionedTable(spark, table) {
        spark.sql(s"INSERT INTO $table VALUES ('old', '2022', '01'), ('keep', '2022', '02')")
        val plain = s"INSERT OVERWRITE TABLE $table VALUES ('plain', '2022', '01')"
        val mixed = s"INSERT OVERWRITE TABLE $table PARTITION (year='2022', month) " +
          "SELECT 'mixed' AS id, '01' AS month"
        def checkMonths(first: String): Unit =
          checkAnswer(spark.table(table), Seq(Row(first, "2022", "01"), Row("keep", "2022", "02")))

        withSQLConf(mode -> "static") {
          for (statement <- Seq(plain, mixed)) {
            val error = intercept[KyuubiHiveConnectorException] {
              spark.sql(statement).collect()
            }
            assert(error.getMessage.contains(s"$mode=dynamic"))
            checkMonths("old")
          }
        }
        withSQLConf(mode -> "dynamic") {
          spark.sql(plain).collect()
          checkMonths("plain")
          spark.sql(mixed).collect()
          checkMonths("mixed")
        }
      }
    }
  }

  test("[KYUUBI #7942] an empty string filter must not overwrite a null partition") {
    withSparkSession() { spark =>
      val table = "hive.default.overwrite_default_partition"
      withTempPartitionedTable(spark, table) {
        spark.sql(s"INSERT INTO $table VALUES ('keep', null, '01')")
        intercept[KyuubiHiveConnectorException] {
          spark.sql(s"INSERT OVERWRITE $table PARTITION(year='', month='01') VALUES ('new')")
        }
        checkAnswer(spark.table(table), Seq(Row("keep", null, "01")))
      }
    }
  }

  test("Partitioned table insert and all dynamic insert") {
    withSparkSession(Map("hive.exec.dynamic.partition.mode" -> "nonstrict")) { spark =>
      val table = "hive.default.employee"
      withTempPartitionedTable(spark, table) {
        spark.sql(
          s"""
             | INSERT OVERWRITE
             | $table
             | VALUES("yi", "2022", "0808")
             |""".stripMargin).collect()

        checkQueryResult(s"select * from $table", spark, Array(Row.apply("yi", "2022", "0808")))
      }
    }
  }

  test("[KYUUBI #7335] DynamicPartitionDataSingleWriter needs sort before write") {
    withSparkSession(Map(
      "hive.exec.dynamic.partition.mode" -> "nonstrict",
      "spark.sql.shuffle.partitions" -> "1")) { spark =>
      val table = "hive.default.test_part_table"
      val tempTable = "hive.default.test_part_table_tmp"
      dropTableAfter(table, tempTable) {
        spark.sql(
          s"""
             | CREATE TABLE $table (
             |   word STRING,
             |   num BIGINT
             | ) PARTITIONED BY (dt STRING)
             | STORED AS ORC
             |""".stripMargin)
        spark.sql(
          s"""
             | CREATE TABLE $tempTable (
             |   word STRING,
             |   num BIGINT,
             |   dt STRING
             | ) STORED AS ORC
             |""".stripMargin)
        spark.sql(
          s"""
             | INSERT INTO $tempTable VALUES
             | ('1', 1, '1111'),
             | ('2', 2, '2222'),
             | ('3', 4, '1111')
             |""".stripMargin)

        spark.sql(
          s"""
             | INSERT OVERWRITE TABLE $table PARTITION (dt)
             | SELECT word, num, dt
             | FROM $tempTable
             | ORDER BY word
             |""".stripMargin).collect()

        checkAnswer(
          spark.sql(s"SELECT * FROM $table"),
          Seq(
            Row("1", 1L, "1111"),
            Row("2", 2L, "2222"),
            Row("3", 4L, "1111")))
      }
    }
  }

  test("[KYUUBI #4525] Partitioning predicates should take effect to filter data") {
    withSparkSession(Map("hive.exec.dynamic.partition.mode" -> "nonstrict")) { spark =>
      val table = "hive.default.employee"
      withTempPartitionedTable(spark, table) {
        spark.sql(
          s"""
             | INSERT OVERWRITE
             | $table
             | VALUES("yi", "2022", "0808"),("yi", "2023", "0316")
             |""".stripMargin).collect()

        checkQueryResult(
          s"select * from $table where year = '2022'",
          spark,
          Array(Row.apply("yi", "2022", "0808")))

        checkQueryResult(
          s"select * from $table where year = '2023'",
          spark,
          Array(Row.apply("yi", "2023", "0316")))
      }
    }
  }

  test("Partitioned table insert and all static insert") {
    withSparkSession() { spark =>
      val table = "hive.default.employee"
      withTempPartitionedTable(spark, table) {
        spark.sql(
          s"""
             | INSERT OVERWRITE
             | $table PARTITION(year = '2022', month = '08')
             | VALUES("yi")
             |""".stripMargin).collect()

        checkQueryResult(s"select * from $table", spark, Array(Row.apply("yi", "2022", "08")))
      }
    }
  }

  test("Partitioned table insert overwrite static and dynamic insert") {
    withSparkSession() { spark =>
      val table = "hive.default.employee"
      withTempPartitionedTable(spark, table) {
        spark.sql(
          s"""
             | INSERT OVERWRITE
             | $table PARTITION(year = '2022')
             | VALUES("yi", "08")
             |""".stripMargin).collect()

        checkQueryResult(s"select * from $table", spark, Array(Row.apply("yi", "2022", "08")))
      }
    }
  }

  test("[KYUUBI #5414] Reader should not polluted the global hiveconf instance") {
    withSparkSession() { spark =>
      val table = "hive.default.hiveconf_test"
      withTempPartitionedTable(spark, table, "ORC", hiveTable = true) {
        spark.sql(
          s"""
             | INSERT OVERWRITE
             | $table PARTITION(year = '2022')
             | VALUES("yi", "08")
             |""".stripMargin).collect()

        checkQueryResult(s"select * from $table", spark, Array(Row.apply("yi", "2022", "08")))
        checkQueryResult(s"select count(*) as c from $table", spark, Array(Row.apply(1)))
      }
    }
  }

  test("Partitioned table insert and static partition value is empty string") {
    withSparkSession() { spark =>
      val table = "hive.default.employee"
      withTempPartitionedTable(spark, table) {
        spark.sql(
          s"""
             | INSERT OVERWRITE
             | $table PARTITION(year = '', month = '08')
             | VALUES("yi")
             |""".stripMargin).collect()

        checkQueryResult(s"select * from $table", spark, Array(Row.apply("yi", null, "08")))
      }
    }
  }

  test("read partitioned avro table") {
    readPartitionedTable("AVRO", true)
    readPartitionedTable("AVRO", false)
  }

  test("read un-partitioned avro table") {
    readUnPartitionedTable("AVRO", true)
    readUnPartitionedTable("AVRO", false)
  }

  test("read partitioned textfile table") {
    readPartitionedTable("TEXTFILE", true)
    readPartitionedTable("TEXTFILE", false)
  }

  test("read un-partitioned textfile table") {
    readUnPartitionedTable("TEXTFILE", true)
    readUnPartitionedTable("TEXTFILE", false)
  }

  test("read partitioned SequenceFile table") {
    readPartitionedTable("SequenceFile", true)
    readPartitionedTable("SequenceFile", false)
  }

  test("read un-partitioned SequenceFile table") {
    readUnPartitionedTable("SequenceFile", true)
    readUnPartitionedTable("SequenceFile", false)
  }

  test("read partitioned ORC table") {
    readPartitionedTable("ORC", true)
    readPartitionedTable("ORC", false)
  }

  test("read un-partitioned ORC table") {
    readUnPartitionedTable("ORC", true)
    readUnPartitionedTable("ORC", false)
  }

  test("Partitioned table insert into static and dynamic insert") {
    val table = "hive.default.employee"
    withTempPartitionedTable(spark, table) {
      spark.sql(
        s"""
           | INSERT INTO
           | $table PARTITION(year = '2022')
           | SELECT * FROM VALUES("yi", "08")
           |""".stripMargin).collect()

      checkQueryResult(s"select * from $table", spark, Array(Row.apply("yi", "2022", "08")))
    }
  }

  test("[KYUUBI #6403] Write into partitioned table with non-last partition column") {
    val table = "hive.default.kyuubi_6403"
    try {
      spark.sql(s"DROP TABLE IF EXISTS $table")
      val schema = StructType(Array(
        StructField("name", DataTypes.StringType, nullable = false),
        StructField("favorite_color", DataTypes.StringType, nullable = false),
        StructField("favorite_number", DataTypes.IntegerType, nullable = false)))

      val data = Seq(
        Row("Alyssa", "blue", 1),
        Row("Ben", "red", 2))

      val usersDF = spark.createDataFrame(spark.sparkContext.parallelize(data), schema)
      // "favorite_color" is not the last column of the schema
      usersDF.write.partitionBy("favorite_color").saveAsTable(table)

      // Partition columns are moved to the end of the schema when reading back.
      checkQueryResult(
        s"select * from $table order by name",
        spark,
        Array(Row.apply("Alyssa", 1, "blue"), Row.apply("Ben", 2, "red")))
    } finally {
      spark.sql(s"DROP TABLE IF EXISTS $table")
    }
  }

  test("[KYUUBI #6403] Write into partitioned table with upper-case partition column name") {
    val table = "hive.default.kyuubi_6403_upper"
    try {
      spark.sql(s"DROP TABLE IF EXISTS $table")
      val schema = StructType(Array(
        StructField("name", DataTypes.StringType, nullable = false),
        StructField("FavoriteColor", DataTypes.StringType, nullable = false),
        StructField("favorite_number", DataTypes.IntegerType, nullable = false)))

      val data = Seq(
        Row("Alyssa", "blue", 1),
        Row("Ben", "red", 2))

      val usersDF = spark.createDataFrame(spark.sparkContext.parallelize(data), schema)
      // The Hive metastore lower-cases partition column names while the write schema keeps the
      // original case, so the data/partition split must match names case-insensitively.
      usersDF.write.partitionBy("FavoriteColor").saveAsTable(table)

      // Partition columns are moved to the end of the schema when reading back.
      checkQueryResult(
        s"select * from $table order by name",
        spark,
        Array(Row.apply("Alyssa", 1, "blue"), Row.apply("Ben", 2, "red")))
    } finally {
      spark.sql(s"DROP TABLE IF EXISTS $table")
    }
  }

  test("ORC filter pushdown") {
    val table = "hive.default.orc_filter_pushdown"
    dropTableAfter(table) {
      spark.sql(
        s"""
           | CREATE TABLE $table (
           |  id INT,
           |  data STRING,
           |  value INT
           |  ) PARTITIONED BY (dt STRING, region STRING)
           |  STORED AS ORC
           | """.stripMargin).collect()

      // Insert test data with partitions
      spark.sql(
        s"""
           | INSERT INTO $table PARTITION (dt='2024-01-01', region='east')
           | VALUES (1, 'a', 100), (2, 'b', 200), (11, 'aa', 100), (22, 'b', 200)
           |""".stripMargin)

      spark.sql(
        s"""
           | INSERT INTO $table PARTITION (dt='2024-01-01', region='west')
           | VALUES (3, 'c', 300), (4, 'd', 400), (33, 'cc', 300), (44, 'dd', 400)
           |""".stripMargin)
      spark.sql(
        s"""
           | INSERT INTO $table PARTITION (dt='2024-01-02', region='east')
           | VALUES (5, 'e', 500), (6, 'f', 600), (55, 'ee', 500), (66, 'ff', 600)
           | """.stripMargin)

      // Test multiple partition filters
      val df1 = spark.sql(
        s"""
           | SELECT * FROM $table
           | WHERE dt = '2024-01-01' AND region = 'east' AND value > 1500
           |""".stripMargin)
      assert(df1.count() === 0)

      // Test multiple partition filters
      val df2 = spark.sql(
        s"""
           | SELECT * FROM $table
           | WHERE dt = '2024-01-01' AND region = 'east' AND value > 150
           |""".stripMargin)
      assert(df2.count() === 2)
      assert(df2.collect().map(_.getInt(0)).toSet === Set(2, 22))

      // Test explain
      val df3 = spark.sql(
        s"""
           | EXPLAIN SELECT count(*) as total_rows
           | FROM $table
           | WHERE dt = '2024-01-01' AND region = 'east' AND value > 1
           |""".stripMargin)
      assert(df3.count() === 1)
      // contains like : PushedFilters: [IsNotNull(value), GreaterThan(value,1)]
      assert(df3.collect().map(_.getString(0)).filter { s =>
        s.contains("PushedFilters") && !s.contains("PushedFilters: []")
      }.toSet.size == 1)

      // Test aggregation pushdown partition filters
      spark.conf.set("spark.sql.orc.aggregatePushdown", true)

      // Test aggregation pushdown partition filters
      val df4 = spark.sql(
        s"""
           | SELECT count(*) as total_rows
           | FROM $table
           | WHERE dt = '2024-01-01' AND region = 'east'
           | group by dt, region
           | """.stripMargin)
      assert(df4.count() === 1)
      assert(df4.collect().map(_.getLong(0)).toSet === Set(4L))

      val df5 = spark.sql(
        s"""
           | EXPLAIN SELECT count(*) as total_rows
           | FROM $table
           | WHERE dt = '2024-01-01' AND region = 'east'
           | group by dt, region
           | """.stripMargin)
      assert(df5.count() === 1)
      // contains like :  PushedAggregation: [COUNT(*)],
      assert(df5.collect().map(_.getString(0)).filter { s =>
        s.contains("PushedAggregation") && !s.contains("PushedAggregation: []")
      }.toSet.size == 1)

      spark.conf.set("spark.sql.orc.aggregatePushdown", false)

    }
  }

  test("PARQUET filter pushdown") {
    val table = "hive.default.parquet_filter_pushdown"
    dropTableAfter(table) {
      spark.sql(
        s"""
           | CREATE TABLE $table (
           |  id INT,
           |  data STRING,
           |  value INT
           |  ) PARTITIONED BY (dt STRING, region STRING)
           |  STORED AS PARQUET
           | """.stripMargin).collect()

      // Insert test data with partitions
      spark.sql(
        s"""
           | INSERT INTO $table PARTITION (dt='2024-01-01', region='east')
           | VALUES (1, 'a', 100), (2, 'b', 200), (11, 'aa', 100), (22, 'b', 200)
           |""".stripMargin)

      spark.sql(
        s"""
           | INSERT INTO $table PARTITION (dt='2024-01-01', region='west')
           | VALUES (3, 'c', 300), (4, 'd', 400), (33, 'cc', 300), (44, 'dd', 400)
           |""".stripMargin)
      spark.sql(
        s"""
           | INSERT INTO $table PARTITION (dt='2024-01-02', region='east')
           | VALUES (5, 'e', 500), (6, 'f', 600), (55, 'ee', 500), (66, 'ff', 600)
           | """.stripMargin)

      // Test multiple partition filters
      val df1 = spark.sql(
        s"""
           | SELECT * FROM $table
           | WHERE dt = '2024-01-01' AND region = 'east' AND value > 1500
           |""".stripMargin)
      assert(df1.count() === 0)

      // Test multiple partition filters
      val df2 = spark.sql(
        s"""
           | SELECT * FROM $table
           | WHERE dt = '2024-01-01' AND region = 'east' AND value > 150
           |""".stripMargin)
      assert(df2.count() === 2)
      assert(df2.collect().map(_.getInt(0)).toSet === Set(2, 22))

      // Test explain
      val df3 = spark.sql(
        s"""
           | EXPLAIN SELECT count(*) as total_rows
           | FROM $table
           | WHERE dt = '2024-01-01' AND region = 'east' AND value > 1
           |""".stripMargin)
      assert(df3.count() === 1)
      // contains like : PushedFilters: [IsNotNull(value), GreaterThan(value,1)]
      assert(df3.collect().map(_.getString(0)).filter { s =>
        s.contains("PushedFilters") && !s.contains("PushedFilters: []")
      }.toSet.size == 1)

      // Test aggregation pushdown partition filters
      spark.conf.set("spark.sql.parquet.aggregatePushdown", true)

      // Test aggregation pushdown partition filters
      val df4 = spark.sql(
        s"""
           | SELECT count(*) as total_rows
           | FROM $table
           | WHERE dt = '2024-01-01' AND region = 'east'
           | group by dt, region
           | """.stripMargin)
      assert(df4.count() === 1)
      assert(df4.collect().map(_.getLong(0)).toSet === Set(4L))

      val df5 = spark.sql(
        s"""
           | EXPLAIN SELECT count(*) as total_rows
           | FROM $table
           | WHERE dt = '2024-01-01' AND region = 'east'
           | group by dt, region
           | """.stripMargin)
      assert(df5.count() === 1)
      // contains like :  PushedAggregation: [COUNT(*)],
      assert(df5.collect().map(_.getString(0)).filter { s =>
        s.contains("PushedAggregation") && !s.contains("PushedAggregation: []")
      }.toSet.size == 1)

      spark.conf.set("spark.sql.parquet.aggregatePushdown", false)

    }
  }

  private def readPartitionedTable(format: String, hiveTable: Boolean): Unit = {
    withSparkSession() { spark =>
      val table = "hive.default.employee"
      withTempPartitionedTable(spark, table, format, hiveTable) {
        spark.sql(
          s"""
             | INSERT OVERWRITE
             | $table PARTITION(year = '2023')
             | VALUES("zhao", "09")
             |""".stripMargin)
        checkQueryResult(s"select * from $table", spark, Array(Row.apply("zhao", "2023", "09")))
      }
    }
  }

  private def readUnPartitionedTable(format: String, hiveTable: Boolean): Unit = {
    withSparkSession() { spark =>
      val table = "hive.default.employee"
      withTempNonPartitionedTable(spark, table, format, hiveTable) {
        spark.sql(
          s"""
             | INSERT OVERWRITE
             | $table
             | VALUES("zhao", "2023-09-21")
             |""".stripMargin).collect()

        checkQueryResult(s"select * from $table", spark, Array(Row.apply("zhao", "2023-09-21")))
      }
    }
  }
}
