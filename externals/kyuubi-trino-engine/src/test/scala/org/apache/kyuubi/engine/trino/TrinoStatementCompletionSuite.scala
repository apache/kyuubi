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

package org.apache.kyuubi.engine.trino

import java.net.HttpURLConnection.{HTTP_NO_CONTENT, HTTP_NOT_FOUND, HTTP_OK}
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.sql.SQLException
import java.util.concurrent.ConcurrentLinkedQueue

import scala.collection.JavaConverters._

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.scalatest.time.SpanSugar.convertIntToGrainOfTime

import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.operation.HiveJDBCTestHelper

class TrinoStatementCompletionSuite extends HiveJDBCTestHelper {

  private val engine = TrinoSqlEngine()
  private var server: HttpServer = _
  private def serverUrl: String = s"http://127.0.0.1:${server.getAddress.getPort}"
  override protected def jdbcUrl: String =
    s"jdbc:hive2://${engine.frontendServices.head.connectionUrl}/;"

  private val post = "POST /v1/statement"
  private val requests = new ConcurrentLinkedQueue[String]()
  @volatile private var responses = Map.empty[String, String]
  private def requestLog: List[String] = requests.asScala.toList

  private val columns =
    """"columns":[{"name":"rows","type":"bigint",""" +
      """"typeSignature":{"rawType":"bigint","arguments":[]}}]"""
  private val insert = """"updateType":"INSERT","updateCount":1"""
  private val countRow = page("RUNNING", columns, insert, """"data":[[1]]""")
  private val finishing = page("FINISHING")
  private val commitFailure = "test commit failed"
  private val failed = page("FAILED", s""""error":{"message":"$commitFailure"}""")
  private val insertSql = "INSERT INTO t VALUES (1)"

  override def beforeAll(): Unit = {
    super.beforeAll()
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/",
      (exchange: HttpExchange) => {
        val path = exchange.getRequestURI.getPath
        val request = s"${exchange.getRequestMethod} $path"
        requests.add(request)
        try {
          responses.get(request) match {
            case Some(body) =>
              val bytes = body.getBytes(UTF_8)
              exchange.getResponseHeaders.set("Content-Type", "application/json")
              exchange.sendResponseHeaders(HTTP_OK, bytes.length)
              exchange.getResponseBody.write(bytes)
            case None
                if exchange.getRequestMethod == "DELETE" && responses.contains(s"GET $path") =>
              exchange.sendResponseHeaders(HTTP_NO_CONTENT, -1)
            case None => exchange.sendResponseHeaders(HTTP_NOT_FOUND, -1)
          }
        } finally {
          exchange.close()
        }
      })
    server.start()

    engine.initialize(KyuubiConf()
      .set(FRONTEND_BIND_HOST, "127.0.0.1")
      .set(FRONTEND_THRIFT_BINARY_BIND_PORT, 0)
      .set(ENGINE_TRINO_CONNECTION_URL, serverUrl)
      .set(ENGINE_TRINO_CONNECTION_CATALOG, "memory")
      .set(ENGINE_TRINO_OPERATION_INCREMENTAL_COLLECT, true)
      .set(ENGINE_TRINO_SHOW_PROGRESS, false))
    engine.start()
  }

  override def afterAll(): Unit = {
    try {
      engine.stop()
    } finally {
      if (server != null) {
        server.stop(0)
      }
      super.afterAll()
    }
  }

  private def page(state: String, fields: String*): String =
    (s""""stats":{"state":"$state"}""" +: fields).mkString(",")

  private def script(pages: String*): Unit = {
    requests.clear()
    responses = pages.zipWithIndex.map { case (fields, index) =>
      val request = if (index == 0) post else s"GET /page/$index"
      val next =
        if (index + 1 == pages.size) "" else s""""nextUri":"$serverUrl/page/${index + 1}","""
      request -> s"""{"id":"test_query","infoUri":"$serverUrl/ui/query.html",$next$fields}"""
    }.toMap
  }

  Seq(
    "immediately after the count row" -> Seq(countRow, failed),
    "after an empty FINISHING page" -> Seq(page("RUNNING", columns), countRow, finishing, failed))
    .foreach { case (timing, pages) =>
      test(s"executeUpdate reports an INSERT failure $timing") {
        script(pages: _*)
        withJdbcStatement() { statement =>
          val error = intercept[SQLException](statement.executeUpdate(insertSql))
          assert(error.getMessage.contains(commitFailure))
        }
      }
    }

  test("executeUpdate waits for the final INSERT status before returning") {
    script(countRow, finishing, page("FINISHED", insert))
    withJdbcStatement() { statement =>
      statement.executeUpdate(insertSql)
      assert(requestLog.contains("GET /page/2"))
    }
  }

  test("closing an unread SELECT cancels the query without draining it") {
    val rowPage = page("RUNNING", columns, """"data":[[1]]""")
    script(rowPage, rowPage, rowPage, page("FINISHED"))
    withJdbcStatement() { statement =>
      val results = statement.executeQuery("SELECT * FROM t")
      assert(!requestLog.contains("GET /page/3"))
      results.close()
      eventually(timeout(5.seconds)) {
        assert(requestLog.exists(_.startsWith("DELETE /page/")))
      }
    }
  }
}
