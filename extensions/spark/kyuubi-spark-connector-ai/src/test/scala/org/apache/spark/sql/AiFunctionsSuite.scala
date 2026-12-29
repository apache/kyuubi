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

package org.apache.spark.sql

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}
import java.net.InetSocketAddress
import java.net.http.HttpTimeoutException
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.{Collections, Locale}
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReferenceArray}

import scala.jdk.CollectionConverters._
import scala.util.Try

import com.fasterxml.jackson.core.StreamReadConstraints
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.logging.log4j.Level
import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.ApplyFunctionExpression
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode.{FALLBACK, NO_CODEGEN}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.functions.{call_function, col}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, DataType, IntegerType, StringType, StructField, StructType, VariantType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.UTF8String

import org.apache.kyuubi.spark.connector.ai._

class AiFunctionsSuite extends QueryTest with SharedSparkSession {

  private val mapper = new ObjectMapper()

  private case class RecordedRequest(
      path: String,
      headers: Map[String, String],
      body: String,
      json: JsonNode)

  private case class MockResponse(
      status: Int,
      body: String,
      headers: Map[String, String] = Map.empty,
      beforeBody: () => Unit = () => ())

  private class MockLlmServer(handler: RecordedRequest => MockResponse, parallelism: Int) {
    private val executor = Executors.newFixedThreadPool(parallelism)
    private val server: HttpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    val requests: CopyOnWriteArrayList[RecordedRequest] = new CopyOnWriteArrayList()

    server.createContext(
      "/",
      (exchange: HttpExchange) => {
        val bodyBytes = exchange.getRequestBody.readAllBytes()
        val bodyStr = new String(bodyBytes, StandardCharsets.UTF_8)
        val headers = exchange.getRequestHeaders.asScala.map { case (k, v) =>
          k.toLowerCase -> v.asScala.mkString(",")
        }.toMap
        val json =
          try {
            mapper.readTree(bodyStr)
          } catch {
            case _: Exception => null
          }
        val recorded = RecordedRequest(exchange.getRequestURI.getPath, headers, bodyStr, json)
        requests.add(recorded)
        val resp = handler(recorded)
        resp.headers.foreach { case (k, v) => exchange.getResponseHeaders.add(k, v) }
        exchange.getResponseHeaders.add("Content-Type", "application/json; charset=utf-8")
        val respBytes = resp.body.getBytes(StandardCharsets.UTF_8)
        exchange.sendResponseHeaders(resp.status, respBytes.length)
        val os = exchange.getResponseBody
        try {
          os.flush()
          resp.beforeBody()
          os.write(respBytes)
        } finally {
          os.close()
        }
      })
    server.setExecutor(executor)
    server.start()

    def baseUrl: String = s"http://127.0.0.1:${server.getAddress.getPort}"

    // Like OPENAI_BASE_URL, it includes the version, unlike ANTHROPIC_BASE_URL
    def openAiBaseUrl: String = s"$baseUrl/v1"

    def requestCount: Int = requests.size()

    def recordedRequests: Seq[RecordedRequest] = requests.asScala.toSeq

    def clearRequests(): Unit = requests.clear()

    def stop(): Unit = {
      server.stop(0)
      executor.shutdownNow()
    }
  }

  /** Returns the instructions, if any, and the user message. */
  private def promptOf(req: RecordedRequest): String = {
    val messages = req.json.get("messages").elements().asScala.toSeq
    val instructions =
      if (req.path == "/v1/messages") {
        Option(req.json.get("system")).toSeq
      } else {
        messages.init.map { message =>
          assert(message.get("role").asText() === "system")
          message.get("content")
        }
      }
    assert(messages.last.get("role").asText() === "user")
    assert(messages.size === (if (req.path == "/v1/messages") 1 else instructions.size + 1))
    (instructions :+ messages.last.get("content")).map(_.asText()).mkString("\n")
  }

  private def openAiResponse(content: String): String = {
    val root = mapper.createObjectNode()
    root.put("id", "chatcmpl-test")
    root.put("model", "gpt-4o-mini")
    val choice = root.putArray("choices").addObject()
    val message = choice.putObject("message")
    message.put("role", "assistant")
    message.put("content", content)
    message.putNull("refusal")
    mapper.writeValueAsString(root)
  }

  private def anthropicResponse(text: String): String = {
    val root = mapper.createObjectNode()
    root.put("id", "msg-test")
    root.put("model", "claude-3-5-sonnet-latest")
    val block = root.putArray("content").addObject()
    block.put("type", "text")
    block.put("text", text)
    mapper.writeValueAsString(root)
  }

  private def withMockServer(handler: RecordedRequest => MockResponse, parallelism: Int = 1)(
      f: MockLlmServer => Unit): Unit = {
    val server = new MockLlmServer(handler, parallelism)
    try {
      f(server)
    } finally {
      server.stop()
      AiClientRegistry.clear()
    }
  }

  private def catalogConfs(
      catalogName: String,
      options: Map[String, String]): Seq[(String, String)] = {
    val base = Seq(s"spark.sql.catalog.$catalogName" -> classOf[AiFunctionCatalog].getName)
    base ++ options.map { case (k, v) => s"spark.sql.catalog.$catalogName.$k" -> v }
  }

  private def withAiCatalog(
      catalogName: String,
      options: Map[String, String])(f: => Unit): Unit = {
    withSQLConf(catalogConfs(catalogName, options): _*) {
      try {
        f
      } finally {
        spark.sessionState.catalogManager.reset()
      }
    }
  }

  private def variantResult(version: String, response: String): String =
    s"""{"response":$response,"metadata":{"version":"$version"},"error_message":null}"""

  private def variantError(version: String, message: String): String =
    s"""{"response":null,"metadata":{"version":"$version"},"error_message":"$message"}"""

  /** Checks an expression of VARIANT type against the expected JSON. */
  private def checkVariant(expression: String, expected: String): Unit = {
    val actual = sql(s"SELECT to_json($expression)").collect().head.getString(0)
    assert(mapper.readTree(actual) === mapper.readTree(expected), s"Actual: $actual")
  }

  private def withMockCatalog(
      reply: String => String,
      options: Map[String, String] = Map.empty)(f: MockLlmServer => Unit): Unit = {
    withMockServer { req =>
      val prompt = promptOf(req)
      MockResponse(200, openAiResponse(reply(prompt)))
    } { server =>
      val baseOptions = Map(
        "provider" -> "openai",
        "model" -> "test-model",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k")
      withAiCatalog("llm", baseOptions ++ options)(f(server))
    }
  }

  private def findCause[T <: Throwable](t: Throwable)(implicit ct: scala.reflect.ClassTag[T]): T = {
    var current = t
    while (current != null) {
      if (ct.runtimeClass.isInstance(current)) {
        return current.asInstanceOf[T]
      }
      current = current.getCause
    }
    fail(s"Expected cause of type ${ct.runtimeClass.getName} in chain, got: $t")
  }

  test("all AI functions with OpenAI provider and exact prompts") {
    val zhTwCoffee = new String(Array(0x6211, 0x559C, 0x6B61, 0x5496, 0x5561), 0, 5)
    withMockServer { req =>
      assert(req.path === "/v1/chat/completions")
      assert(req.headers("authorization") === "Bearer test-openai-key")
      assert(req.json.get("model").asText() === "gpt-4o-mini")
      assert(!req.json.has("seed"))
      val prompt = promptOf(req)
      val reply =
        if (prompt.startsWith(
            "Classify the text in the user message into one of the following labels:")) {
          assert(
            prompt ===
              "Classify the text in the user message into one of the following labels: " +
              "[positive, negative, neutral, mixed]\n" +
              "Output only the label.\n" +
              "I love Kyuubi")
          "Positive"
        } else if (prompt.startsWith("Classify the text in the user message with")) {
          assert(
            prompt ===
              "Classify the text in the user message with the best matching label " +
              "from the following JSON encoded labels.\n" +
              "Labels: [\"spam\",\"not spam\"]\n" +
              "Output a JSON array of objects " +
              "with the key \"value\" set to the exact label name.\n" +
              "Output an empty JSON array if none of the labels applies.\n" +
              "Output only the JSON.\n" +
              "Do not output a code block for the JSON.\n" +
              "Buy now!")
          """[{"value":"spam"}]"""
        } else if (prompt.startsWith("Extract the fields")) {
          assert(
            prompt ===
              "Extract the fields of the JSON encoded schema from the text in the user message.\n" +
              "Schema: [\"name\",\"age\",\"missing\"]\n" +
              "Output a JSON object in this format, " +
              "with each <type> replaced by a value of the type:\n" +
              "{\"name\": <string>, \"age\": <string>, \"missing\": <string>}\n" +
              "Output null for the value of a field that is not in the text.\n" +
              "Output only the JSON.\n" +
              "Do not output a code block for the JSON.\n" +
              "John is 25 years old")
          """{"name":"John","age":25,"missing":null}"""
        } else if (prompt.startsWith("Fix the grammar of the text in the user message.")) {
          assert(
            prompt ===
              "Fix the grammar of the text in the user message.\n" +
              "Output only the text.\n" +
              "I are happy.")
          "I am happy."
        } else if (prompt.startsWith("Mask the values")) {
          assert(
            prompt ===
              "Mask the values for each of the JSON encoded labels " +
              "in the text in the user message.\n" +
              "Labels: [\"PHONE_NUMBER\",\"STREET_ADDRESS\"]\n" +
              "Replace each value with its label in square brackets, such as [NAME].\n" +
              "Only if a label has multiple different values, " +
              "number them in order of appearance, " +
              "such as [NAME_1] and [NAME_2], and use the same number for the same value.\n" +
              "Do not change the rest of the text.\n" +
              "Output only the masked text.\n" +
              "Contact 555-1234 at 123 Main St.")
          "Contact [PHONE_NUMBER] at [STREET_ADDRESS]."
        } else if (prompt.startsWith("Summarize the text in the user message.")) {
          assert(
            prompt ===
              "Summarize the text in the user message.\n" +
              "Use at most 50 words.\n" +
              "Output only the summary.\n" +
              "Long text")
          "Text"
        } else if (prompt.startsWith(
            "Translate the text in the user message to the language specified.")) {
          assert(
            prompt ===
              "Translate the text in the user message to the language specified.\n" +
              "The language is encoded as a JSON string.\n" +
              "Output only the translated text.\n" +
              "Language: \"zh-TW\"\n" +
              "I like coffee")
          zhTwCoffee
        } else {
          assert(prompt === "Describe Kyuubi")
          "Distributed SQL gateway"
        }
      MockResponse(200, openAiResponse(reply))
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "test-openai-key")
      withAiCatalog("llm", opts) {
        checkAnswer(
          sql("SELECT llm.ai.ai_analyze_sentiment('I love Kyuubi')"),
          Row("positive"))
        checkVariant(
          """llm.ai.ai_classify('Buy now!', '["spam", "not spam"]')""",
          variantResult("2.1", """[{"value":"spam"}]"""))
        checkVariant(
          """llm.ai.ai_extract('John is 25 years old', '["name", "age", "missing"]')""",
          variantResult(
            "2.1",
            """{"name":{"value":"John"},"age":{"value":"25"},"missing":{"value":null}}"""))
        checkAnswer(
          sql("SELECT llm.ai.ai_fix_grammar('I are happy.')"),
          Row("I am happy."))
        checkAnswer(
          sql("SELECT llm.ai.ai_gen('Describe Kyuubi')"),
          Row("Distributed SQL gateway"))
        checkVariant(
          "llm.ai.ai_mask('Contact 555-1234 at 123 Main St.', " +
            "array('phone_number', 'STREET_ADDRESS'))",
          variantResult("2.0", "\"Contact [PHONE_NUMBER] at [STREET_ADDRESS].\""))
        checkAnswer(sql("SELECT llm.ai.ai_summarize('Long text')"), Row("Text"))
        checkAnswer(
          sql("SELECT llm.ai.ai_translate('I like coffee', 'zh-TW')"),
          Row(zhTwCoffee))

        assert(server.requestCount === 8)
      }
    }
  }

  test("all AI functions with Anthropic provider") {
    withMockServer { req =>
      assert(req.path === "/v1/messages")
      assert(req.headers("x-api-key") === "test-anthropic-key")
      assert(req.headers("anthropic-version") === "2023-06-01")
      assert(req.json.get("model").asText() === "claude-3-5-sonnet-latest")
      assert(req.json.get("max_tokens").asInt() === 4096)
      val prompt = promptOf(req)
      val reply =
        if (prompt.contains("[positive, negative, neutral, mixed]")) "negative"
        else if (prompt.contains("Labels: [\"urgent\"")) """[{"value":"urgent"}]"""
        else if (prompt.contains("Schema: [\"date\"]")) "{}"
        else if (prompt.contains("Fix the grammar")) "She does not know."
        else if (prompt.startsWith("Mask the values")) "Email [EMAIL_ADDRESS]"
        else if (prompt.startsWith("Summarize")) "Summary"
        else if (prompt.contains("Language: \"es\"")) "Me gusta el cafe"
        else "Paris"
      MockResponse(200, anthropicResponse(reply))
    } { server =>
      val opts = Map(
        "provider" -> "anthropic",
        "model" -> "claude-3-5-sonnet-latest",
        "anthropic.baseUrl" -> server.baseUrl,
        "anthropic.apiKey" -> "test-anthropic-key")
      withAiCatalog("claude", opts) {
        checkAnswer(sql("SELECT claude.ai.ai_analyze_sentiment('I am sad')"), Row("negative"))
        checkVariant(
          """claude.ai.ai_classify('Now!', '["urgent", "not urgent"]')""",
          variantResult("2.1", """[{"value":"urgent"}]"""))
        checkVariant(
          """claude.ai.ai_extract('No date here', '["date"]')""",
          variantResult("2.1", """{"date":{"value":null}}"""))
        checkAnswer(
          sql("SELECT claude.ai.ai_fix_grammar('She dont know.')"),
          Row("She does not know."))
        checkAnswer(
          sql("SELECT claude.ai.ai_gen('Capital of France?')"),
          Row("Paris"))
        checkVariant(
          "claude.ai.ai_mask('Email a@b.com', array('EMAIL_ADDRESS'))",
          variantResult("2.0", "\"Email [EMAIL_ADDRESS]\""))
        checkAnswer(sql("SELECT claude.ai.ai_summarize('Long text')"), Row("Summary"))
        checkAnswer(
          sql("SELECT claude.ai.ai_translate('I like coffee', 'es')"),
          Row("Me gusta el cafe"))
      }
    }
  }

  test("instructions are sent as the system prompt") {
    def check(provider: String, baseUrl: MockLlmServer => String, reply: String => String): Unit =
      withMockServer(_ => MockResponse(200, reply("ok"))) { server =>
        val opts = Map(
          "provider" -> provider,
          "model" -> "m",
          s"$provider.baseUrl" -> baseUrl(server),
          s"$provider.apiKey" -> "k")
        withAiCatalog("llm", opts) {
          def requestOf(expression: String): (Option[String], String) = {
            server.clearRequests()
            checkAnswer(sql(s"SELECT llm.ai.$expression"), Row("ok"))
            assert(server.requestCount === 1)
            val json = server.recordedRequests.head.json
            val messages = json.get("messages").elements().asScala.toSeq
            val system = messages.filter(_.get("role").asText() == "system").map(_.get("content"))
            val user = messages.filter(_.get("role").asText() == "user").map(_.get("content"))
            assert(user.size === 1)
            ((system ++ Option(json.get("system"))).headOption.map(_.asText()), user.head.asText())
          }

          assert(requestOf("ai_gen('hi')") === ((None, "hi")))
          // The same text with other instructions must not be answered from the cache.
          Seq("es", "fr").foreach { language =>
            val (system, user) = requestOf(s"ai_translate('hi', '$language')")
            assert(system.exists(_.endsWith(s"""Language: "$language"""")))
            assert(user === "hi")
          }
        }
      }

    check("openai", _.openAiBaseUrl, openAiResponse)
    check("anthropic", _.baseUrl, anthropicResponse)
  }

  test("blank text is not sent to the provider") {
    withMockCatalog(_ => fail("Unexpected request")) { server =>
      Seq("", " \n").foreach { text =>
        checkAnswer(sql(s"SELECT llm.ai.ai_analyze_sentiment('$text')"), Row(null))
        checkAnswer(sql(s"SELECT llm.ai.ai_fix_grammar('$text')"), Row(text))
        checkAnswer(sql(s"SELECT llm.ai.ai_summarize('$text')"), Row(text))
        checkAnswer(sql(s"SELECT llm.ai.ai_translate('$text', 'es')"), Row(text))
        checkVariant(
          s"""llm.ai.ai_classify('$text', '["a", "b"]')""",
          variantResult("2.1", "[]"))
        checkVariant(
          s"""llm.ai.ai_extract('$text', '["a"]', map('enableConfidenceScores', 'true'))""",
          variantResult("2.1", """{"a":{"value":null,"confidence_score":null}}"""))
      }
      checkVariant("llm.ai.ai_mask('')", variantResult("2.0", "null"))
      checkVariant("llm.ai.ai_mask(' ')", variantResult("2.0", "\" \""))
      assert(server.requestCount === 0)
    }
  }

  test("per-function model overrides") {
    withMockServer { req =>
      val model = req.json.get("model").asText()
      val prompt = promptOf(req)
      val reply =
        if (prompt.startsWith("Classify the text in the user message into")) {
          if (model == "sentiment-model") "mixed" else model
        } else if (prompt.startsWith("Classify")) s"""[{"value":"$model"}]"""
        else if (prompt.startsWith("Extract")) s"""{"model":"$model"}"""
        else model
      MockResponse(200, openAiResponse(reply))
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "default-model",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k",
        "ai_analyze_sentiment.model" -> "sentiment-model",
        "ai_classify.model" -> "classify-model",
        "ai_extract.model" -> "extract-model",
        "ai_fix_grammar.model" -> "grammar-model",
        "ai_gen.model" -> "gen-model",
        "ai_mask.model" -> "mask-model",
        "ai_summarize.model" -> "summarize-model",
        "ai_translate.model" -> "translate-model")
      withAiCatalog("llm", opts) {
        checkAnswer(sql("SELECT llm.ai.ai_analyze_sentiment('x')"), Row("mixed"))
        checkVariant(
          """llm.ai.ai_classify('x', '["classify-model", "other"]')""",
          variantResult("2.1", """[{"value":"classify-model"}]"""))
        checkVariant(
          """llm.ai.ai_extract('x', '["model"]')""",
          variantResult("2.1", """{"model":{"value":"extract-model"}}"""))
        checkAnswer(sql("SELECT llm.ai.ai_fix_grammar('x')"), Row("grammar-model"))
        checkAnswer(sql("SELECT llm.ai.ai_gen('x')"), Row("gen-model"))
        checkVariant(
          "llm.ai.ai_mask('x', array('NAME'))",
          variantResult("2.0", "\"mask-model\""))
        checkAnswer(sql("SELECT llm.ai.ai_summarize('x')"), Row("summarize-model"))
        checkAnswer(sql("SELECT llm.ai.ai_translate('x', 'fr')"), Row("translate-model"))
      }
    }
  }

  test("NULL arguments do not send requests") {
    withMockServer { _ =>
      MockResponse(200, openAiResponse("should-not-be-called"))
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k")
      withAiCatalog("llm", opts) {
        checkAnswer(sql("SELECT llm.ai.ai_analyze_sentiment(NULL)"), Row(null))
        checkAnswer(sql("SELECT llm.ai.ai_analyze_sentiment(CAST(NULL AS STRING))"), Row(null))
        Seq(
          """ai_classify(NULL, '["a", "b"]')""" -> "2.1",
          "ai_classify('hi', NULL)" -> "2.1",
          """ai_classify(CAST(NULL AS VARIANT), '["a", "b"]')""" -> "2.1",
          """ai_extract(NULL, '["a"]')""" -> "2.1",
          "ai_extract('hi', NULL)" -> "2.1",
          "ai_mask(NULL)" -> "2.0",
          "ai_mask('', array('NAME'))" -> "2.0").foreach { case (call, version) =>
          checkVariant(s"llm.ai.$call", variantResult(version, "null"))
        }
        checkAnswer(sql("SELECT llm.ai.ai_fix_grammar(NULL)"), Row(null))
        checkAnswer(sql("SELECT llm.ai.ai_gen(NULL)"), Row(null))
        checkAnswer(sql("SELECT llm.ai.ai_summarize(NULL)"), Row(null))
        checkAnswer(sql("SELECT llm.ai.ai_summarize(NULL, 10)"), Row(null))
        checkAnswer(sql("SELECT llm.ai.ai_summarize('hi', CAST(NULL AS INT))"), Row(null))
        checkAnswer(sql("SELECT llm.ai.ai_translate(NULL, 'en')"), Row(null))
        checkAnswer(sql("SELECT llm.ai.ai_translate('hi', NULL)"), Row(null))
        assert(server.requestCount === 0)
      }
    }
  }

  test("literal NULL options use the defaults") {
    withMockCatalog(prompt => if (prompt.startsWith("Extract")) "{}" else "[]") { _ =>
      checkVariant(
        """llm.ai.ai_classify('x', '["a","b"]', NULL)""",
        variantResult("2.1", "[]"))
      checkVariant(
        """llm.ai.ai_extract('x', '["a"]', NULL)""",
        variantResult("2.1", """{"a":{"value":null}}"""))
      checkVariant(
        "llm.ai.ai_mask('x', array('NAME'), NULL)",
        variantResult("2.0", "\"[]\""))
    }
  }

  test("invalid options fail even when content, labels or schema are NULL") {
    withMockCatalog(_ => "[]") { server =>
      Seq(
        """ai_classify(NULL, '["a","b"]', map('version','1.0'))""",
        "ai_classify(CAST(NULL AS VARIANT), NULL, map('version','1.0'))",
        "ai_extract(NULL, NULL, map('version','1.0'))",
        "ai_extract(CAST(NULL AS VARIANT), NULL, map('version','1.0'))",
        "ai_mask(NULL, map('version','1.0'))").foreach { call =>
        val e = intercept[Exception](sql(s"SELECT llm.ai.$call").collect())
        assert(findCause[IllegalArgumentException](e).getMessage.contains("Version 1.0"))
      }
      val unknown = intercept[Exception] {
        sql("SELECT llm.ai.ai_extract('x', NULL, map('unknown','true'))").collect()
      }
      assert(findCause[IllegalArgumentException](unknown).getMessage.contains("Option 'unknown'"))
      assert(server.requestCount === 0)
    }
  }

  test("type validation and coercion") {
    withMockServer { req =>
      val prompt = promptOf(req)
      MockResponse(200, openAiResponse(if (prompt.startsWith("Classify")) "[]" else "ok"))
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k")
      withAiCatalog("llm", opts) {
        checkAnswer(sql("SELECT llm.ai.ai_gen(CAST('hello' AS VARCHAR(10)))"), Row("ok"))
        checkVariant(
          """llm.ai.ai_classify(CAST('hello' AS VARCHAR(10)), '["a", "b"]')""",
          variantResult("2.1", "[]"))

        intercept[AnalysisException] {
          sql("SELECT llm.ai.ai_gen(123)").collect()
        }
        intercept[AnalysisException] {
          sql("SELECT llm.ai.ai_gen('a', 'b')").collect()
        }
        Seq(
          "ai_classify('a')",
          "ai_classify(1, 'b')",
          "ai_classify('a', array('b', 'c'))",
          "ai_classify('a', 'b', 'c')",
          "ai_extract('a', array('b'))",
          "ai_mask('a', 'NAME')",
          "ai_mask('a', map('version', 1))",
          "ai_summarize('a', 'b')").foreach { call =>
          intercept[AnalysisException](sql(s"SELECT llm.ai.$call").collect())
        }
        intercept[AnalysisException] {
          sql("SELECT llm.ai.ai_translate('a')").collect()
        }
      }
    }
  }

  test("produceResult and non-determinism, with and without codegen") {
    val counter = new AtomicInteger(0)
    withMockServer { _ =>
      MockResponse(200, openAiResponse(s"resp-${counter.incrementAndGet()}"))
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k",
        "cache.maxSize" -> "0")
      withAiCatalog("llm", opts) {
        Seq(true, false).foreach { codegenEnabled =>
          val factoryMode = if (codegenEnabled) FALLBACK else NO_CODEGEN
          withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegenEnabled.toString,
            SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode.toString) {
            val df = sql("SELECT llm.ai.ai_gen('hello')")
            val project = df.queryExecution.executedPlan.collectFirst {
              case p: ProjectExec => p
            }
            assert(project.isDefined)
            val expr = project.get.projectList.head
            assert(!expr.deterministic, "AI function expression must be non-deterministic")
            assert(
              expr.find(_.isInstanceOf[ApplyFunctionExpression]).isDefined,
              s"Expected ApplyFunctionExpression, got: $expr")
            val result = df.collect().head.getString(0)
            assert(result.startsWith("resp-"))
          }
        }
      }
    }
  }

  test("bind returns an implementation for each signature") {
    val config = AiConfig(
      provider = AiProvider.OpenAi,
      model = "m",
      baseUrl = "http://127.0.0.1:8080",
      apiKeySpec = "k")
    val classify = new AiClassify(config)
    val extract = new AiExtract(config)
    val mask = new AiMask(config)
    val summarize = new AiSummarize(config)
    val options = AiFunctions.STRING_MAP_TYPE
    val array = AiFunctions.STRING_ARRAY_TYPE
    Seq[(UnboundFunction, Seq[DataType], Class[_])](
      (classify, Seq(StringType, StringType), classOf[AiClassifyStringBound]),
      (classify, Seq(StringType, StringType, options), classOf[AiClassifyStringWithOptionsBound]),
      (classify, Seq(VariantType, StringType), classOf[AiClassifyVariantBound]),
      (classify, Seq(VariantType, StringType, options), classOf[AiClassifyVariantWithOptionsBound]),
      (extract, Seq(StringType, StringType), classOf[AiExtractStringBound]),
      (extract, Seq(StringType, StringType, options), classOf[AiExtractStringWithOptionsBound]),
      (extract, Seq(VariantType, StringType), classOf[AiExtractVariantBound]),
      (extract, Seq(VariantType, StringType, options), classOf[AiExtractVariantWithOptionsBound]),
      (mask, Seq(StringType), classOf[AiMaskContentBound]),
      (mask, Seq(StringType, array), classOf[AiMaskWithClassifiersBound]),
      (mask, Seq(StringType, options), classOf[AiMaskWithOptionsBound]),
      (mask, Seq(StringType, array, options), classOf[AiMaskWithClassifiersAndOptionsBound]),
      (summarize, Seq(StringType), classOf[AiSummarizeContentBound]),
      (summarize, Seq(StringType, IntegerType), classOf[AiSummarizeWithMaxWordsBound])).foreach {
      case (function, types, expected) =>
        val bound = function.bind(StructType(types.zipWithIndex.map { case (dataType, i) =>
          StructField(s"_$i", dataType)
        }))
        assert(bound.getClass === expected)
        assert(bound.inputTypes().toSeq === types)
        // Spark looks up the method in the class itself
        expected.getDeclaredMethod("produceResult", classOf[InternalRow])
    }
  }

  test("bound functions serialization, equals, hashCode, and canonicalName") {
    val config1 = AiConfig(
      provider = AiProvider.OpenAi,
      model = "gpt-4o-mini",
      baseUrl = "http://127.0.0.1:8080",
      apiKeySpec = "secret-1")
    val config2 = config1.copy(model = "gpt-4o")

    val oneString = StructType(Seq(StructField("_0", StringType)))
    val twoStrings = StructType(Seq(StructField("_0", StringType), StructField("_1", StringType)))
    val stringAndArray = StructType(
      Seq(StructField("_0", StringType), StructField("_1", ArrayType(StringType))))
    val variantAndString = StructType(
      Seq(StructField("_0", VariantType), StructField("_1", StringType)))
    assert(
      new AiClassify(config1).bind(twoStrings) !== new AiClassify(config1).bind(variantAndString))

    val boundPairs = Seq(
      (
        new AiAnalyzeSentiment(config1).bind(oneString),
        new AiAnalyzeSentiment(config1).bind(oneString),
        new AiAnalyzeSentiment(config2).bind(oneString)),
      (
        new AiClassify(config1).bind(twoStrings),
        new AiClassify(config1).bind(twoStrings),
        new AiClassify(config2).bind(twoStrings)),
      (
        new AiExtract(config1).bind(twoStrings),
        new AiExtract(config1).bind(twoStrings),
        new AiExtract(config2).bind(twoStrings)),
      (
        new AiFixGrammar(config1).bind(oneString),
        new AiFixGrammar(config1).bind(oneString),
        new AiFixGrammar(config2).bind(oneString)),
      (
        new AiGen(config1).bind(oneString),
        new AiGen(config1).bind(oneString),
        new AiGen(config2).bind(oneString)),
      (
        new AiMask(config1).bind(stringAndArray),
        new AiMask(config1).bind(stringAndArray),
        new AiMask(config2).bind(stringAndArray)),
      (
        new AiSimilarity(config1.copy(similarityModel = Some("m"))).bind(twoStrings),
        new AiSimilarity(config1.copy(similarityModel = Some("m"))).bind(twoStrings),
        new AiSimilarity(config1.copy(similarityModel = Some("n"))).bind(twoStrings)),
      (
        new AiSummarize(config1).bind(oneString),
        new AiSummarize(config1).bind(oneString),
        new AiSummarize(config2).bind(oneString)),
      (
        new AiTranslate(config1).bind(twoStrings),
        new AiTranslate(config1).bind(twoStrings),
        new AiTranslate(config2).bind(twoStrings)))

    boundPairs.foreach { case (b1, b1Copy, b2) =>
      assert(b1 === b1Copy)
      assert(b1.hashCode() === b1Copy.hashCode())
      assert(b1.canonicalName() === b1Copy.canonicalName())
      assert(b1 !== b2)
      assert(b1.isDeterministic() === (b1.name() == AiFunctions.AI_SIMILARITY))
      assert(b1.isResultNullable)

      val baos = new ByteArrayOutputStream()
      val oos = new ObjectOutputStream(baos)
      oos.writeObject(b1)
      oos.close()
      val ois = new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray))
      val deserialized = ois.readObject()
      ois.close()
      assert(deserialized === b1)
    }

    withMockServer { _ => MockResponse(200, openAiResponse("after-serde")) } { server =>
      val liveConfig = config1.copy(baseUrl = server.openAiBaseUrl)
      val bound = new AiGen(liveConfig).bind(oneString).asInstanceOf[AiGenBound]
      val baos = new ByteArrayOutputStream()
      val oos = new ObjectOutputStream(baos)
      oos.writeObject(bound)
      oos.close()
      val ois = new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray))
      val deserialized = ois.readObject().asInstanceOf[AiGenBound]
      ois.close()
      assert(
        deserialized.produceResult(InternalRow(UTF8String.fromString("ping"))) ===
          UTF8String.fromString("after-serde"))
    }
  }

  test("API key redaction and file/env secret resolution") {
    val secretValue = "sk-super-secret-value-12345"
    val tempKeyFile = Files.createTempFile("kyuubi-ai-key", ".txt")
    Files.writeString(tempKeyFile, s"  $secretValue\n", StandardCharsets.UTF_8)

    try {
      withMockServer { req =>
        assert(req.headers("authorization") === s"Bearer $secretValue")
        MockResponse(200, openAiResponse("secret-ok"))
      } { server =>
        val opts = Map(
          "provider" -> "openai",
          "model" -> "gpt-4o-mini",
          "openai.baseUrl" -> server.openAiBaseUrl,
          "openai.apiKey" -> s"file:${tempKeyFile.toAbsolutePath}")
        withAiCatalog("llm", opts) {
          val df = sql("SELECT llm.ai.ai_gen('hello')")
          val explained = df.queryExecution.toString
          assert(!explained.contains(secretValue))
          checkAnswer(df, Row("secret-ok"))
        }
      }

      val directConfig = AiConfig(
        provider = AiProvider.OpenAi,
        model = "gpt-4o-mini",
        baseUrl = "http://127.0.0.1:8080",
        apiKeySpec = secretValue)
      assert(!directConfig.toString.contains(secretValue))
      assert(directConfig.toString.contains("<redacted>"))
      assert(directConfig.copy(baseUrl = "https://user:pass@example.com/v1").toString
        .contains("baseUrl=https://<redacted>@example.com/v1,"))

      val missingEnvConfig = directConfig.copy(apiKeySpec = "env:KYUUBI_NON_EXISTENT_AI_KEY_VAR")
      intercept[AiFunctionException] {
        missingEnvConfig.resolveApiKey()
      }

      val missingFileConfig = directConfig.copy(apiKeySpec = "file:/nonexistent/kyuubi/key/path")
      intercept[AiFunctionException] {
        missingFileConfig.resolveApiKey()
      }
    } finally {
      Files.deleteIfExists(tempKeyFile)
    }
  }

  test("malformed API keys are absent from the exception chain") {
    withMockServer(_ => MockResponse(200, "{}")) { server =>
      val secret = "test-secret"
      for {
        provider <- Seq(AiProvider.OpenAi, AiProvider.Anthropic)
        cacheSize <- Seq(0L, 1024L)
      } {
        val config = testConfig(provider, server).copy(
          apiKeySpec = s"$secret\nsecond-line",
          cacheMaxSizeBytes = cacheSize)
        val e = intercept[AiFunctionException](AiClientRegistry.get(config).generate("hi"))
        assert(e.affectsAllRows)
        Iterator.iterate(e: Throwable)(_.getCause).takeWhile(_ != null).foreach { cause =>
          assert(!cause.toString.contains(secret))
        }
      }
      assert(server.requestCount === 0)
    }
  }

  test("API key is redacted in SET output with the documented pattern") {
    val pattern = "(?i)secret|password|token|access[.]?key|credential|api[.]?key"
    Seq(AiConfig.OPTION_OPENAI_API_KEY, AiConfig.OPTION_ANTHROPIC_API_KEY).foreach { option =>
      val key = s"spark.sql.catalog.llm.$option"
      withSQLConf(key -> "sk-do-not-leak", "spark.redaction.regex" -> pattern) {
        Seq(s"SET $key", "SET").foreach { statement =>
          val values = sql(statement).collect().filter(_.getString(0) == key).map(_.getString(1))
          assert(values.length === 1)
          assert(!values.head.contains("sk-do-not-leak"))
        }
      }
    }
  }

  test("completion cache deduplicates identical prompts and can be disabled") {
    val calls = new AtomicInteger(0)
    withMockServer { _ =>
      MockResponse(200, openAiResponse(s"val-${calls.incrementAndGet()}"))
    } { server =>
      val cachedOpts = Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k",
        "cache.maxSize" -> "1m")
      withAiCatalog("llm_cached", cachedOpts) {
        // Use one task, because tasks do not wait for the request of each other.
        val rows = sql(
          "SELECT llm_cached.ai.ai_gen(v) FROM (SELECT /*+ COALESCE(1) */ v " +
            "FROM VALUES ('same'), ('same'), ('other') AS t(v))")
          .collect()
          .map(_.getString(0))
        assert(rows(0) === rows(1))
        assert(rows(2) !== rows(0))
        assert(server.requestCount === 2)
      }

      server.clearRequests()
      val uncachedOpts = cachedOpts + ("cache.maxSize" -> "0")
      withAiCatalog("llm_uncached", uncachedOpts) {
        val rows = sql(
          "SELECT llm_uncached.ai.ai_gen(v) FROM VALUES ('same'), ('same') AS t(v)")
          .collect()
          .map(_.getString(0))
        assert(rows(0) !== rows(1))
        assert(server.requestCount === 2)
      }
    }
  }

  test("cache is limited by the size of texts and embeddings") {
    withMockServer { req =>
      if (req.path == "/v1/embeddings") {
        val embedding = Seq.fill(1024)("1").mkString("[", ",", "]")
        MockResponse(200, s"""{"data":[{"embedding":$embedding}]}""")
      } else {
        MockResponse(200, openAiResponse("ok"))
      }
    } { server =>
      def requestCountOfTwoCalls(cacheMaxSizeBytes: Long)(call: AiClient => Unit): Int = {
        val client = AiClientRegistry.get(testConfig(AiProvider.OpenAi, server).copy(
          similarityModel = Some("emb"),
          cacheMaxSizeBytes = cacheMaxSizeBytes))
        server.clearRequests()
        call(client)
        call(client)
        server.requestCount
      }

      // 2 bytes for each character, 4 bytes for each dimension
      val text = "x" * 2048
      Seq[AiClient => Unit](_.generate(text), _.fixGrammar(text)).foreach { call =>
        assert(requestCountOfTwoCalls(4096)(call) === 2)
        assert(requestCountOfTwoCalls(8192)(call) === 1)
      }
      assert(requestCountOfTwoCalls(4096)(_.similarity("a", "b")) === 4)
      assert(requestCountOfTwoCalls(16384)(_.similarity("a", "b")) === 2)
    }
  }

  test("structured functions discard invalid completions and cache successful retries") {
    Seq(
      ("""llm.ai.ai_classify('x', '["a","b"]')""", "2.1", "[]", "[]"),
      ("""llm.ai.ai_extract('x', '["a"]')""", "2.1", "{}", """{"a":{"value":null}}""")).foreach {
      case (expression, version, reply, expected) =>
        val calls = new AtomicInteger()
        withMockCatalog(_ => if (calls.incrementAndGet() == 1) "bad" else reply) { server =>
          checkVariant(
            expression,
            variantError(version, "Failed to parse AI response: not a valid JSON"))
          checkVariant(expression, variantResult(version, expected))
          checkVariant(expression, variantResult(version, expected))
          assert(server.requestCount === 2)
        }
    }
  }

  test("HTTP retry on 429/500, no retry on 401, refusal, empty response, and malformed JSON") {
    val attempt429 = new AtomicInteger(0)
    withMockServer { _ =>
      if (attempt429.incrementAndGet() == 1) {
        MockResponse(429, """{"error":"rate_limit"}""", Map("Retry-After" -> "0"))
      } else {
        MockResponse(200, openAiResponse("recovered"))
      }
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k",
        "maxRetries" -> "2",
        "retry.initialBackoff" -> "10ms")
      withAiCatalog("llm", opts) {
        checkAnswer(sql("SELECT llm.ai.ai_gen('retry-test')"), Row("recovered"))
        assert(server.requestCount === 2)
      }
    }

    withMockServer { _ =>
      MockResponse(500, """{"error":"internal"}""")
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k",
        "maxRetries" -> "2",
        "retry.initialBackoff" -> "10ms")
      withAiCatalog("llm", opts) {
        val e = intercept[SparkException] {
          sql("SELECT llm.ai.ai_gen('fail-500')").collect()
        }
        val cause = findCause[AiFunctionException](e)
        assert(cause.getMessage.contains("HTTP status 500"))
        assert(server.requestCount === 3)
      }
    }

    val secretKey = "sk-do-not-leak"
    withMockServer { _ =>
      MockResponse(401, """{"error":"unauthorized"}""")
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> secretKey,
        "maxRetries" -> "3",
        "retry.initialBackoff" -> "10ms")
      withAiCatalog("llm", opts) {
        val e = intercept[SparkException] {
          sql("SELECT llm.ai.ai_gen('fail-401')").collect()
        }
        val cause = findCause[AiFunctionException](e)
        assert(!cause.getMessage.contains(secretKey))
        assert(server.requestCount === 1)
      }
    }

    withMockServer { req =>
      val prompt = promptOf(req)
      if (prompt == "refuse") {
        MockResponse(
          200,
          """{"id":"1","model":"m","choices":[{"message":{"content":null,"refusal":"policy"}}]}""")
      } else if (prompt == "empty") {
        MockResponse(200, """{"id":"1","model":"m","choices":[]}""")
      } else {
        MockResponse(200, openAiResponse("not-json"))
      }
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k",
        "maxRetries" -> "0")
      withAiCatalog("llm", opts) {
        val refuseErr = intercept[SparkException] {
          sql("SELECT llm.ai.ai_gen('refuse')").collect()
        }
        assert(findCause[AiFunctionException](refuseErr).getMessage.contains(
          "refused to generate response: policy"))

        val emptyErr = intercept[SparkException] {
          sql("SELECT llm.ai.ai_gen('empty')").collect()
        }
        assert(findCause[AiFunctionException](emptyErr).getMessage.contains(
          "No response from AI provider"))
      }
    }

    withMockServer { _ =>
      MockResponse(200, """{"id":"msg-1","model":"claude","content":[]}""")
    } { server =>
      val opts = Map(
        "provider" -> "anthropic",
        "model" -> "claude-3-5-sonnet-latest",
        "anthropic.baseUrl" -> server.baseUrl,
        "anthropic.apiKey" -> "k",
        "maxRetries" -> "0")
      withAiCatalog("claude", opts) {
        val emptyErr = intercept[SparkException] {
          sql("SELECT claude.ai.ai_gen('empty')").collect()
        }
        assert(findCause[AiFunctionException](emptyErr).getMessage.contains(
          "No response from AI provider"))
      }
    }
  }

  test("failed rows are reported in the result of the versioned functions") {
    val statuses = Map("bad" -> 400, "limited" -> 429, "denied" -> 401)
    withMockServer { req =>
      val prompt = promptOf(req)
      statuses.collectFirst {
        case (text, status) if prompt.endsWith(text) =>
          MockResponse(status, s"""{"error":"$text"}""")
      }.getOrElse(MockResponse(200, openAiResponse("""[{"value":"a"}]""")))
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "test-model",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k",
        "maxRetries" -> "0")
      withAiCatalog("llm", opts) {
        val rows = sql(
          """SELECT v, r:response[0].value::string, r:error_message::string FROM (
            |  SELECT v, llm.ai.ai_classify(v, '["a", "b"]') AS r
            |  FROM VALUES ('good'), ('bad'), ('limited') AS t(v))""".stripMargin).collect()
        assert(rows.map(_.getString(1)).toSeq === Seq("a", null, null))
        assert(rows(0).isNullAt(2))
        assert(rows(1).getString(2).endsWith("HTTP status 400: bad"))
        assert(rows(2).getString(2).endsWith("HTTP status 429: limited"))

        // All rows would fail for the same reason, so fail the query.
        val e = intercept[SparkException] {
          sql("""SELECT llm.ai.ai_classify('denied', '["a", "b"]')""").collect()
        }
        assert(findCause[AiFunctionException](e).getMessage.contains("HTTP status 401"))
      }

      withAiCatalog("no_key", opts + ("openai.apiKey" -> "env:KYUUBI_NON_EXISTENT_AI_KEY_VAR")) {
        val e = intercept[SparkException] {
          sql("SELECT no_key.ai.ai_mask('text')").collect()
        }
        assert(findCause[AiFunctionException](e).getMessage.contains("is not set or empty"))
      }
    }
  }

  test("interruption fails the versioned functions") {
    withMockServer(_ => MockResponse(200, openAiResponse("[]"))) { server =>
      val mask = new AiMask(testConfig(AiProvider.OpenAi, server))
        .bind(StructType(Seq(StructField("_0", StringType)))).asInstanceOf[AiMaskBound]
      Thread.currentThread().interrupt()
      try {
        val e = intercept[AiFunctionException] {
          mask.produceResult(InternalRow(UTF8String.fromString("text")))
        }
        assert(e.getCause.isInstanceOf[InterruptedException])
      } finally {
        Thread.interrupted()
      }
    }
  }

  test("ai_analyze_sentiment ignores the format and does not cache an unknown sentiment") {
    val replies = Seq("not sure", "**Positive**.\n").iterator
    withMockServer(_ => MockResponse(200, openAiResponse(replies.next()))) { server =>
      val client = AiClientRegistry.get(testConfig(AiProvider.OpenAi, server))
      Seq(None, Some("positive"), Some("positive")).foreach { expected =>
        assert(client.analyzeSentiment("x") === expected)
      }
      assert(server.requestCount === 2)
    }
  }

  test("ai_analyze_sentiment returns NULL for an unknown sentiment") {
    withMockCatalog(prompt => if (prompt.endsWith("good")) " Positive\n" else "unclear") { _ =>
      checkAnswer(sql("SELECT llm.ai.ai_analyze_sentiment('good')"), Row("positive"))
      checkAnswer(sql("SELECT llm.ai.ai_analyze_sentiment('?')"), Row(null))
    }
  }

  test("ai_summarize max_words") {
    withMockCatalog(prompt => prompt.split("\n")(1)) { _ =>
      checkAnswer(sql("SELECT llm.ai.ai_summarize('x', 20)"), Row("Use at most 20 words."))
      checkAnswer(sql("SELECT llm.ai.ai_summarize('x', 0)"), Row("Output only the summary."))
      val e = intercept[Exception](sql("SELECT llm.ai.ai_summarize('x', -1)").collect())
      assert(findCause[IllegalArgumentException](e).getMessage.contains("max_words must be >= 0"))
    }
  }

  test("confidence score bounds are checked before rounding to double") {
    Seq("1.00000000000000001", "-1e-1000").foreach { score =>
      withMockCatalog(_ => s"""[{"value":"a","confidence_score":$score}]""") { _ =>
        checkVariant(
          """llm.ai.ai_classify('x', '["a","b"]', map('enableConfidenceScores','true'))""",
          variantError(
            "2.1",
            "Failed to parse AI response: confidence_score must be a number between 0 and 1"))
      }
    }
  }

  test("ai_classify options, labels, and invalid responses") {
    val all = """[{"value":"a","confidence_score":0.9,"rationale":"r1"},
                |{"value":"b","confidence_score":1,"rationale":"r2"}]""".stripMargin
    withMockCatalog { prompt =>
      if (prompt.endsWith("multi")) {
        assert(prompt.contains("with all labels that apply from"))
        assert(prompt.contains("Labels: {\"a\":\"first\",\"b\":\"second\"}\n"))
        assert(prompt.contains("Instructions: \"be \\\"strict\\\"\"\n"))
        assert(prompt.contains("Add the key \"confidence_score\""))
        assert(prompt.contains("Add the key \"rationale\""))
        s"```json\n$all\n```"
      } else if (prompt.endsWith("two")) {
        all
      } else if (prompt.endsWith("unknown")) {
        """[{"value":"c"}]"""
      } else if (prompt.endsWith("{\"k\":\"v\"}")) {
        """[{"value":"b"}]"""
      } else if (prompt.endsWith("no rationale")) {
        """[{"value":"a","rationale":null},{"value":"b"},{"value":"a","rationale":"again"}]"""
      } else {
        "not-json"
      }
    } { _ =>
      checkVariant(
        """llm.ai.ai_classify('multi', '{"a": "first", "b": "second"}', map(
          |'version', '2.1', 'multilabel', 'true', 'instructions', 'be "strict"',
          |'enableConfidenceScores', 'true', 'enableRationales', 'TRUE'))""".stripMargin,
        variantResult("2.1", all))
      checkVariant(
        """llm.ai.ai_classify('no rationale', '["a", "b"]',
          |map('multilabel', 'true', 'enableRationales', 'true'))""".stripMargin,
        variantResult("2.1", """[{"value":"a","rationale":null},{"value":"b","rationale":null}]"""))
      checkVariant(
        """llm.ai.ai_classify(parse_json('{"k": "v"}'), '["a", "b"]')""",
        variantResult("2.1", """[{"value":"b"}]"""))

      Seq(
        "two" -> "expected a single label",
        "unknown" -> "the label is not one of the provided labels",
        "other" -> "not a valid JSON").foreach { case (text, reason) =>
        checkVariant(
          s"""llm.ai.ai_classify('$text', '["a", "b"]')""",
          variantError("2.1", s"Failed to parse AI response: $reason"))
      }

      Seq(
        """'["a"]'""" -> "between 2 and 500",
        """'["a", "a"]'""" -> "between 2 and 500",
        """'["a", ""]'""" -> "between 1 and 100",
        """'["a", 1]'""" -> "must be a JSON array",
        """'a, b'""" -> "must be a valid JSON",
        """'["a", "b"]', map('instructions', NULL)""" -> "Option 'instructions' of ai_classify",
        """'["a", "b"]', map('version', '1.0')""" -> "Version 1.0 is not supported",
        """'["a", "b"]', map('mode', 'precision')""" -> "Option 'mode' is not supported",
        """'["a", "b"]', map('multilabel', 'yes')""" -> "must be 'true' or 'false'").foreach {
        case (arguments, message) =>
          val e = intercept[Exception] {
            sql(s"SELECT llm.ai.ai_classify('x', $arguments)").collect()
          }
          assert(findCause[IllegalArgumentException](e).getMessage.contains(message))
      }
    }
  }

  test("ai_extract schema types, nesting, and invalid responses") {
    val schema =
      """{"id": {"type": "string"},
        |"currency": {"type": "enum", "labels": ["USD", "EUR"]},
        |"paid": {"type": "boolean"},
        |"items": {"type": "array", "items": {"type": "object", "properties": {
        |  "quantity": {"type": "integer"}, "price": {"type": "number"}}}},
        |"buyer": {"type": "object", "properties": {"name": {"type": "string"}}},
        |"tags": {"type": "array", "items": {"type": "string"}}}""".stripMargin
    withMockCatalog { prompt =>
      if (prompt.endsWith("invoice")) {
        assert(prompt.contains(
          """{"id": <string>, "currency": <enum>, "paid": <boolean>, """ +
            """"items": [{"quantity": <integer>, "price": <number>}, ...], """ +
            """"buyer": {"name": <string>}, "tags": [<string>, ...]}""" + "\n"))
        """{"id":123,"currency":"GBP","paid":true,"extra":1,"tags":["x"],
          |"items":[{"quantity":10.0,"price":50.10},{"quantity":null}]}""".stripMargin
      } else if (prompt.endsWith("scored")) {
        assert(prompt.contains("""{"a": {"value": <string>, "confidence_score": <number>}, """))
        assert(prompt.contains("\"confidence_score\" is a number between 0 and 1"))
        """{"a":{"value":"x","confidence_score":0.5},"b":null}"""
      } else if (prompt.endsWith("unknown label")) {
        """{"a":{"value":"GBP","confidence_score":0.95}}"""
      } else if (prompt.endsWith("bare")) {
        """{"a":"x"}"""
      } else {
        """{"n":"ten"}"""
      }
    } { _ =>
      checkVariant(
        s"llm.ai.ai_extract('invoice', '$schema')",
        variantResult(
          "2.1",
          """{"id":{"value":"123"},"currency":{"value":null},"paid":{"value":true},
            |"items":[{"quantity":{"value":10},"price":{"value":50.1}},
            |{"quantity":{"value":null},"price":{"value":null}}],
            |"buyer":{"name":{"value":null}},"tags":[{"value":"x"}]}""".stripMargin))
      checkVariant(
        """llm.ai.ai_extract('scored', '["a", "b"]', map('enableConfidenceScores', 'true'))""",
        variantResult(
          "2.1",
          """{"a":{"value":"x","confidence_score":0.5},
            |"b":{"value":null,"confidence_score":null}}""".stripMargin))
      checkVariant(
        """llm.ai.ai_extract('unknown label', '{"a": {"type": "enum", "labels": ["USD"]}}',
          |map('enableConfidenceScores', 'true'))""".stripMargin,
        variantResult("2.1", """{"a":{"value":null,"confidence_score":null}}"""))
      checkVariant(
        """llm.ai.ai_extract('bare', '["a"]', map('enableConfidenceScores', 'true'))""",
        variantError(
          "2.1",
          "Failed to parse AI response: field 'a' is not an object with the key 'value'"))
      checkVariant(
        """llm.ai.ai_extract('x', '{"n": {"type": "integer"}}')""",
        variantError("2.1", "Failed to parse AI response: field 'n' is not of type integer"))

      Seq(
        "'[]'" -> "between 1 and 256 fields",
        """'["a", "a"]'""" -> "duplicate fields",
        """'{"a": "string"}'""" -> "Invalid definition of field 'a'",
        """'{"a": {"type": "date"}}'""" -> "Invalid definition of field 'a'",
        """'{"a": {"type": "enum"}}'""" -> "string labels",
        """'["a"]', map('multilabel', 'true')""" ->
          "Option 'multilabel' is not supported").foreach { case (arguments, message) =>
        val e = intercept[Exception] {
          sql(s"SELECT llm.ai.ai_extract('x', $arguments)").collect()
        }
        assert(findCause[IllegalArgumentException](e).getMessage.contains(message))
      }
    }
  }

  test("ai_extract checks array nesting and rejects ambiguous schemas") {
    def schema(arrays: Int): String = {
      val nested = (1 to arrays).foldLeft("""{"type":"string"}""") { (items, _) =>
        s"""{"type":"array","items":$items}"""
      }
      s"""{"n":$nested}"""
    }
    withMockCatalog(_ => "{}") { server =>
      checkVariant(
        s"llm.ai.ai_extract('x', '${schema(11)}')",
        variantResult("2.1", """{"n":[]}"""))
      Seq(
        schema(12) -> "12 levels of nesting",
        """{"n":{"type":"integer"},"n":{"type":"string"}}""" -> "valid JSON",
        """["n"] ["other"]""" -> "valid JSON").foreach { case (invalid, reason) =>
        val e = intercept[Exception](sql(s"SELECT llm.ai.ai_extract('x', '$invalid')").collect())
        assert(findCause[IllegalArgumentException](e).getMessage.contains(reason))
      }
      assert(server.requestCount === 1)
    }
  }

  test("ai_extract with huge numbers") {
    withMockCatalog(prompt => s"""{"n":${prompt.linesIterator.toSeq.last}}""") { _ =>
      def check(typeName: String, value: String, expected: String): Unit =
        checkVariant(
          s"""llm.ai.ai_extract('$value', '{"n": {"type": "$typeName"}}')""",
          expected)

      Seq(
        Long.MaxValue.toString -> Long.MaxValue,
        s"${Long.MinValue}.00" -> Long.MinValue,
        "1.5e3" -> 1500L,
        "0e100" -> 0L,
        "0e2147483647" -> 0L).foreach { case (value, expected) =>
        check("integer", value, variantResult("2.1", s"""{"n":{"value":$expected}}"""))
      }
      Seq("9223372036854775808", "1.5", "1e19", "1e10000000", "100e2147483647", "1e-2147483647")
        .foreach { value =>
          val reason = "field 'n' is not a 64-bit integer"
          check("integer", value, variantError("2.1", s"Failed to parse AI response: $reason"))
        }
      Seq("1e1000", "-1e1000", "100e2147483647").foreach { value =>
        val reason = "field 'n' is not of type number"
        check("number", value, variantError("2.1", s"Failed to parse AI response: $reason"))
      }
      Seq("integer", "number", "string").foreach { typeName =>
        val reason = "not a valid JSON"
        check(
          typeName,
          "1e99999999999",
          variantError("2.1", s"Failed to parse AI response: $reason"))
      }
    }
  }

  test("Anthropic refusals are not returned") {
    withMockServer { _ =>
      MockResponse(200, """{"content":[{"type":"text","text":"No"}],"stop_reason":"refusal"}""")
    } { server =>
      val e = intercept[AiFunctionException] {
        AiClientRegistry.get(testConfig(AiProvider.Anthropic, server)).generate("x")
      }
      assert(e.getMessage.contains("refused to generate response"))
    }
  }

  test("ai_similarity is not supported by Anthropic") {
    val opts = Map("provider" -> "anthropic", "model" -> "m", "anthropic.apiKey" -> "k")
    withAiCatalog("claude", opts) {
      val e = intercept[AnalysisException](sql("SELECT claude.ai.ai_similarity('a', 'b')"))
      assert(e.getMessage.contains("not supported by provider anthropic"))
    }
  }

  test("ai_similarity") {
    val embeddings = Map("a" -> "[1, 0]", "b" -> "[0.6, 0.8]", "c" -> "[-2, 0]", "zero" -> "[0, 0]")
    withMockServer { req =>
      assert(req.path === "/v1/embeddings")
      assert(req.headers("authorization") === "Bearer k")
      assert(req.json.get("model").asText() === "embedding-model")
      val embedding = embeddings.getOrElse(req.json.get("input").asText(), "[]")
      MockResponse(200, s"""{"data":[{"index":0,"embedding":$embedding}]}""")
    } { server =>
      val opts = Map(
        "provider" -> "openai",
        "model" -> "test-model",
        "openai.baseUrl" -> server.openAiBaseUrl,
        "openai.apiKey" -> "k")
      withAiCatalog("llm", opts + ("ai_similarity.model" -> "embedding-model")) {
        checkAnswer(
          sql("SELECT llm.ai.ai_similarity('same', 'same'), llm.ai.ai_similarity('a', NULL)"),
          Row(1.0f, null))
        assert(server.requestCount === 0)

        Seq(CodegenConfig("true", FALLBACK), CodegenConfig("false", NO_CODEGEN)).foreach { conf =>
          withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> conf.wholeStage,
            SQLConf.CODEGEN_FACTORY_MODE.key -> conf.mode.toString) {
            checkAnswer(
              sql(
                "SELECT llm.ai.ai_similarity(v, 'a') FROM VALUES ('b'), ('c'), ('a'), (NULL) t(v)"),
              Seq(Row(0.6f), Row(-1.0f), Row(1.0f), Row(null)))
          }
        }
        val ranked = sql(
          "SELECT v FROM (SELECT v, llm.ai.ai_similarity(v, 'a') AS score " +
            "FROM VALUES ('c'), ('a'), ('b') t(v)) ORDER BY score DESC LIMIT 2")
        assert(ranked.collect().toSeq === Seq(Row("a"), Row("b")))
        val sorted = sql("SELECT v FROM VALUES ('c'), ('a'), ('b') t(v) " +
          "ORDER BY llm.ai.ai_similarity(v, 'a') DESC")
        assert(sorted.collect().toSeq === Seq(Row("a"), Row("b"), Row("c")))
        // SPARK-57372 (4.3.0) removed this config, reading it fails the query in Spark 4.2 tests
        if (!SQLConf.containsConfigKey("spark.sql.types.framework.enabled")) {
          assert(sorted.limit(2).collect().toSeq === Seq(Row("a"), Row("b")))
        }

        // One request per distinct text
        assert(server.requestCount === 3)

        Seq("zero" -> "zero vector", "unknown" -> "No embedding").foreach { case (text, message) =>
          val e = intercept[Exception] {
            sql(s"SELECT llm.ai.ai_similarity('a', '$text')").collect()
          }
          assert(findCause[AiFunctionException](e).getMessage.contains(message))
        }
      }
      withAiCatalog("no_model", opts) {
        val e = intercept[AnalysisException](sql("SELECT no_model.ai.ai_similarity('a', 'b')"))
        assert(e.getMessage.contains("ai_similarity.model"))
      }
    }
  }

  private case class CodegenConfig(wholeStage: String, mode: Any)

  test("ai_similarity rejects malformed embeddings before caching") {
    Seq(
      "[1,null]" -> "Invalid embedding",
      """[1,"bad"]""" -> "Invalid embedding",
      "[1,1e50]" -> "Invalid embedding",
      "[0,0]" -> "zero vector").foreach { case (invalid, message) =>
      val calls = new AtomicInteger()
      withMockServer { _ =>
        val embedding = if (calls.incrementAndGet() == 1) invalid else "[1,0]"
        MockResponse(200, s"""{"data":[{"embedding":$embedding}]}""")
      } { server =>
        val config = testConfig(AiProvider.OpenAi, server).copy(similarityModel = Some("emb"))
        val client = AiClientRegistry.get(config)
        val e = intercept[AiFunctionException](client.similarity("a", "b"))
        assert(e.getMessage.contains(message))
        assert(client.similarity("a", "b") === 1.0f)
        assert(server.requestCount === 3)
      }
    }
  }

  test("ai_mask reports oversized VARIANT results as row errors") {
    val catalogConfig = AiConfig(AiProvider.OpenAi, "model", "http://localhost", "k")
    val mask = new AiMaskContentBound(catalogConfig) {
      override protected def client(): AiClient = new OpenAiClient(catalogConfig) {
        override def mask(content: String, classifiers: Seq[String]): String =
          "x" * (StreamReadConstraints.defaults().getMaxStringLength + 1)
      }
    }
    val value = mask.produceResult(InternalRow(UTF8String.fromString("test")))
    assert(mapper.readTree(value.toString) === mapper.readTree(
      variantError("2.0", "Failed to encode AI result as VARIANT")))
  }

  test("ai_mask errors do not contain the text from the provider") {
    val content = "SSN 123-45-6789"
    Seq(
      MockResponse(422, s"""{"detail":[{"input":"$content"}]}""") -> "failed with HTTP status 422",
      MockResponse(400, s"""{"error":{"message":"$content"}}""") -> "failed with HTTP status 400",
      MockResponse(200, s"""{"choices":[{"message":{"refusal":"$content"}}]}""") ->
        "refused to generate response").foreach { case (response, message) =>
      withMockServer(_ => response) { server =>
        val mask = new AiMaskContentBound(testConfig(AiProvider.OpenAi, server))
        val value = mask.produceResult(InternalRow(UTF8String.fromString(content)))
        val error = mapper.readTree(value.toString).get("error_message").asText()
        assert(error.endsWith(message))
      }
    }
    withMockServer(_ => MockResponse(403, content)) { server =>
      val client = AiClientRegistry.get(testConfig(AiProvider.OpenAi, server))
      val e = intercept[AiFunctionException](client.mask(content, Seq("US_SSN")))
      assert(e.affectsAllRows)
      assert(e.getMessage.endsWith("failed with HTTP status 403"))
    }
  }

  test("ai_mask arguments") {
    withMockCatalog(_ => "Hi [NAME]") { server =>
      Seq(
        "'Hi Ana'",
        "'Hi Ana', NULL",
        "'Hi Ana', map('version', '2.0')",
        "'Hi Ana', array('name'), map('version', '2.0')").foreach { arguments =>
        checkVariant(s"llm.ai.ai_mask($arguments)", variantResult("2.0", "\"Hi [NAME]\""))
      }
      assert(server.recordedRequests.head.body.contains("CARD_SECURITY_CODE"))

      Seq(
        "'x', array()" -> "at least 1 classifier",
        "'x', array('NAME', 'phone')" -> "Invalid ai_mask classifiers: PHONE",
        "'x', array('NAME', NULL)" -> "must not contain null",
        "'x', map('version', '1.0')" -> "Version 1.0 is not supported").foreach {
        case (arguments, message) =>
          val e = intercept[Exception](sql(s"SELECT llm.ai.ai_mask($arguments)").collect())
          assert(findCause[IllegalArgumentException](e).getMessage.contains(message))
      }
    }
  }

  private def testConfig(provider: AiProvider, server: MockLlmServer): AiConfig = AiConfig(
    provider = provider,
    model = "test-model",
    baseUrl = if (provider == AiProvider.OpenAi) server.openAiBaseUrl else server.baseUrl,
    apiKeySpec = "k",
    maxRetries = 1,
    retryInitialBackoffMs = 1)

  test("Anthropic response with thinking and multiple text blocks") {
    withMockServer { _ =>
      MockResponse(
        200,
        """{"stop_reason":"end_turn","content":[
          |{"type":"thinking","thinking":"","signature":"s"},
          |{"type":"text","text":"Hello, "},
          |{"type":"text","text":null},
          |{"type":"text","text":"Kyuubi"}]}""".stripMargin)
    } { server =>
      val client = AiClientRegistry.get(testConfig(AiProvider.Anthropic, server))
      assert(client.generate("hi") === "Hello, Kyuubi")
    }

    withMockServer { _ =>
      MockResponse(
        200,
        """{"stop_reason":"end_turn","content":[{"type":"thinking","thinking":"hmm"}]}""")
    } { server =>
      val client = AiClientRegistry.get(testConfig(AiProvider.Anthropic, server))
      val e = intercept[AiFunctionException](client.generate("hi"))
      assert(e.getMessage.contains("No response from AI provider"))
    }
  }

  test("OpenAI response with an array of content parts") {
    val parts = """[{"type":"thinking","thinking":[]},{"type":"text","text":"Ho"},
                  |{"type":"text","text":"la"}]""".stripMargin
    Seq(parts -> Some("Hola"), "[]" -> None, "{}" -> None, "1" -> None).foreach {
      case (content, expected) =>
        withMockServer { _ =>
          MockResponse(200, s"""{"choices":[{"message":{"content":$content}}]}""")
        } { server =>
          val client = AiClientRegistry.get(testConfig(AiProvider.OpenAi, server))
          expected match {
            case Some(text) => assert(client.generate("hi") === text)
            case None =>
              val e = intercept[AiFunctionException](client.generate("hi"))
              assert(e.getMessage.contains("No response from AI provider"))
          }
        }
    }
  }

  test("OpenAI accepts an empty refusal and rejects filtered content before caching") {
    val calls = new AtomicInteger()
    withMockServer { _ =>
      val reason = if (calls.incrementAndGet() == 1) "content_filter" else "stop"
      MockResponse(
        200,
        s"""{"choices":[{"finish_reason":"$reason","message":{"content":"ok","refusal":""}}]}""")
    } { server =>
      val client = AiClientRegistry.get(testConfig(AiProvider.OpenAi, server))
      val e = intercept[AiFunctionException](client.generate("hi"))
      assert(e.getMessage.contains("filtered"))
      assert(client.generate("hi") === "ok")
      assert(server.requestCount === 2)
    }
  }

  test("truncated responses fail and are not cached") {
    Seq(
      AiProvider.OpenAi ->
        """{"choices":[{"finish_reason":"length","message":{"content":"partial"}}]}""",
      AiProvider.Anthropic ->
        """{"stop_reason":"max_tokens","content":[{"type":"text","text":"partial"}]}""",
      AiProvider.Anthropic ->
        """{"stop_reason":"model_context_window_exceeded",
          |"content":[{"type":"text","text":"partial"}]}""".stripMargin).foreach {
      case (provider, body) =>
        withMockServer(_ => MockResponse(200, body)) { server =>
          val client = AiClientRegistry.get(testConfig(provider, server))
          (1 to 2).foreach { _ =>
            val e = intercept[AiFunctionException](client.generate("hi"))
            assert(e.getMessage.contains("was truncated"))
          }
          assert(server.requestCount === 2)
        }
    }
  }

  test("request timeout covers the response body") {
    val headersSent = new CountDownLatch(1)
    val releaseBody = new CountDownLatch(1)
    withMockServer { _ =>
      MockResponse(
        200,
        openAiResponse("late"),
        beforeBody = () => {
          headersSent.countDown()
          releaseBody.await(10, TimeUnit.SECONDS)
        })
    } { server =>
      val config = testConfig(AiProvider.OpenAi, server).copy(
        requestTimeoutMs = 1000L,
        maxRetries = 0)
      val client = AiClientRegistry.get(config)
      try {
        val e = intercept[AiFunctionException](client.generate("hi"))
        assert(headersSent.getCount === 0L)
        assert(e.getCause.isInstanceOf[HttpTimeoutException])
      } finally {
        releaseBody.countDown()
      }
    }
  }

  test("large Retry-After and initial backoff values do not skip the retry delay") {
    Seq(Map("Retry-After" -> Long.MaxValue.toString), Map.empty[String, String]).foreach {
      headers =>
        val attempts = new AtomicInteger()
        val secondRequest = new CountDownLatch(1)
        withMockServer { _ =>
          attempts.incrementAndGet() match {
            case 1 => MockResponse(429, "{}", Map("Retry-After" -> "0"))
            case 2 =>
              secondRequest.countDown()
              MockResponse(429, "{}", headers)
            case _ => MockResponse(200, openAiResponse("unexpected retry"))
          }
        } { server =>
          val config = testConfig(AiProvider.OpenAi, server).copy(
            maxRetries = 2,
            retryInitialBackoffMs = Long.MaxValue)
          val client = AiClientRegistry.get(config)
          @volatile var result: Try[String] = null
          val caller = new Thread(() => result = Try(client.generate("hi")))
          caller.start()
          try {
            assert(secondRequest.await(10, TimeUnit.SECONDS))
            caller.join(1000)
          } finally {
            caller.interrupt()
            caller.join(10000)
          }
          assert(server.requestCount === 2)
          assert(result.failed.get.getMessage.contains("Interrupted while retrying"))
        }
    }
  }

  test("HTTP statuses that affect all rows") {
    Seq(302, 308, 401, 402, 403, 404, 405, 407).map(_ -> true)
      .++(Seq(400, 413, 422, 429, 500).map(_ -> false))
      .foreach { case (status, affectsAllRows) =>
        // The JDK client requires the challenge header for 401 and 407.
        val headers = Map(
          "WWW-Authenticate" -> "Bearer",
          "Proxy-Authenticate" -> "Basic")
        withMockServer(_ => MockResponse(status, "{}", headers)) { server =>
          val client = AiClientRegistry.get(
            testConfig(AiProvider.OpenAi, server).copy(maxRetries = 0))
          val e = intercept[AiFunctionException](client.generate("hi"))
          assert(e.getMessage.contains(s"HTTP status $status"))
          assert(e.affectsAllRows === affectsAllRows)
        }
      }
  }

  test("retryable HTTP statuses") {
    Seq(408, 409, 429, 500, 503, 529).foreach { status =>
      val calls = new AtomicInteger(0)
      withMockServer { _ =>
        if (calls.incrementAndGet() == 1) MockResponse(status, "{}")
        else MockResponse(200, anthropicResponse("recovered"))
      } { server =>
        val client = AiClientRegistry.get(testConfig(AiProvider.Anthropic, server))
        assert(client.generate("hi") === "recovered", s"status $status")
        assert(server.requestCount === 2, s"status $status")
      }
    }

    Seq(400, 401, 404).foreach { status =>
      withMockServer(_ => MockResponse(status, "{}")) { server =>
        val client = AiClientRegistry.get(testConfig(AiProvider.Anthropic, server))
        intercept[AiFunctionException](client.generate("hi"))
        assert(server.requestCount === 1, s"status $status")
      }
    }
  }

  test("provider error message is reported") {
    val status = "failed with HTTP status 400"
    Seq(
      """{"type":"error","error":{"type":"e","message":"model: not found"}}""" ->
        s"$status: model: not found",
      """{"error":"model 'm' not found"}""" -> s"$status: model 'm' not found",
      """{"detail":"bad"}""" -> s"""$status: {"detail":"bad"}""",
      "<html>Bad Request</html>" -> s"$status: <html>Bad Request</html>",
      "x" * 501 -> s"$status: ${"x" * 500}...",
      "" -> status).foreach { case (body, expected) =>
      withMockServer(_ => MockResponse(400, body)) { server =>
        val client = AiClientRegistry.get(testConfig(AiProvider.OpenAi, server))
        val e = intercept[AiFunctionException](client.generate("hi"))
        assert(e.getMessage.endsWith(expected))
      }
    }
  }

  test("requests do not ask for an HTTP/2 upgrade") {
    withMockServer(_ => MockResponse(200, openAiResponse("ok"))) { server =>
      val client = AiClientRegistry.get(testConfig(AiProvider.OpenAi, server))
      assert(client.generate("hi") === "ok")
      assert(!server.recordedRequests.head.headers.contains("upgrade"))
    }
  }

  test("callers with the same prompt do not wait for each other") {
    val requestsReceived = new CountDownLatch(2)
    val releaseRequests = new CountDownLatch(1)
    withMockServer(
      _ => {
        requestsReceived.countDown()
        releaseRequests.await(30, TimeUnit.SECONDS)
        MockResponse(200, openAiResponse("ok"))
      },
      parallelism = 2) { server =>
      val client = AiClientRegistry.get(testConfig(AiProvider.OpenAi, server))
      val results = new AtomicReferenceArray[Try[String]](2)
      val callers = (0 until 2).map { i =>
        new Thread(() => results.set(i, Try(client.generate("same"))))
      }
      try {
        callers.foreach(_.start())
        assert(requestsReceived.await(30, TimeUnit.SECONDS))
        callers(1).interrupt()
        callers(1).join(10000)
        assert(!callers(1).isAlive)
        assert(results.get(1).failed.get.getCause.isInstanceOf[InterruptedException])
      } finally {
        releaseRequests.countDown()
      }
      callers(0).join(30000)
      assert(results.get(0).get === "ok")
      assert(client.generate("same") === "ok")
      assert(server.requestCount === 2)
    }
  }

  test("client initialization errors are reported as AiFunctionException") {
    withMockServer(_ => MockResponse(200, "{}")) { server =>
      val config = testConfig(AiProvider.OpenAi, server).copy(baseUrl = "http://bad host")
      val e = intercept[AiFunctionException](AiClientRegistry.get(config))
      assert(e.affectsAllRows)
      assert(e.getMessage.contains("Failed to initialize AI client"))
    }
  }

  test("catalog operations, USE, SET PATH, multi-catalog, and DataFrame API") {
    withMockServer { req =>
      if (req.path == "/v1/chat/completions") {
        MockResponse(200, openAiResponse("from-openai"))
      } else {
        MockResponse(200, anthropicResponse("from-anthropic"))
      }
    } { server =>
      val openAiConfs = catalogConfs(
        "openai_cat",
        Map(
          "provider" -> "openai",
          "model" -> "gpt-4o-mini",
          "openai.baseUrl" -> server.openAiBaseUrl,
          "openai.apiKey" -> "k1"))
      val anthropicConfs = catalogConfs(
        "anthropic_cat",
        Map(
          "provider" -> "anthropic",
          "model" -> "claude-3-5-sonnet-latest",
          "anthropic.baseUrl" -> server.baseUrl,
          "anthropic.apiKey" -> "k2"))

      withSQLConf(openAiConfs ++ anthropicConfs: _*) {
        try {
          checkAnswer(sql("SHOW NAMESPACES IN openai_cat"), Row("ai"))

          val listedFunctions = sql("SHOW FUNCTIONS IN openai_cat.ai")
            .collect()
            .map(_.getString(0))
            .toSet
          AiFunctions.ALL_NAMES.foreach { fn =>
            assert(
              listedFunctions.exists(_.endsWith(fn)),
              s"Missing function $fn in $listedFunctions")
          }

          // Both 3-part and 2-part qualified names work.
          checkAnswer(sql("SELECT openai_cat.ai.ai_gen('p')"), Row("from-openai"))
          checkAnswer(sql("SELECT openai_cat.ai_gen('p')"), Row("from-openai"))

          // Multiple providers in a single query.
          checkAnswer(
            sql("SELECT openai_cat.ai.ai_gen('a'), anthropic_cat.ai.ai_gen('b')"),
            Row("from-openai", "from-anthropic"))

          // DataFrame API call_function across multiple partitions.
          val self = spark
          import self.implicits._
          val df = Seq("hello", "world", null, "spark").toDF("text").repartition(4)
          checkAnswer(
            df.select(col("text"), call_function("openai_cat.ai.ai_gen", col("text"))),
            Seq(
              Row("hello", "from-openai"),
              Row("world", "from-openai"),
              Row(null, null),
              Row("spark", "from-openai")))

          // USE catalog defaults to the `ai` namespace.
          sql("USE openai_cat")
          checkAnswer(sql("SELECT ai_gen('via-use')"), Row("from-openai"))
          sql("USE spark_catalog")

          // SET PATH allows unqualified invocation without switching catalog.
          val pathEnabledKey = "spark.sql.path.enabled"
          if (SQLConf.containsConfigKey(pathEnabledKey)) {
            withSQLConf(pathEnabledKey -> "true") {
              sql("SET PATH = system.builtin, system.session, openai_cat.ai")
              try {
                checkAnswer(sql("SELECT ai_gen('via-path')"), Row("from-openai"))
              } finally {
                sql("SET PATH = DEFAULT_PATH")
              }
            }
          }

          // Unknown function and unknown namespace fail cleanly.
          intercept[AnalysisException] {
            sql("SELECT openai_cat.ai.ai_unknown('x')").collect()
          }
          intercept[AnalysisException] {
            sql("SELECT openai_cat.other_ns.ai_gen('x')").collect()
          }
          intercept[AnalysisException] {
            sql("SHOW FUNCTIONS IN openai_cat.other_ns").collect()
          }
        } finally {
          sql("USE spark_catalog")
          spark.sessionState.catalogManager.reset()
        }
      }
    }
  }

  test("AiConfig option validation") {
    def parse(props: Map[String, String]): AiConfig =
      AiConfig.fromOptions(new CaseInsensitiveStringMap(props.asJava))

    Seq("openai", "anthropic").foreach { provider =>
      val base = Map("provider" -> provider, "model" -> "m", s"$provider.apiKey" -> "k")
      Seq("env:", "file:  ").foreach { key =>
        intercept[IllegalArgumentException](parse(base + (s"$provider.apiKey" -> key)))
      }
      Seq("?version=1", "#fragment").foreach { suffix =>
        intercept[IllegalArgumentException] {
          parse(base + (s"$provider.baseUrl" -> s"https://example.com/v1$suffix"))
        }
      }
    }

    Seq(
      "openai" -> "https://api.openai.com/v1",
      "anthropic" -> "https://api.anthropic.com").foreach {
      case (provider, baseUrl) =>
        val config =
          parse(Map("provider" -> provider, "model" -> "m", s"$provider.apiKey" -> "k"))
        assert(config.baseUrl === baseUrl)
    }

    intercept[IllegalArgumentException] {
      parse(Map.empty)
    }
    intercept[IllegalArgumentException] {
      parse(Map("provider" -> "unknown", "model" -> "m"))
    }
    intercept[IllegalArgumentException] {
      parse(Map("provider" -> "openai"))
    }
    intercept[IllegalArgumentException] {
      parse(Map("provider" -> "openai", "model" -> "gpt-4o-mini"))
    }
    intercept[IllegalArgumentException] {
      parse(Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.apiKey" -> "k",
        "openai.baseUrl" -> "ftp://invalid.host"))
    }
    intercept[IllegalArgumentException] {
      parse(Map(
        "provider" -> "openai",
        "model" -> "gpt-4o-mini",
        "openai.apiKey" -> "k",
        "maxConcurrencyPerExecutor" -> "0"))
    }

    val openAiProps = Map("provider" -> "openai", "model" -> "m", "openai.apiKey" -> "k")
    assert(parse(openAiProps).cacheMaxSizeBytes === 64L * 1024 * 1024)
    Seq("0" -> 0L, "100" -> 100L, "10k" -> 10240L, "2g" -> 2L * 1024 * 1024 * 1024).foreach {
      case (size, bytes) =>
        assert(parse(openAiProps + ("cache.maxSize" -> size)).cacheMaxSizeBytes === bytes)
    }
    Seq("-1", "1.5m", "big", "9223372036854775807g").foreach { size =>
      val e = intercept[IllegalArgumentException](parse(openAiProps + ("cache.maxSize" -> size)))
      assert(e.getMessage.contains("'cache.maxSize' must be a valid size"))
    }

    val catalog = new AiFunctionCatalog()
    catalog.initialize(
      "test",
      new CaseInsensitiveStringMap(
        Map(
          "provider" -> "openai",
          "model" -> "gpt-4o-mini",
          "openai.apiKey" -> "k").asJava))
    assert(catalog.name() === "test")
    assert(catalog.defaultNamespace().toSeq === Seq("ai"))
    assert(catalog.namespaceExists(Array("ai")))
    assert(!catalog.namespaceExists(Array("other")))
    assert(catalog.listNamespaces(Array("ai")).isEmpty)
    assert(catalog.loadNamespaceMetadata(Array("ai")).isEmpty)
    assert(catalog.functionExists(Identifier.of(Array("ai"), "ai_gen")))
    assert(!catalog.functionExists(Identifier.of(Array("ai"), "missing")))
    intercept[UnsupportedOperationException] {
      catalog.createNamespace(Array("new_ns"), Collections.emptyMap())
    }
    intercept[UnsupportedOperationException] {
      catalog.dropNamespace(Array("ai"), cascade = false)
    }
  }

  test("unknown options are reported without their values") {
    def warnings(extraOptions: Map[String, String]): Seq[String] = {
      val appender = new LogAppender("unknown AI catalog options")
      withLogAppender(appender, Seq(classOf[AiConfig].getName), Some(Level.WARN)) {
        val options = Map(
          "PROVIDER" -> "openai",
          "model" -> "gpt-4o-mini",
          "openai.apiKey" -> "k",
          "anthropic.maxTokens" -> "1024") ++ extraOptions
        AiConfig.fromOptions(new CaseInsensitiveStringMap(options.asJava))
      }
      appender.loggingEvents.map(_.getMessage.getFormattedMessage).toSeq
    }

    assert(warnings(Map.empty).isEmpty)
    assert(warnings(Map("openai.apiTokn" -> "sk-do-not-leak", "maxConcurency" -> "5")) ===
      Seq("Ignoring unknown AI catalog options: maxConcurency, openai.apiTokn"))
  }

  /**
   * Optional live LLM test gated by environment variables.
   *
   * Required env vars to enable:
   *   - KYUUBI_AI_TEST_MODEL: model name (e.g. gpt-4o-mini, claude-3-5-sonnet-latest, llama3.3)
   *   - KYUUBI_AI_TEST_API_KEY: API key (use any non-empty string such as "none" for Ollama)
   *
   * Optional env vars:
   *   - KYUUBI_AI_TEST_PROVIDER: "openai" (default) or "anthropic"
   *   - KYUUBI_AI_TEST_BASE_URL: base URL, with "/v1" for openai (e.g.
   *     http://localhost:11434/v1 for Ollama), and without it for anthropic
   */
  test("live LLM smoke test for all AI functions") {
    val modelOpt = sys.env.get("KYUUBI_AI_TEST_MODEL").map(_.trim).filter(_.nonEmpty)
    val apiKeyOpt = sys.env.get("KYUUBI_AI_TEST_API_KEY").map(_.trim).filter(_.nonEmpty)
    assume(
      modelOpt.isDefined && apiKeyOpt.isDefined,
      "KYUUBI_AI_TEST_MODEL and KYUUBI_AI_TEST_API_KEY must be set to run live LLM tests")

    val provider = AiProvider.fromName(
      sys.env.getOrElse("KYUUBI_AI_TEST_PROVIDER", AiProvider.OpenAi.name))
    val baseUrlOpt = sys.env.get("KYUUBI_AI_TEST_BASE_URL").map(_.trim).filter(_.nonEmpty)

    val (baseUrlOption, apiKeyOption) = provider match {
      case AiProvider.OpenAi =>
        (AiConfig.OPTION_OPENAI_BASE_URL, AiConfig.OPTION_OPENAI_API_KEY)
      case AiProvider.Anthropic =>
        (AiConfig.OPTION_ANTHROPIC_BASE_URL, AiConfig.OPTION_ANTHROPIC_API_KEY)
    }

    val baseOptions = Map(
      AiConfig.OPTION_PROVIDER -> provider.name,
      AiConfig.OPTION_MODEL -> modelOpt.get,
      apiKeyOption -> s"${AiConfig.ENV_SECRET_PREFIX}KYUUBI_AI_TEST_API_KEY")
    val options = baseUrlOpt.map(ep => baseOptions + (baseUrlOption -> ep)).getOrElse(baseOptions)

    withAiCatalog("live_llm", options) {
      try {
        val positive = sql(
          "SELECT live_llm.ai.ai_analyze_sentiment('I love Apache Kyuubi, it is awesome!')")
          .collect().head.getString(0).trim
        assert(positive === "positive")

        val negative = sql(
          "SELECT live_llm.ai.ai_analyze_sentiment('This is terrible and completely broken.')")
          .collect().head.getString(0).trim
        assert(negative === "negative")

        def classify(text: String): String = sql(
          s"""SELECT live_llm.ai.ai_classify('$text', '["spam", "not spam"]')
             |:response[0].value::string""".stripMargin).collect().head.getString(0)
        assert(classify("Buy now! Limited time free offer, click here!") === "spam")
        assert(classify("Hello, how are you doing today?") === "not spam")

        val extracted = sql(
          """SELECT r:response.name.value::string, r:response.age.value::int FROM (
            |  SELECT live_llm.ai.ai_extract('John Doe is 25 years old',
            |    '{"name": {"type": "string"}, "age": {"type": "integer"}}') AS r)""".stripMargin)
          .collect().head
        assert(extracted.getString(0).contains("John"), s"Unexpected result: $extracted")
        assert(extracted.getInt(1) === 25, s"Unexpected result: $extracted")

        val row = sql(
          """SELECT r:response.person.name.value::string,
            |  r:response.invoice_numbers[0].value::string, r:error_message::string FROM (
            |  SELECT live_llm.ai.ai_extract('Invoice 123 was issued to John Doe',
            |    '{"person": {"type": "object", "properties": {"name": {"type": "string"}}},
            |      "invoice_numbers": {"type": "array", "items": {"type": "string"}}}',
            |    map('enableConfidenceScores', 'true')) AS r)""".stripMargin).collect().head
        assert(row === Row("John Doe", "123", null))

        val grammarInput = "I are happy. What you doing?"
        val fixed = sql(s"SELECT live_llm.ai.ai_fix_grammar('$grammarInput')")
          .collect().head.getString(0).trim
        assert(fixed.nonEmpty && fixed != grammarInput, s"Unexpected grammar fix: $fixed")
        assert(fixed.toLowerCase(Locale.ROOT).contains("am"), s"Unexpected grammar fix: $fixed")

        val generated = sql(
          "SELECT live_llm.ai.ai_gen('What is the capital of France? Answer with one word.')")
          .collect().head.getString(0)
        assert(
          generated.toLowerCase(Locale.ROOT).contains("paris"),
          s"Unexpected generation: $generated")

        val masked = sql(
          "SELECT live_llm.ai.ai_mask(" +
            "'Contact me at jsmith@example.com or 555-1234.', " +
            "array('EMAIL_ADDRESS', 'PHONE_NUMBER')):response::string")
          .collect().head.getString(0)
        assert(masked === "Contact me at [EMAIL_ADDRESS] or [PHONE_NUMBER].")

        val summary = sql(
          "SELECT live_llm.ai.ai_summarize('Apache Kyuubi is a distributed and multi-tenant " +
            "gateway to provide serverless SQL on data warehouses and lakehouses.', 10)")
          .collect().head.getString(0)
        assert(summary.nonEmpty)

        val translated = sql("SELECT live_llm.ai.ai_translate('I like coffee', 'es')")
          .collect().head.getString(0)
        assert(
          translated.toLowerCase(Locale.ROOT).contains("caf"),
          s"Unexpected translation: $translated")
      } finally {
        AiClientRegistry.clear()
      }
    }
  }
}
