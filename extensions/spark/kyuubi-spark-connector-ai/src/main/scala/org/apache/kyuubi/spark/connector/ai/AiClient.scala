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

package org.apache.kyuubi.spark.connector.ai

import java.io.IOException
import java.lang.{Float => JFloat}
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse, HttpTimeoutException}
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.Locale
import java.util.concurrent.{ExecutionException, Semaphore, ThreadLocalRandom, TimeoutException, TimeUnit}

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import com.google.common.cache.{Cache, CacheBuilder, Weigher}
import com.google.common.util.concurrent.UncheckedExecutionException

trait AiClient {
  def analyzeSentiment(text: String): Option[String]
  def classify(content: String, labels: String, options: Map[String, String]): JsonNode =
    classify(content, labels, ClassifyTask.options(options))
  def extract(content: String, schema: String, options: Map[String, String]): JsonNode =
    extract(content, schema, ExtractTask.options(options))
  private[ai] def classify(content: String, labels: String, options: AiFunctionOptions): JsonNode
  private[ai] def extract(content: String, schema: String, options: AiFunctionOptions): JsonNode
  def fixGrammar(text: String): String
  def generate(prompt: String): String
  def mask(content: String, classifiers: Seq[String]): String
  def similarity(text1: String, text2: String): Float
  def summarize(content: String, maxWords: Int): String
  def translate(text: String, language: String): String
}

/**
 * The prompt of a request, with the instructions sent as the system prompt.
 *
 * The user message is exactly the text of the row, because models may copy anything added to it
 * into the result. Blank text must not be sent, because providers may reject an empty message, or
 * models may process the instructions instead.
 */
case class AiPrompt(userMessage: String, instructions: Option[String] = None)

object AiPrompt {
  def forText(instructions: String, text: String): AiPrompt = AiPrompt(text, Some(instructions))
}

abstract class AbstractAiClient(protected val config: AiConfig) extends AiClient {

  protected val objectMapper: ObjectMapper = new ObjectMapper()

  protected val analyzeSentimentModel: String = config.analyzeSentimentModel.getOrElse(config.model)
  protected val classifyModel: String = config.classifyModel.getOrElse(config.model)
  protected val extractModel: String = config.extractModel.getOrElse(config.model)
  protected val fixGrammarModel: String = config.fixGrammarModel.getOrElse(config.model)
  protected val generateModel: String = config.generateModel.getOrElse(config.model)
  protected val maskModel: String = config.maskModel.getOrElse(config.model)
  protected val summarizeModel: String = config.summarizeModel.getOrElse(config.model)
  protected val translateModel: String = config.translateModel.getOrElse(config.model)

  // The default HTTP/2 sends an h2c upgrade request to plain HTTP endpoints, which some
  // self-hosted servers do not handle.
  private val httpClient: HttpClient = HttpClient.newBuilder()
    .version(HttpClient.Version.HTTP_1_1)
    .connectTimeout(Duration.ofMillis(config.connectTimeoutMs))
    .build()

  private val concurrencyLimiter: Semaphore = new Semaphore(config.maxConcurrencyPerExecutor)

  // Keyed by model and prompt.
  private val completionCache: Option[Cache[(String, AiPrompt), String]] =
    newCache { case ((model, prompt), response) =>
      AbstractAiClient.stringBytes(model, prompt.userMessage, response) +
        prompt.instructions.map(AbstractAiClient.stringBytes(_)).getOrElse(0L)
    }

  // Keyed by model and text.
  private val embeddingCache: Option[Cache[(String, String), Array[Float]]] =
    newCache { case ((model, text), embedding) =>
      AbstractAiClient.stringBytes(model, text) + embedding.length.toLong * JFloat.BYTES
    }

  private def newCache[K <: AnyRef, V <: AnyRef](
      sizeInBytes: ((K, V)) => Long): Option[Cache[K, V]] = {
    if (config.cacheMaxSizeBytes > 0) {
      val weigher: Weigher[K, V] = (key, value) =>
        Math.min(
          AbstractAiClient.CACHE_ENTRY_OVERHEAD_BYTES + sizeInBytes((key, value)),
          Int.MaxValue)
          .toInt
      // Guava divides the maximum weight by the concurrency level, which limits the entry size.
      Some(CacheBuilder.newBuilder()
        .concurrencyLevel(1)
        .maximumWeight(config.cacheMaxSizeBytes)
        .weigher[K, V](weigher)
        .build[K, V]())
    } else {
      None
    }
  }

  override def analyzeSentiment(text: String): Option[String] = {
    if (text.isBlank) {
      return None
    }
    val prompt = AiPrompt.forText(
      "Classify the text in the user message into one of the following labels: " +
        "[positive, negative, neutral, mixed]\n" +
        "Output only the label.",
      text)
    completion[Option[String]](analyzeSentimentModel, prompt, _.isDefined) { response =>
      // Models may add punctuation or Markdown, e.g. `**Positive**.`
      val label = response.toLowerCase(Locale.ROOT).replaceAll("^[^a-z]+|[^a-z]+$", "")
      Some(label).filter(AbstractAiClient.SENTIMENTS.contains)
    }
  }

  override private[ai] def classify(
      content: String,
      labels: String,
      options: AiFunctionOptions): JsonNode = {
    val labelsJson = AiJson.parseArgument("labels", labels)
    val labelNames = ClassifyTask.labelNames(labelsJson)
    if (content.isBlank) {
      return ClassifyTask.parse("[]", labelNames, options)
    }
    val prompt = ClassifyTask.prompt(content, labelsJson, options)
    completion[JsonNode](classifyModel, prompt)(ClassifyTask.parse(_, labelNames, options))
  }

  override private[ai] def extract(
      content: String,
      schema: String,
      options: AiFunctionOptions): JsonNode = {
    val schemaJson = AiJson.parseArgument("schema", schema)
    val parsedSchema = ExtractTask.parseSchema(schemaJson)
    if (content.isBlank) {
      return ExtractTask.parse("{}", parsedSchema, options)
    }
    val prompt = ExtractTask.prompt(content, schemaJson, parsedSchema, options)
    completion[JsonNode](extractModel, prompt)(ExtractTask.parse(_, parsedSchema, options))
  }

  override def fixGrammar(text: String): String = {
    if (text.isBlank) {
      return text
    }
    val prompt = AiPrompt.forText(
      "Fix the grammar of the text in the user message.\n" +
        "Output only the text.",
      text)
    textCompletion(fixGrammarModel, prompt)
  }

  override def generate(prompt: String): String = {
    textCompletion(generateModel, AiPrompt(prompt))
  }

  override def mask(content: String, classifiers: Seq[String]): String = {
    val names = MaskTask.validateClassifiers(classifiers)
    if (content.isBlank) {
      return content
    }
    try {
      textCompletion(maskModel, MaskTask.prompt(content, names))
    } catch {
      // The provider may quote the unmasked content.
      case e: AiFunctionException => throw e.withoutProviderMessage
    }
  }

  override def similarity(text1: String, text2: String): Float = {
    if (text1 == text2) {
      return 1.0f
    }
    val model = config.similarityModel.getOrElse {
      throw new IllegalArgumentException(
        s"Missing required AI catalog option: '${AiConfig.OPTION_SIMILARITY_MODEL}'")
    }
    AbstractAiClient.cosineSimilarity(embedding(model, text1), embedding(model, text2))
  }

  override def summarize(content: String, maxWords: Int): String = {
    if (maxWords < 0) {
      throw new IllegalArgumentException(s"max_words must be >= 0, got: $maxWords")
    }
    if (content.isBlank) {
      return content
    }
    val limit = if (maxWords > 0) s"Use at most $maxWords words.\n" else ""
    val prompt = AiPrompt.forText(
      "Summarize the text in the user message.\n" +
        limit +
        "Output only the summary.",
      content)
    textCompletion(summarizeModel, prompt)
  }

  override def translate(text: String, language: String): String = {
    if (text.isBlank) {
      return text
    }
    val languageJson = objectMapper.writeValueAsString(language)
    val prompt = AiPrompt.forText(
      "Translate the text in the user message to the language specified.\n" +
        "The language is encoded as a JSON string.\n" +
        "Output only the translated text.\n" +
        "Language: " + languageJson,
      text)
    textCompletion(translateModel, prompt)
  }

  private def textCompletion(model: String, prompt: AiPrompt): String =
    completion[String](model, prompt)(identity)

  // Tasks do not share a request for the same key, because Guava does not allow interrupting a task
  // that waits for another one. So they may send a few duplicate requests at the same time.

  /** Parses the response, which is cached only if it is parsed to a valid result. */
  private def completion[T](
      model: String,
      prompt: AiPrompt,
      isValid: T => Boolean = (_: T) => true)(parse: String => T): T = {
    val key = (model, prompt)
    val cached = completionCache.flatMap(cache => Option(cache.getIfPresent(key)))
    val response = cached.getOrElse(generateCompletion(model, prompt))
    val result = parse(response)
    if (cached.isEmpty && isValid(result)) {
      completionCache.foreach(_.put(key, response))
    }
    result
  }

  private def embedding(model: String, text: String): Array[Float] = {
    val key = (model, text)
    embeddingCache.flatMap(cache => Option(cache.getIfPresent(key))).getOrElse {
      val result = generateEmbedding(model, text)
      embeddingCache.foreach(_.put(key, result))
      result
    }
  }

  protected def generateCompletion(model: String, prompt: AiPrompt): String

  protected def generateEmbedding(model: String, text: String): Array[Float]

  protected def buildUri(path: String): URI = {
    val base = config.baseUrl.stripSuffix("/")
    val suffix = if (path.startsWith("/")) path else "/" + path
    URI.create(base + suffix)
  }

  protected def sendPostJson(
      uri: URI,
      headers: Map[String, String],
      requestBody: String,
      model: String): String = {
    val requestBuilder = HttpRequest.newBuilder(uri)
      .timeout(Duration.ofMillis(config.requestTimeoutMs))
      .header("Content-Type", AbstractAiClient.CONTENT_TYPE_JSON_UTF8)
      .POST(HttpRequest.BodyPublishers.ofString(requestBody, StandardCharsets.UTF_8))
    headers.foreach { case (name, value) =>
      try {
        requestBuilder.header(name, value)
      } catch {
        // The JDK exception includes the header value, which may be the API key.
        case _: IllegalArgumentException =>
          throw new AiFunctionException(s"Invalid HTTP header '$name'", affectsAllRows = true)
      }
    }
    val request = requestBuilder.build()

    var attempt = 0
    while (true) {
      val responseOrRetryDelay: Either[Long, String] = executeOnce(request, uri, model, attempt)
      responseOrRetryDelay match {
        case Right(body) => return body
        case Left(delayMs) =>
          attempt += 1
          sleepBeforeRetry(delayMs, uri, model)
      }
    }
    throw new AssertionError("Unreachable")
  }

  private def sendRequest(request: HttpRequest): HttpResponse[String] = {
    // JDK-8208693 (26): extended request timeouts to cover the response body.
    val future =
      httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
    try {
      future.get(config.requestTimeoutMs, TimeUnit.MILLISECONDS)
    } catch {
      case _: TimeoutException =>
        future.cancel(true)
        throw new HttpTimeoutException(s"AI request timed out after ${config.requestTimeoutMs} ms")
      case e: InterruptedException =>
        future.cancel(true)
        throw e
      case e: ExecutionException => throw e.getCause
    }
  }

  private def executeOnce(
      request: HttpRequest,
      uri: URI,
      model: String,
      attempt: Int): Either[Long, String] = {
    try {
      concurrencyLimiter.acquire()
    } catch {
      case e: InterruptedException =>
        Thread.currentThread().interrupt()
        throw new AiFunctionException(
          s"Interrupted while waiting for AI request slot to $uri for model $model",
          e)
    }

    try {
      val response = sendRequest(request)
      val status = response.statusCode()
      if (status >= 200 && status < 300) {
        Right(response.body())
      } else if (AbstractAiClient.isRetryableStatus(status) && attempt < config.maxRetries) {
        Left(computeRetryDelayMs(response, attempt))
      } else {
        throw new AiFunctionException(
          s"Request to AI provider at $uri for model $model failed with HTTP status $status",
          affectsAllRows = AbstractAiClient.isConfigError(status),
          providerMessage = extractErrorMessage(response.body()))
      }
    } catch {
      case e: InterruptedException =>
        Thread.currentThread().interrupt()
        throw new AiFunctionException(
          s"Request to AI provider at $uri for model $model was interrupted",
          e)
      case e: IOException =>
        if (attempt < config.maxRetries) {
          Left(computeExponentialBackoffMs(attempt))
        } else {
          throw new AiFunctionException(
            s"Request to AI provider at $uri for model $model failed",
            e)
        }
    } finally {
      concurrencyLimiter.release()
    }
  }

  /**
   * Extracts the message from `{"error": {"message": "..."}}` (OpenAI, Anthropic) or
   * `{"error": "..."}` (Ollama), falling back to the raw body, e.g. from a proxy.
   */
  private def extractErrorMessage(body: String): Option[String] = {
    val providerMessage =
      try {
        Option(objectMapper.readTree(body)).map(_.path("error")).flatMap { error =>
          Seq(error.path("message"), error).find(_.isTextual).map(_.asText())
        }
      } catch {
        case _: JsonProcessingException => None
      }
    providerMessage.orElse(Option(body)).map(_.trim).filter(_.nonEmpty).map { message =>
      if (message.length > AbstractAiClient.MAX_ERROR_MESSAGE_LENGTH) {
        message.take(AbstractAiClient.MAX_ERROR_MESSAGE_LENGTH) + "..."
      } else {
        message
      }
    }
  }

  private def computeRetryDelayMs(response: HttpResponse[String], attempt: Int): Long = {
    val retryAfterHeader = response.headers().firstValue("Retry-After")
    if (retryAfterHeader.isPresent) {
      try {
        val seconds = retryAfterHeader.get().trim.toLong
        if (seconds >= 0) {
          return Math.min(TimeUnit.SECONDS.toMillis(seconds), AbstractAiClient.MAX_RETRY_BACKOFF_MS)
        }
      } catch {
        case _: NumberFormatException => // fall back to exponential backoff
      }
    }
    computeExponentialBackoffMs(attempt)
  }

  private def computeExponentialBackoffMs(attempt: Int): Long = {
    val shift = Math.min(attempt, 16)
    val initial = Math.min(config.retryInitialBackoffMs, AbstractAiClient.MAX_RETRY_BACKOFF_MS)
    val backoff = Math.min(initial << shift, AbstractAiClient.MAX_RETRY_BACKOFF_MS)
    // Tasks which failed at the same time should not retry at the same time.
    ThreadLocalRandom.current().nextLong(backoff - backoff / 2, backoff + 1)
  }

  private def sleepBeforeRetry(delayMs: Long, uri: URI, model: String): Unit = {
    if (delayMs > 0) {
      try {
        Thread.sleep(delayMs)
      } catch {
        case e: InterruptedException =>
          Thread.currentThread().interrupt()
          throw new AiFunctionException(
            s"Interrupted while retrying AI request to $uri for model $model",
            e)
      }
    }
  }
}

object AbstractAiClient {
  private def cosineSimilarity(a: Array[Float], b: Array[Float]): Float = {
    if (a.length != b.length) {
      throw new AiFunctionException(
        s"Embeddings have different dimensions: ${a.length} and ${b.length}")
    }
    var dot = 0.0
    var squaredNormA = 0.0
    var squaredNormB = 0.0
    var i = 0
    while (i < a.length) {
      dot += a(i).toDouble * b(i)
      squaredNormA += a(i).toDouble * a(i)
      squaredNormB += b(i).toDouble * b(i)
      i += 1
    }
    val similarity = dot / (math.sqrt(squaredNormA) * math.sqrt(squaredNormB))
    math.max(-1.0, math.min(1.0, similarity)).toFloat
  }

  // The entry, key and value objects, in addition to the text and embeddings.
  private val CACHE_ENTRY_OVERHEAD_BYTES = 256L

  // An upper bound, a string with only Latin-1 characters takes half of it.
  private def stringBytes(values: String*): Long =
    values.map(_.length.toLong * Character.BYTES).sum

  val CONTENT_TYPE_JSON_UTF8 = "application/json; charset=utf-8"
  val MAX_RETRY_BACKOFF_MS = 60000L
  val MAX_ERROR_MESSAGE_LENGTH = 500

  val SENTIMENTS: Set[String] = Set("positive", "negative", "neutral", "mixed")

  // Unauthorized, Payment Required, Forbidden, Not Found, Method Not Allowed, Proxy Authentication
  // Required, caused by the account, API key, base URL, model, or proxy
  private val CONFIG_ERRORS: Set[Int] = Set(401, 402, 403, 404, 405, 407)

  // Request Timeout, Conflict, Too Many Requests
  private val RETRYABLE_CLIENT_ERRORS: Set[Int] = Set(408, 409, 429)

  // Redirects are not followed, so a 3xx means a wrong base URL.
  private def isConfigError(status: Int): Boolean =
    CONFIG_ERRORS.contains(status) || (status >= 300 && status < 400)

  // All 5xx are retryable, including the non-standard 529 (overloaded) used by Anthropic.
  def isRetryableStatus(status: Int): Boolean =
    RETRYABLE_CLIENT_ERRORS.contains(status) || status >= 500
}

class OpenAiClient(config: AiConfig) extends AbstractAiClient(config) {

  private val chatCompletionsUri: URI = buildUri("/chat/completions")
  private val embeddingsUri: URI = buildUri("/embeddings")

  override protected def generateCompletion(model: String, prompt: AiPrompt): String = {
    val bodyNode = objectMapper.createObjectNode()
    bodyNode.put("model", model)
    val messages = bodyNode.putArray("messages")
    prompt.instructions.foreach { instructions =>
      messages.addObject().put("role", "system").put("content", instructions)
    }
    messages.addObject().put("role", "user").put("content", prompt.userMessage)

    val root = post(chatCompletionsUri, bodyNode, model)
    val choices = if (root != null) root.path("choices") else null
    if (choices == null || !choices.isArray || choices.isEmpty) {
      throw new AiFunctionException(
        s"No response from AI provider at $chatCompletionsUri for model $model")
    }

    val choice = choices.get(0)
    val message = choice.path("message")
    val refusal = message.path("refusal")
    if (refusal.isTextual && refusal.asText().nonEmpty) {
      throw new AiFunctionException(
        s"AI provider at $chatCompletionsUri for model $model refused to generate response",
        providerMessage = Some(refusal.asText()))
    }

    choice.path("finish_reason").asText() match {
      case OpenAiClient.FINISH_REASON_LENGTH =>
        throw new AiFunctionException(
          s"Response from AI provider at $chatCompletionsUri for model $model was truncated")
      case OpenAiClient.FINISH_REASON_CONTENT_FILTER =>
        throw new AiFunctionException(
          s"Response from AI provider at $chatCompletionsUri for model $model was filtered")
      case _ =>
    }

    val content = message.path("content")
    if (content.isTextual) {
      return content.asText()
    }
    // Some compatible servers return an array of parts, which may include thinking parts.
    val texts = content.elements().asScala
      .filter(_.path("type").asText() == OpenAiClient.CONTENT_TYPE_TEXT)
      .map(_.path("text"))
      .filter(_.isTextual)
      .map(_.asText())
      .toSeq
    if (texts.isEmpty) {
      throw new AiFunctionException(
        s"No response from AI provider at $chatCompletionsUri for model $model")
    }
    texts.mkString
  }

  override protected def generateEmbedding(model: String, text: String): Array[Float] = {
    val bodyNode = objectMapper.createObjectNode().put("model", model).put("input", text)
    val root = post(embeddingsUri, bodyNode, model)
    val embedding = if (root != null) root.path("data").path(0).path("embedding") else null
    if (embedding == null || !embedding.isArray || embedding.isEmpty) {
      throw new AiFunctionException(
        s"No embedding from AI provider at $embeddingsUri for model $model")
    }
    val vector = embedding.elements().asScala.map { element =>
      if (!element.isNumber || !JFloat.isFinite(element.floatValue())) {
        throw new AiFunctionException(
          s"Invalid embedding from AI provider at $embeddingsUri for model $model")
      }
      element.floatValue()
    }.toArray
    if (vector.forall(_ == 0)) {
      throw new AiFunctionException(
        s"AI provider at $embeddingsUri for model $model returned a zero vector")
    }
    vector
  }

  private def post(uri: URI, body: ObjectNode, model: String): JsonNode = {
    val headers = Map("Authorization" -> s"Bearer ${config.resolveApiKey()}")
    val responseBody = sendPostJson(uri, headers, objectMapper.writeValueAsString(body), model)
    try {
      objectMapper.readTree(responseBody)
    } catch {
      case e: JsonProcessingException =>
        throw new AiFunctionException(
          s"Failed to parse response from AI provider at $uri for model $model",
          e)
    }
  }
}

object OpenAiClient {
  private val CONTENT_TYPE_TEXT = "text"
  private val FINISH_REASON_LENGTH = "length"
  private val FINISH_REASON_CONTENT_FILTER = "content_filter"
}

class AnthropicClient(config: AiConfig) extends AbstractAiClient(config) {

  private val messagesUri: URI = buildUri("/v1/messages")

  override protected def generateEmbedding(model: String, text: String): Array[Float] =
    throw new IllegalArgumentException("Anthropic does not provide an embeddings API")

  override protected def generateCompletion(model: String, prompt: AiPrompt): String = {
    val bodyNode = objectMapper.createObjectNode()
    bodyNode.put("model", model)
    bodyNode.put("max_tokens", config.anthropicMaxTokens)
    prompt.instructions.foreach(bodyNode.put("system", _))
    bodyNode.putArray("messages").addObject()
      .put("role", "user")
      .put("content", prompt.userMessage)
    val requestBody = objectMapper.writeValueAsString(bodyNode)
    val headers = Map(
      "X-Api-Key" -> config.resolveApiKey(),
      "Anthropic-Version" -> config.anthropicVersion)
    val responseBody = sendPostJson(messagesUri, headers, requestBody, model)

    val root =
      try {
        objectMapper.readTree(responseBody)
      } catch {
        case e: JsonProcessingException =>
          throw new AiFunctionException(
            s"Failed to parse response from AI provider at $messagesUri for model $model",
            e)
      }

    val stopReason = if (root != null) root.path("stop_reason").asText() else ""
    if (AnthropicClient.TRUNCATED_STOP_REASONS.contains(stopReason)) {
      throw new AiFunctionException(
        s"Response from AI provider at $messagesUri for model $model was truncated " +
          s"(stop_reason: $stopReason), consider increasing " +
          s"'${AiConfig.OPTION_ANTHROPIC_MAX_TOKENS}' (current: ${config.anthropicMaxTokens})")
    }
    if (stopReason == AnthropicClient.STOP_REASON_REFUSAL) {
      throw new AiFunctionException(
        s"AI provider at $messagesUri for model $model refused to generate response")
    }

    val content = if (root != null) root.path("content") else null
    if (content == null || !content.isArray || content.isEmpty) {
      throw new AiFunctionException(
        s"No response from AI provider at $messagesUri for model $model")
    }

    // Thinking blocks may precede the text blocks.
    val texts = content.elements().asScala
      .filter(_.path("type").asText() == AnthropicClient.CONTENT_TYPE_TEXT)
      .map(_.path("text"))
      .filter(_.isTextual)
      .map(_.asText())
      .toSeq
    if (texts.isEmpty) {
      throw new AiFunctionException(
        s"No response from AI provider at $messagesUri for model $model")
    }

    texts.mkString
  }
}

object AnthropicClient {
  private val CONTENT_TYPE_TEXT = "text"
  private val TRUNCATED_STOP_REASONS = Set("max_tokens", "model_context_window_exceeded")
  // The content may be partial or a refusal message.
  private val STOP_REASON_REFUSAL = "refusal"
}

/**
 * Executor-side cache of [[AiClient]] instances keyed by [[AiConfig]].
 *
 * Spark serializes bound [[org.apache.spark.sql.connector.catalog.functions.ScalarFunction]]
 * instances per task; reusing clients via this registry avoids creating a new HTTP client,
 * connection pool, and completion cache on every task deserialization.
 */
object AiClientRegistry {
  private val MAX_CACHED_CLIENTS = 64L

  private val clients: Cache[AiConfig, AiClient] =
    CacheBuilder.newBuilder().maximumSize(MAX_CACHED_CLIENTS).build()

  def get(config: AiConfig): AiClient = {
    try {
      clients.get(config, () => createClient(config))
    } catch {
      case e @ (_: ExecutionException | _: UncheckedExecutionException) =>
        throw new AiFunctionException("Failed to initialize AI client", e.getCause, true)
    }
  }

  private def createClient(config: AiConfig): AiClient = config.provider match {
    case AiProvider.OpenAi => new OpenAiClient(config)
    case AiProvider.Anthropic => new AnthropicClient(config)
  }

  def clear(): Unit = {
    clients.invalidateAll()
  }
}
