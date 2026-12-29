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
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.Locale

import scala.jdk.CollectionConverters._

import org.apache.spark.network.util.JavaUtils
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.slf4j.LoggerFactory

/**
 * Serializable configuration for AI DataSource V2 functions.
 *
 * All runtime resources (HTTP client, caches, semaphores) are created lazily on executors via
 * [[AiClientRegistry]] so this config object can be safely serialized in query plans.
 */
case class AiConfig(
    provider: AiProvider,
    model: String,
    baseUrl: String,
    apiKeySpec: String,
    analyzeSentimentModel: Option[String] = None,
    classifyModel: Option[String] = None,
    extractModel: Option[String] = None,
    fixGrammarModel: Option[String] = None,
    generateModel: Option[String] = None,
    maskModel: Option[String] = None,
    similarityModel: Option[String] = None,
    summarizeModel: Option[String] = None,
    translateModel: Option[String] = None,
    anthropicMaxTokens: Int = AiConfig.DEFAULT_ANTHROPIC_MAX_TOKENS,
    anthropicVersion: String = AiConfig.DEFAULT_ANTHROPIC_VERSION,
    connectTimeoutMs: Long = AiConfig.DEFAULT_CONNECT_TIMEOUT_MS,
    requestTimeoutMs: Long = AiConfig.DEFAULT_REQUEST_TIMEOUT_MS,
    cacheMaxSize: Long = AiConfig.DEFAULT_CACHE_MAX_SIZE,
    maxRetries: Int = AiConfig.DEFAULT_MAX_RETRIES,
    retryInitialBackoffMs: Long = AiConfig.DEFAULT_RETRY_INITIAL_BACKOFF_MS,
    maxConcurrencyPerExecutor: Int = AiConfig.DEFAULT_MAX_CONCURRENCY_PER_EXECUTOR)
  extends Serializable {

  apiKeySpec.trim match {
    case AiConfig.ENV_SECRET_PREFIX =>
      throw new IllegalArgumentException("Environment variable name for API key must not be empty")
    case AiConfig.FILE_SECRET_PREFIX =>
      throw new IllegalArgumentException("File path for API key must not be empty")
    case _ =>
  }

  def resolveApiKey(): String = {
    if (apiKeySpec.startsWith(AiConfig.ENV_SECRET_PREFIX)) {
      val envName = apiKeySpec.substring(AiConfig.ENV_SECRET_PREFIX.length).trim
      val value = Option(System.getenv(envName)).map(_.trim).filter(_.nonEmpty)
      value.getOrElse {
        throw new AiFunctionException(
          s"Environment variable '$envName' for AI API key is not set or empty",
          affectsAllRows = true)
      }
    } else if (apiKeySpec.startsWith(AiConfig.FILE_SECRET_PREFIX)) {
      val pathStr = apiKeySpec.substring(AiConfig.FILE_SECRET_PREFIX.length).trim
      try {
        val content = Files.readString(Paths.get(pathStr), StandardCharsets.UTF_8).trim
        if (content.isEmpty) {
          throw new AiFunctionException(
            s"API key file '$pathStr' is empty",
            affectsAllRows = true)
        }
        content
      } catch {
        case e: IOException =>
          throw new AiFunctionException(
            s"Failed to read AI API key from file '$pathStr'",
            e,
            affectsAllRows = true)
      }
    } else {
      apiKeySpec
    }
  }

  override def toString: String = {
    // Redact apiKeySpec and the user info of baseUrl so secrets never appear in EXPLAIN output or
    // logs.
    val redactedBaseUrl = baseUrl.replaceFirst("//[^/]*@", "//<redacted>@")
    s"AiConfig(provider=${provider.name}, model=$model, baseUrl=$redactedBaseUrl, " +
      s"apiKey=<redacted>, cacheMaxSize=$cacheMaxSize, maxRetries=$maxRetries, " +
      s"maxConcurrencyPerExecutor=$maxConcurrencyPerExecutor)"
  }
}

object AiConfig {
  private val LOG = LoggerFactory.getLogger(classOf[AiConfig])

  val OPTION_PROVIDER = "provider"
  val OPTION_MODEL = "model"
  // Per-function overrides, in the form of `<func_name>.model`.
  val OPTION_ANALYZE_SENTIMENT_MODEL = s"${AiFunctions.AI_ANALYZE_SENTIMENT}.model"
  val OPTION_CLASSIFY_MODEL = s"${AiFunctions.AI_CLASSIFY}.model"
  val OPTION_EXTRACT_MODEL = s"${AiFunctions.AI_EXTRACT}.model"
  val OPTION_FIX_GRAMMAR_MODEL = s"${AiFunctions.AI_FIX_GRAMMAR}.model"
  val OPTION_GENERATE_MODEL = s"${AiFunctions.AI_GEN}.model"
  val OPTION_MASK_MODEL = s"${AiFunctions.AI_MASK}.model"
  // An embedding model, so it does not fall back to `model`.
  val OPTION_SIMILARITY_MODEL = s"${AiFunctions.AI_SIMILARITY}.model"
  val OPTION_SUMMARIZE_MODEL = s"${AiFunctions.AI_SUMMARIZE}.model"
  val OPTION_TRANSLATE_MODEL = s"${AiFunctions.AI_TRANSLATE}.model"

  val OPTION_OPENAI_BASE_URL = "openai.baseUrl"
  val OPTION_OPENAI_API_KEY = "openai.apiKey"
  val OPTION_ANTHROPIC_BASE_URL = "anthropic.baseUrl"
  val OPTION_ANTHROPIC_API_KEY = "anthropic.apiKey"
  val OPTION_ANTHROPIC_MAX_TOKENS = "anthropic.maxTokens"
  val OPTION_ANTHROPIC_VERSION = "anthropic.version"

  val OPTION_HTTP_CONNECT_TIMEOUT = "http.connectTimeout"
  val OPTION_HTTP_REQUEST_TIMEOUT = "http.requestTimeout"
  val OPTION_CACHE_MAX_SIZE = "cache.maxSize"
  val OPTION_MAX_RETRIES = "maxRetries"
  val OPTION_RETRY_INITIAL_BACKOFF = "retry.initialBackoff"
  val OPTION_MAX_CONCURRENCY_PER_EXECUTOR = "maxConcurrencyPerExecutor"

  private val KNOWN_OPTIONS: Set[String] = Set(
    OPTION_PROVIDER,
    OPTION_MODEL,
    OPTION_ANALYZE_SENTIMENT_MODEL,
    OPTION_CLASSIFY_MODEL,
    OPTION_EXTRACT_MODEL,
    OPTION_FIX_GRAMMAR_MODEL,
    OPTION_GENERATE_MODEL,
    OPTION_MASK_MODEL,
    OPTION_SIMILARITY_MODEL,
    OPTION_SUMMARIZE_MODEL,
    OPTION_TRANSLATE_MODEL,
    OPTION_OPENAI_BASE_URL,
    OPTION_OPENAI_API_KEY,
    OPTION_ANTHROPIC_BASE_URL,
    OPTION_ANTHROPIC_API_KEY,
    OPTION_ANTHROPIC_MAX_TOKENS,
    OPTION_ANTHROPIC_VERSION,
    OPTION_HTTP_CONNECT_TIMEOUT,
    OPTION_HTTP_REQUEST_TIMEOUT,
    OPTION_CACHE_MAX_SIZE,
    OPTION_MAX_RETRIES,
    OPTION_RETRY_INITIAL_BACKOFF,
    OPTION_MAX_CONCURRENCY_PER_EXECUTOR).map(_.toLowerCase(Locale.ROOT))

  val DEFAULT_OPENAI_BASE_URL = "https://api.openai.com/v1"
  val DEFAULT_ANTHROPIC_BASE_URL = "https://api.anthropic.com"
  val DEFAULT_ANTHROPIC_MAX_TOKENS = 4096
  val DEFAULT_ANTHROPIC_VERSION = "2023-06-01"
  val DEFAULT_CONNECT_TIMEOUT_MS = 5000L
  val DEFAULT_REQUEST_TIMEOUT_MS = 300000L
  val DEFAULT_CACHE_MAX_SIZE = 1000L
  val DEFAULT_MAX_RETRIES = 3
  val DEFAULT_RETRY_INITIAL_BACKOFF_MS = 500L
  val DEFAULT_MAX_CONCURRENCY_PER_EXECUTOR = 20

  val ENV_SECRET_PREFIX = "env:"
  val FILE_SECRET_PREFIX = "file:"

  def fromOptions(options: CaseInsensitiveStringMap): AiConfig = {
    warnUnknownOptions(options)

    val provider = AiProvider.fromName(requireNonEmptyOption(options, OPTION_PROVIDER))
    val model = requireNonEmptyOption(options, OPTION_MODEL)

    val (baseUrl, apiKeySpec) = provider match {
      case AiProvider.OpenAi =>
        val url = getOption(options, OPTION_OPENAI_BASE_URL).getOrElse(DEFAULT_OPENAI_BASE_URL)
        val key = requireNonEmptyOption(options, OPTION_OPENAI_API_KEY)
        (validateBaseUrl(url), key)
      case AiProvider.Anthropic =>
        val url =
          getOption(options, OPTION_ANTHROPIC_BASE_URL).getOrElse(DEFAULT_ANTHROPIC_BASE_URL)
        val key = requireNonEmptyOption(options, OPTION_ANTHROPIC_API_KEY)
        (validateBaseUrl(url), key)
    }

    val anthropicMaxTokens = getPositiveInt(
      options,
      OPTION_ANTHROPIC_MAX_TOKENS,
      DEFAULT_ANTHROPIC_MAX_TOKENS)
    val anthropicVersion = getOption(options, OPTION_ANTHROPIC_VERSION)
      .getOrElse(DEFAULT_ANTHROPIC_VERSION)
    val connectTimeoutMs = getPositiveDurationMs(
      options,
      OPTION_HTTP_CONNECT_TIMEOUT,
      DEFAULT_CONNECT_TIMEOUT_MS)
    val requestTimeoutMs = getPositiveDurationMs(
      options,
      OPTION_HTTP_REQUEST_TIMEOUT,
      DEFAULT_REQUEST_TIMEOUT_MS)
    val cacheMaxSize = getNonNegativeLong(
      options,
      OPTION_CACHE_MAX_SIZE,
      DEFAULT_CACHE_MAX_SIZE)
    val maxRetries = getNonNegativeInt(
      options,
      OPTION_MAX_RETRIES,
      DEFAULT_MAX_RETRIES)
    val retryInitialBackoffMs = getPositiveDurationMs(
      options,
      OPTION_RETRY_INITIAL_BACKOFF,
      DEFAULT_RETRY_INITIAL_BACKOFF_MS)
    val maxConcurrencyPerExecutor = getPositiveInt(
      options,
      OPTION_MAX_CONCURRENCY_PER_EXECUTOR,
      DEFAULT_MAX_CONCURRENCY_PER_EXECUTOR)

    AiConfig(
      provider = provider,
      model = model,
      baseUrl = baseUrl,
      apiKeySpec = apiKeySpec,
      analyzeSentimentModel = getOption(options, OPTION_ANALYZE_SENTIMENT_MODEL),
      classifyModel = getOption(options, OPTION_CLASSIFY_MODEL),
      extractModel = getOption(options, OPTION_EXTRACT_MODEL),
      fixGrammarModel = getOption(options, OPTION_FIX_GRAMMAR_MODEL),
      generateModel = getOption(options, OPTION_GENERATE_MODEL),
      maskModel = getOption(options, OPTION_MASK_MODEL),
      similarityModel = getOption(options, OPTION_SIMILARITY_MODEL),
      summarizeModel = getOption(options, OPTION_SUMMARIZE_MODEL),
      translateModel = getOption(options, OPTION_TRANSLATE_MODEL),
      anthropicMaxTokens = anthropicMaxTokens,
      anthropicVersion = anthropicVersion,
      connectTimeoutMs = connectTimeoutMs,
      requestTimeoutMs = requestTimeoutMs,
      cacheMaxSize = cacheMaxSize,
      maxRetries = maxRetries,
      retryInitialBackoffMs = retryInitialBackoffMs,
      maxConcurrencyPerExecutor = maxConcurrencyPerExecutor)
  }

  private def warnUnknownOptions(options: CaseInsensitiveStringMap): Unit = {
    val unknownOptions = options.asCaseSensitiveMap().keySet().asScala.toSeq
      .filterNot(key => KNOWN_OPTIONS.contains(key.toLowerCase(Locale.ROOT)))
      .sorted
    if (unknownOptions.nonEmpty) {
      // Log only the names, a value may be a secret set under a misspelled name.
      LOG.warn("Ignoring unknown AI catalog options: {}", unknownOptions.mkString(", "))
    }
  }

  private def getOption(options: CaseInsensitiveStringMap, key: String): Option[String] = {
    Option(options.get(key)).map(_.trim).filter(_.nonEmpty)
  }

  private def requireNonEmptyOption(options: CaseInsensitiveStringMap, key: String): String = {
    getOption(options, key).getOrElse {
      throw new IllegalArgumentException(s"Missing required AI catalog option: '$key'")
    }
  }

  private def validateBaseUrl(baseUrl: String): String = {
    val uri = URI.create(baseUrl)
    if (uri.getScheme == null || (!uri.getScheme.equalsIgnoreCase("http") &&
        !uri.getScheme.equalsIgnoreCase("https"))) {
      throw new IllegalArgumentException(
        s"Invalid AI base URL '$baseUrl': scheme must be http or https")
    }
    if (uri.getHost == null || uri.getHost.isEmpty) {
      throw new IllegalArgumentException(s"Invalid AI base URL '$baseUrl': host is missing")
    }
    if (uri.getRawQuery != null || uri.getRawFragment != null) {
      throw new IllegalArgumentException("AI base URL must not contain a query or fragment")
    }
    baseUrl
  }

  private def getPositiveInt(
      options: CaseInsensitiveStringMap,
      key: String,
      defaultValue: Int): Int = {
    getOption(options, key).map { raw =>
      val value = parseInt(key, raw)
      if (value <= 0) {
        throw new IllegalArgumentException(s"AI catalog option '$key' must be > 0, got: $value")
      }
      value
    }.getOrElse(defaultValue)
  }

  private def getNonNegativeInt(
      options: CaseInsensitiveStringMap,
      key: String,
      defaultValue: Int): Int = {
    getOption(options, key).map { raw =>
      val value = parseInt(key, raw)
      if (value < 0) {
        throw new IllegalArgumentException(s"AI catalog option '$key' must be >= 0, got: $value")
      }
      value
    }.getOrElse(defaultValue)
  }

  private def getNonNegativeLong(
      options: CaseInsensitiveStringMap,
      key: String,
      defaultValue: Long): Long = {
    getOption(options, key).map { raw =>
      val value =
        try {
          raw.toLong
        } catch {
          case e: NumberFormatException =>
            throw new IllegalArgumentException(
              s"AI catalog option '$key' must be a valid long, got: '$raw'",
              e)
        }
      if (value < 0) {
        throw new IllegalArgumentException(s"AI catalog option '$key' must be >= 0, got: $value")
      }
      value
    }.getOrElse(defaultValue)
  }

  private def getPositiveDurationMs(
      options: CaseInsensitiveStringMap,
      key: String,
      defaultValue: Long): Long = {
    getOption(options, key).map { raw =>
      val ms =
        try {
          JavaUtils.timeStringAsMs(raw)
        } catch {
          case e: NumberFormatException =>
            throw new IllegalArgumentException(
              s"AI catalog option '$key' must be a valid duration, got: '$raw'",
              e)
        }
      if (ms <= 0) {
        throw new IllegalArgumentException(s"AI catalog option '$key' must be > 0, got: '$raw'")
      }
      ms
    }.getOrElse(defaultValue)
  }

  private def parseInt(key: String, raw: String): Int = {
    try {
      raw.toInt
    } catch {
      case e: NumberFormatException =>
        throw new IllegalArgumentException(
          s"AI catalog option '$key' must be a valid integer, got: '$raw'",
          e)
    }
  }
}
