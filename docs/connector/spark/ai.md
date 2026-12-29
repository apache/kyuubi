<!--
- Licensed to the Apache Software Foundation (ASF) under one or more
- contributor license agreements.  See the NOTICE file distributed with
- this work for additional information regarding copyright ownership.
- The ASF licenses this file to You under the Apache License, Version 2.0
- (the "License"); you may not use this file except in compliance with
- the License.  You may obtain a copy of the License at
-
-   http://www.apache.org/licenses/LICENSE-2.0
-
- Unless required by applicable law or agreed to in writing, software
- distributed under the License is distributed on an "AS IS" BASIS,
- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
- See the License for the specific language governing permissions and
- limitations under the License.
-->

# AI Functions

The Kyuubi Spark AI connector provides SQL functions that call a large language model (LLM) to analyze,
transform, and generate text. The functions follow the names, arguments, and return types of the latest
version of the [Databricks AI Functions](https://docs.databricks.com/aws/en/large-language-models/ai-functions).

The LLM is an external service. [OpenAI](https://platform.openai.com/) and
[Anthropic](https://platform.claude.com/) are supported directly, and other models can be used through
servers compatible with the OpenAI API, such as [Ollama](https://ollama.com/).

```{warning}
The functions send their input to the configured provider, which may charge for each request. Check that
your data is allowed to leave your environment, and try a query on a few rows before running it on a large
table.

The input text may contain instructions that change the result, so do not rely on the result for security
decisions if the text comes from an untrusted source.
```

## AI Functions Integration

The connector works with any Spark application, including the Kyuubi Spark SQL engine. To enable the AI
functions, you need to:

1. Reference the AI connector [dependencies](#ai-dependencies)
2. Set the Spark catalog [configurations](#ai-configurations)

(ai-dependencies)=

### Dependencies

The connector requires Spark 4.1 or later, and is available for Scala 2.13 only. A single jar works across
the supported Spark versions.

The only required package is kyuubi-spark-connector-ai_2.13-{{ release }}.jar, which can be found in the
[Maven Central](https://mvnrepository.com/artifact/org.apache.kyuubi/kyuubi-spark-connector-ai). To add it to
the Spark classpath, use one of these methods:

1. Put the jar into `$SPARK_HOME/jars` directly
2. Set `spark.jars=/path/to/kyuubi-spark-connector-ai_2.13-{{ release }}.jar`

(ai-configurations)=

### Configurations

Register a catalog, e.g. `ai`, in `$SPARK_HOME/conf/spark-defaults.conf`. The minimal configurations
for each provider are as follows.

OpenAI:

```properties
spark.sql.catalog.ai=org.apache.kyuubi.spark.connector.ai.AiFunctionCatalog
spark.sql.catalog.ai.provider=openai
spark.sql.catalog.ai.model=gpt-4o-mini
spark.sql.catalog.ai.openai.apiKey=env:OPENAI_API_KEY
```

Anthropic:

```properties
spark.sql.catalog.ai=org.apache.kyuubi.spark.connector.ai.AiFunctionCatalog
spark.sql.catalog.ai.provider=anthropic
spark.sql.catalog.ai.model=claude-haiku-5-5
spark.sql.catalog.ai.anthropic.apiKey=env:ANTHROPIC_API_KEY
```

Ollama, which requires an API key to be set but ignores its value:

```properties
spark.sql.catalog.ai=org.apache.kyuubi.spark.connector.ai.AiFunctionCatalog
spark.sql.catalog.ai.provider=openai
spark.sql.catalog.ai.model=llama3.3
spark.sql.catalog.ai.openai.baseUrl=http://ollama-host:11434/v1
spark.sql.catalog.ai.openai.apiKey=none
```

To use several providers or models side by side, register one catalog for each of them.

All options below are prefixed with `spark.sql.catalog.<catalog>.`. Unknown options are ignored with a
warning in the log.

|           Option            |           Default           |                                                      Meaning                                                      | Since  |
|-----------------------------|-----------------------------|-------------------------------------------------------------------------------------------------------------------|--------|
| `provider`                  | (required)                  | LLM provider, `openai` or `anthropic`.                                                                            | 1.14.0 |
| `model`                     | (required)                  | Model used by all functions, unless overridden for a function.                                                    | 1.14.0 |
| `<func_name>.model`         | value of `model`            | Model used by the given function, e.g. `ai_gen.model` for `ai_gen`. See below for `ai_similarity`.                | 1.14.0 |
| `ai_similarity.model`       | (none)                      | Embedding model, required by `ai_similarity`, e.g. `text-embedding-3-small`.                                      | 1.14.0 |
| `openai.baseUrl`            | `https://api.openai.com/v1` | Base URL of the OpenAI compatible server, usually ends with `/v1`.                                                | 1.14.0 |
| `openai.apiKey`             | (none)                      | API key, required by the `openai` provider. See [API Keys](#ai-api-keys).                                         | 1.14.0 |
| `anthropic.baseUrl`         | `https://api.anthropic.com` | Base URL of the Anthropic API, without `/v1`.                                                                     | 1.14.0 |
| `anthropic.apiKey`          | (none)                      | API key, required by the `anthropic` provider. See [API Keys](#ai-api-keys).                                      | 1.14.0 |
| `anthropic.maxTokens`       | `4096`                      | Maximum number of output tokens per request, including thinking tokens.                                           | 1.14.0 |
| `anthropic.version`         | `2023-06-01`                | Value of the `anthropic-version` request header.                                                                  | 1.14.0 |
| `http.connectTimeout`       | `5s`                        | Timeout for connecting to the provider.                                                                           | 1.14.0 |
| `http.requestTimeout`       | `5m`                        | Timeout for each request attempt.                                                                                 | 1.14.0 |
| `maxRetries`                | `3`                         | Maximum number of retries after a failed request, `0` disables retries.                                           | 1.14.0 |
| `retry.initialBackoff`      | `500ms`                     | Delay before the first retry, doubled for each further retry up to 1 minute, then randomly reduced by up to half. | 1.14.0 |
| `maxConcurrencyPerExecutor` | `20`                        | Maximum number of parallel requests in each executor.                                                             | 1.14.0 |
| `cache.maxSize`             | `64m`                       | Maximum memory for cached responses, and for cached embeddings, in each executor, `0` disables the cache.         | 1.14.0 |

(ai-api-keys)=

### API Keys

The `openai.apiKey` and `anthropic.apiKey` options accept:

1. `env:<name>`, the environment variable to read the key from
2. `file:<path>`, the local file to read the key from
3. the key itself, which is not recommended

Environment variables and files are read where the function runs, usually on the executors, so they must be
available on every executor. For example, an environment variable can be passed to the executors by
`spark.executorEnv.<name>`, and a file can be mounted from a Kubernetes Secret.

Spark may also run the functions on the driver, for example for inline `VALUES`, or `ai_similarity` with constant
arguments, so the driver needs the key and network access to the provider too.

The default `spark.redaction.regex` does not match the option names, so a key that is set directly is visible in
the `SET` output, on the web UI, and in the event logs. To redact it, add `api[.]?key` to the pattern:

```properties
spark.redaction.regex=(?i)secret|password|token|access[.]?key|credential|api[.]?key
```

## Functions

The functions are in the `ai` namespace of the catalog. The namespace can be omitted, so with a catalog named
`ai`, both `ai.ai.ai_gen` and `ai.ai_gen` work.

|                   Function                   | Return Type |                                              Description                                              | Since  |
|----------------------------------------------|-------------|-------------------------------------------------------------------------------------------------------|--------|
| `ai_analyze_sentiment(content)`              | string      | Return `positive`, `negative`, `neutral`, or `mixed`, or `NULL` if the sentiment can not be detected. | 1.14.0 |
| `ai_classify(content, labels[, options])`    | variant     | Classify the content with the labels. See [ai_classify](#ai-classify).                                | 1.14.0 |
| `ai_extract(content, schema[, options])`     | variant     | Extract structured data from the content. See [ai_extract](#ai-extract).                              | 1.14.0 |
| `ai_fix_grammar(content)`                    | string      | Correct grammatical errors in the content.                                                            | 1.14.0 |
| `ai_gen(prompt)`                             | string      | Generate text from the prompt.                                                                        | 1.14.0 |
| `ai_mask(content[, classifiers][, options])` | variant     | Replace sensitive data in the content with placeholders. See [ai_mask](#ai-mask).                     | 1.14.0 |
| `ai_similarity(expr1, expr2)`                | float       | Compute the semantic similarity of two strings. See [ai_similarity](#ai-similarity).                  | 1.14.0 |
| `ai_summarize(content[, max_words])`         | string      | Summarize the content in about `max_words` words, 50 by default, `0` for no limit.                    | 1.14.0 |
| `ai_translate(content, to_lang)`             | string      | Translate the content to the language, e.g. `es`.                                                     | 1.14.0 |

The functions that do not return a variant return `NULL` without calling the LLM if any
argument is `NULL`. Except for `ai_gen` and `ai_similarity`, blank content does not call the LLM either: the
result is `NULL` for `ai_analyze_sentiment`, an empty array for `ai_classify`, null values for `ai_extract`, and the
content itself for the other functions, except that `ai_mask` returns a null `response` for an empty string.

The output depends on the model, for example:

```sql
SELECT ai.ai_analyze_sentiment('I love Kyuubi');
-- positive

SELECT ai.ai_fix_grammar('I are happy. What you doing?');
-- I am happy. What are you doing?

SELECT ai.ai_gen('Describe Apache Kyuubi in one sentence');

SELECT ai.ai_summarize('Apache Kyuubi is a distributed and multi-tenant gateway to provide serverless SQL', 5);

SELECT ai.ai_translate('Hello', 'es');
-- Hola
```

(ai-similarity)=

### ai_similarity

`ai_similarity` returns the cosine similarity of the embeddings of two strings, which is between -1 and 1, and 1 for
equal strings. Use the score only for ranking. It requires the `openai` provider and an embedding model, which is
set by the `ai_similarity.model` option:

```properties
spark.sql.catalog.ai.ai_similarity.model=text-embedding-3-small
```

Anthropic does not provide embeddings, so register another catalog with the `openai` provider for this function.

```sql
SELECT comment
FROM (SELECT comment, ai.ai_similarity(comment, 'Delivery is slow') AS score FROM reviews)
ORDER BY score DESC
LIMIT 10;
```

Filter out empty strings, because some providers reject them, which fails the query.

Compute the score in a subquery as above, because `ORDER BY ai.ai_similarity(...) LIMIT n` also calls the function
on the driver.

### Functions Returning Variant

`ai_classify`, `ai_extract`, and `ai_mask` return a variant with the following fields:

1. `response`, the result, or null if the row failed or the content is `NULL`
2. `error_message`, the reason if the row failed, otherwise null
3. `metadata.version`, the version of the function

A failed row does not fail the query, so check `error_message` to find the rows without a result:

```sql
SELECT comment, r:response[0].value::string AS label, r:error_message::string AS error
FROM (SELECT comment, ai.ai_classify(comment, '["praise", "complaint"]') AS r FROM reviews);
```

`confidence_score` is estimated by the model itself, so it is not a calibrated probability.
It is null if the value is null.

`options` is a map of strings. Options which are not listed below are rejected.

If the `version` option is omitted, the default version in the tables below is used. A new version supported by a
later release of Kyuubi does not change the default, unless stated in the
[migration guide](../../deployment/migration-guide.md). Set `version` to make the query independent of the default.

(ai-classify)=

#### ai_classify

`labels` is a JSON string, either an array of 2 to 500 label names, or an object of label names to descriptions.
`content` is a string or a variant.

|          Option          | Default |                                Meaning                                 |
|--------------------------|---------|------------------------------------------------------------------------|
| `version`                | `2.1`   | Version of the function, only `2.1` is supported.                      |
| `instructions`           | (none)  | Description of the task to improve the result.                         |
| `multilabel`             | `false` | Whether to return all labels that apply instead of the best one.       |
| `enableConfidenceScores` | `false` | Whether to return a `confidence_score` between 0 and 1 for each label. |
| `enableRationales`       | `false` | Whether to return a short `rationale` for each label.                  |

```sql
SELECT ai.ai_classify('My password is leaked.', '["urgent", "not_urgent"]');
-- {"error_message":null,"metadata":{"version":"2.1"},"response":[{"value":"urgent"}]}

SELECT ai.ai_classify(
  'The product arrived broken, I want a refund.',
  '{"billing": "Payment or refund requests", "defect": "Damaged items"}',
  map('multilabel', 'true', 'enableConfidenceScores', 'true'));
```

`response` is an empty array if none of the labels applies.

(ai-extract)=

#### ai_extract

`schema` is a JSON string, either an array of field names, or an object of field names to definitions. The type of
a field is `string`, `integer`, `number`, `boolean`, `enum` with `labels`, `object` with `properties`, or `array`
with `items`. A field can have a `description`. `content` is a string or a variant.

|          Option          | Default |                                Meaning                                 |
|--------------------------|---------|------------------------------------------------------------------------|
| `version`                | `2.1`   | Version of the function, only `2.1` is supported.                      |
| `instructions`           | (none)  | Description of the task to improve the result.                         |
| `enableConfidenceScores` | `false` | Whether to return a `confidence_score` between 0 and 1 for each value. |

```sql
SELECT ai.ai_extract('John is 25 years old', '["name", "age"]');
-- {"error_message":null,"metadata":{"version":"2.1"},"response":{"age":{"value":"25"},"name":{"value":"John"}}}

SELECT r:response.name.value::string AS name, r:response.age.value::int AS age
FROM (
  SELECT ai.ai_extract(
    'John is 25 years old',
    '{"name": {"type": "string"}, "age": {"type": "integer", "description": "Age in years"}}') AS r);
-- John	25
```

The value of a field that is not found is null. An `integer` is limited to 64 bits, so use `string` for longer
numbers, such as IDs.

(ai-mask)=

#### ai_mask

`classifiers` is an array of the types of sensitive data to mask, which are the same as the
[classifiers of Databricks](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_mask), and are
case-insensitive. If it is omitted or `NULL`, the default classifiers are used: `NAME`, `EMAIL_ADDRESS`,
`PHONE_NUMBER`, `STREET_ADDRESS`, `DATE_OF_BIRTH`, `AGE`, `US_SSN`, `US_ITIN`, `PASSPORT`, `DRIVER_LICENSE`,
`CREDIT_CARD`, `CARD_SECURITY_CODE`, `CARD_EXPIRATION_DATE`, `CARD_PIN`, `BANK_NUMBER`, `IBAN_CODE`,
`IP_ADDRESS`, and `SECRET`. The only option is `version`, which must be `2.0`.

```sql
SELECT ai.ai_mask('Contact John at john@example.com', array('NAME', 'EMAIL_ADDRESS')):response::string;
-- Contact [NAME] at [EMAIL_ADDRESS]
```

Different values of the same type are numbered, such as `[NAME_1]` and `[NAME_2]`.

```{warning}
The masked text is written by the model, which may miss some of the sensitive data, or change other parts of
the text. The unmasked content is sent to the provider.
```

`error_message` does not include the error text of the provider, because it may quote the unmasked content.

### Calling Functions by Short Names

Switch the current catalog to call the functions without a prefix. Tables in other catalogs must then be
referenced by their full names.

```sql
USE ai;
SELECT ai_gen('Tell me a joke');
USE spark_catalog;
```

Since Spark 4.2, the functions can be added to the SQL path instead, which keeps the current catalog.

```sql
SET spark.sql.path.enabled=true;
SET PATH = system.builtin, system.session, ai.ai;
SELECT ai_gen('Tell me a joke');
```

## Performance and Cost

1. Each row sends one request, or two for `ai_similarity`, unless the response is cached. Filter the rows before
   calling the functions, and save the results to a table if they are used more than once, because running the
   query again may call the LLM again.
2. The cache is kept in the memory of each executor, and is not shared between executors. Tasks that request the
   same text at the same time may each call the LLM. The size limit applies to each distinct catalog configuration.
3. `maxConcurrencyPerExecutor` applies to each executor and each distinct catalog configuration. It is neither
   a limit for the whole application nor a rate limit. A task sends one request at a time, so an executor sends
   at most as many parallel requests as it has running tasks. To reduce the load on the provider, also limit the
   number of executors.
4. Connection failures, timeouts, and HTTP status 408, 409, 429, and 5xx are retried. With the default options, a
   provider that does not respond can block a task for about 20 minutes. Reduce `http.requestTimeout` or
   `maxRetries` to fail earlier.
5. `EXPLAIN` may call the LLM if the input is constant, for example inline `VALUES`, because Spark evaluates
   such queries during planning.

## Limitations

1. For the functions that do not return a variant, the query fails if a request still fails after the retries, the model
   refuses to answer, or the response is truncated. If a response from Anthropic is truncated, increase
   `anthropic.maxTokens`. The functions that return a variant report these errors in the row, and only fail the
   query for errors that affect all rows, i.e. a missing API key, a redirect (HTTP status 3xx), or HTTP
   status 401, 402, 403, 404, 405, and 407.
2. Except for `ai_similarity`, the results are not deterministic, so Spark does not allow the functions in
   `ORDER BY` or inside aggregate functions, such as `count(ai.ai_gen(text))`. Call the function in a subquery first:

```sql
SELECT sentiment, count(*)
FROM (SELECT ai.ai_analyze_sentiment(comment) AS sentiment FROM reviews)
GROUP BY sentiment;
```

