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

import java.math.{BigDecimal => JBigDecimal}
import java.util.Locale

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.{ArrayNode, JsonNodeFactory, MissingNode, NullNode, ObjectNode}
import org.apache.spark.types.variant.{VariantBuilder, VariantSizeLimitException}
import org.apache.spark.unsafe.types.VariantVal

private[ai] object AiJson {
  val mapper: ObjectMapper = new ObjectMapper()
    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true))

  /** Parses the response of a model, which may be wrapped in a Markdown code block. */
  def parseResponse(response: String): JsonNode = {
    val trimmed = response.trim
    val json =
      if (trimmed.startsWith(CODE_BLOCK) && trimmed.contains('\n')) {
        trimmed.substring(trimmed.indexOf('\n') + 1).stripSuffix(CODE_BLOCK)
      } else {
        trimmed
      }
    try {
      mapper.readTree(json)
    } catch {
      // Jackson throws NumberFormatException if an exponent does not fit in an integer.
      case e @ (_: JsonProcessingException | _: NumberFormatException) =>
        throw invalidResponse("not a valid JSON", e)
    }
  }

  /** Parses a function argument, an invalid value fails the query. */
  def parseArgument(name: String, json: String): JsonNode = {
    try {
      mapper.readTree(json)
    } catch {
      case e @ (_: JsonProcessingException | _: NumberFormatException) =>
        throw new IllegalArgumentException(s"$name must be a valid JSON", e)
    }
  }

  def invalidResponse(reason: String, cause: Throwable = null): AiFunctionException =
    new AiFunctionException(s"Failed to parse AI response: $reason", cause)

  def confidenceScore(node: JsonNode): JsonNode = {
    val score = node.path(CONFIDENCE_SCORE)
    if (!score.isNumber || score.decimalValue().signum() < 0 ||
      score.decimalValue().compareTo(JBigDecimal.ONE) > 0) {
      throw invalidResponse(s"$CONFIDENCE_SCORE must be a number between 0 and 1")
    }
    score
  }

  val VALUE = "value"
  val CONFIDENCE_SCORE = "confidence_score"
  val RATIONALE = "rationale"

  private val CODE_BLOCK = "```"
}

/** The result of a versioned function. */
private[ai] object AiResult {

  val NULL: JsonNode = NullNode.getInstance()

  /** Returns the VARIANT of a versioned function, which has the error message of a failed row. */
  def toVariant(version: String)(compute: => JsonNode): VariantVal = {
    val (response, error) =
      try {
        (compute, None)
      } catch {
        case e: AiFunctionException if e.isRowFailure => (NULL, Some(e.getMessage))
      }
    try {
      encode(version, response, error)
    } catch {
      case _: JsonProcessingException | _: VariantSizeLimitException =>
        encode(version, NULL, Some("Failed to encode AI result as VARIANT"))
    }
  }

  private def encode(version: String, response: JsonNode, error: Option[String]): VariantVal = {
    val json = AiJson.mapper.createObjectNode()
    json.putObject("metadata").put("version", version)
    json.set[JsonNode]("response", response)
    json.put("error_message", error.orNull)
    val variant = VariantBuilder.parseJson(AiJson.mapper.writeValueAsString(json), false)
    new VariantVal(variant.getValue, variant.getMetadata)
  }
}

/** Validates the `options` argument of the versioned functions. */
private[ai] class AiFunctionOptions(
    funcName: String,
    version: String,
    supportedOptions: Set[String],
    options: Map[String, String]) {
  import AiFunctionOptions._

  options.get(VERSION).filter(_ != version).foreach { v =>
    throw new IllegalArgumentException(
      s"Version $v is not supported by $funcName. Supported versions: $version")
  }
  (options.keySet - VERSION -- supportedOptions).toSeq.sorted.headOption.foreach { option =>
    throw new IllegalArgumentException(
      s"Option '$option' is not supported by $funcName. " +
        s"Supported options: ${(supportedOptions + VERSION).toSeq.sorted.mkString(", ")}")
  }

  val instructions: Option[String] = options.get(INSTRUCTIONS)
  if (instructions.exists(_.length >= MAX_INSTRUCTIONS_LENGTH)) {
    throw new IllegalArgumentException(
      s"Option '$INSTRUCTIONS' must be less than $MAX_INSTRUCTIONS_LENGTH characters")
  }
  val multilabel: Boolean = getBoolean(MULTILABEL)
  val enableConfidenceScores: Boolean = getBoolean(ENABLE_CONFIDENCE_SCORES)
  val enableRationales: Boolean = getBoolean(ENABLE_RATIONALES)

  private def getBoolean(name: String): Boolean =
    options.get(name).map(_.toLowerCase(Locale.ROOT)).exists {
      case "true" => true
      case "false" => false
      case other =>
        throw new IllegalArgumentException(
          s"Option '$name' must be 'true' or 'false', got: '$other'")
    }
}

private[ai] object AiFunctionOptions {
  val VERSION = "version"
  val INSTRUCTIONS = "instructions"
  val MULTILABEL = "multilabel"
  val ENABLE_CONFIDENCE_SCORES = "enableConfidenceScores"
  val ENABLE_RATIONALES = "enableRationales"

  private val MAX_INSTRUCTIONS_LENGTH = 20000

  def instructionsPrompt(options: AiFunctionOptions): String =
    options.instructions
      .map(text => s"Instructions: ${AiJson.mapper.writeValueAsString(text)}\n")
      .getOrElse("")
}

private[ai] object ClassifyTask {
  import AiJson._

  val VERSION = "2.1"

  private val SUPPORTED_OPTIONS = Set(
    AiFunctionOptions.INSTRUCTIONS,
    AiFunctionOptions.MULTILABEL,
    AiFunctionOptions.ENABLE_CONFIDENCE_SCORES,
    AiFunctionOptions.ENABLE_RATIONALES)

  private val MIN_LABELS = 2
  private val MAX_LABELS = 500
  private val MAX_LABEL_LENGTH = 100
  private val MAX_DESCRIPTION_LENGTH = 1000

  def options(options: Map[String, String]): AiFunctionOptions =
    new AiFunctionOptions(AiFunctions.AI_CLASSIFY, VERSION, SUPPORTED_OPTIONS, options)

  val DEFAULT_OPTIONS: AiFunctionOptions = options(Map.empty)

  /** Returns the label names, from a JSON array of names or an object of names to descriptions. */
  def labelNames(labels: JsonNode): Set[String] = {
    val names =
      if (labels.isArray && labels.elements().asScala.forall(_.isTextual)) {
        labels.elements().asScala.map(_.asText()).toSeq
      } else if (labels.isObject && labels.elements().asScala.forall(_.isTextual)) {
        if (labels.elements().asScala.exists(_.asText().length > MAX_DESCRIPTION_LENGTH)) {
          throw new IllegalArgumentException(
            s"Label descriptions must be at most $MAX_DESCRIPTION_LENGTH characters")
        }
        labels.fieldNames().asScala.toSeq
      } else {
        throw new IllegalArgumentException(
          "labels must be a JSON array of label names, " +
            "or a JSON object of label names to descriptions")
      }
    val distinctNames = names.toSet
    if (distinctNames.size < MIN_LABELS || distinctNames.size > MAX_LABELS) {
      throw new IllegalArgumentException(
        s"labels must contain between $MIN_LABELS and $MAX_LABELS unique labels")
    }
    if (names.exists(name => name.isEmpty || name.length > MAX_LABEL_LENGTH)) {
      throw new IllegalArgumentException(
        s"Each label must be between 1 and $MAX_LABEL_LENGTH characters")
    }
    distinctNames
  }

  def prompt(content: String, labels: JsonNode, options: AiFunctionOptions): AiPrompt = {
    val quantity = if (options.multilabel) "all labels that apply" else "the best matching label"
    val confidenceScore =
      if (options.enableConfidenceScores) {
        s"""Add the key "$CONFIDENCE_SCORE" to each object, """ +
          "a number between 0 and 1 for how certain the label is.\n"
      } else {
        ""
      }
    val rationale =
      if (options.enableRationales) {
        s"""Add the key "$RATIONALE" to each object, """ +
          "a short justification for the label based on the text.\n"
      } else {
        ""
      }
    val instructions =
      s"Classify the text in the user message with $quantity " +
        "from the following JSON encoded labels.\n" +
        s"Labels: ${mapper.writeValueAsString(labels)}\n" +
        AiFunctionOptions.instructionsPrompt(options) +
        s"""Output a JSON array of objects with the key "$VALUE" set to the exact label name.\n""" +
        confidenceScore +
        rationale +
        "Output an empty JSON array if none of the labels applies.\n" +
        "Output only the JSON.\n" +
        "Do not output a code block for the JSON."
    AiPrompt.forText(instructions, content)
  }

  def parse(response: String, labelNames: Set[String], options: AiFunctionOptions): JsonNode = {
    val root = parseResponse(response)
    if (!root.isArray) {
      throw invalidResponse("expected a JSON array")
    }
    if (!options.multilabel && root.size() > 1) {
      throw invalidResponse("expected a single label")
    }
    root.elements().asScala.map(_.path(VALUE)).foreach { label =>
      if (!label.isTextual || !labelNames.contains(label.asText())) {
        throw invalidResponse("the label is not one of the provided labels")
      }
    }
    val result = mapper.createArrayNode()
    root.elements().asScala.distinctBy(_.path(VALUE).asText()).foreach { node =>
      val label = node.path(VALUE)
      val item = result.addObject().put(VALUE, label.asText())
      if (options.enableConfidenceScores) {
        item.set[JsonNode](CONFIDENCE_SCORE, confidenceScore(node))
      }
      if (options.enableRationales) {
        val rationale = node.path(RATIONALE)
        item.set[JsonNode](
          RATIONALE,
          if (rationale.isTextual) rationale else NullNode.getInstance())
      }
    }
    result
  }
}

private[ai] object ExtractTask {
  import AiJson._

  val VERSION = "2.1"

  private val SUPPORTED_OPTIONS = Set(
    AiFunctionOptions.INSTRUCTIONS,
    AiFunctionOptions.ENABLE_CONFIDENCE_SCORES)

  private val MAX_FIELDS = 256
  private val MAX_FIELD_NAME_LENGTH = 150
  private val MAX_NESTING_LEVELS = 12
  private val MAX_ENUM_LABELS = 500

  sealed trait FieldType
  case class ScalarField(typeName: String, enumLabels: Set[String] = Set.empty) extends FieldType
  case class ObjectField(fields: Seq[(String, FieldType)]) extends FieldType
  case class ArrayField(items: FieldType) extends FieldType

  private val STRING = "string"
  private val INTEGER = "integer"
  private val NUMBER = "number"
  private val BOOLEAN = "boolean"
  private val ENUM = "enum"

  def options(options: Map[String, String]): AiFunctionOptions =
    new AiFunctionOptions(AiFunctions.AI_EXTRACT, VERSION, SUPPORTED_OPTIONS, options)

  val DEFAULT_OPTIONS: AiFunctionOptions = options(Map.empty)

  /** Parses a JSON array of field names, or a JSON object of field names to definitions. */
  def parseSchema(schema: JsonNode): ObjectField = {
    val root =
      if (schema.isArray && schema.elements().asScala.forall(_.isTextual)) {
        ObjectField(schema.elements().asScala.map(_.asText() -> ScalarField(STRING)).toSeq)
      } else if (schema.isObject) {
        parseFields(schema, 1)
      } else {
        throw new IllegalArgumentException(
          "schema must be a JSON array of field names, " +
            "or a JSON object of field names to definitions")
      }
    val names = fieldNames(root)
    if (names.isEmpty || names.size > MAX_FIELDS) {
      throw new IllegalArgumentException(s"schema must contain between 1 and $MAX_FIELDS fields")
    }
    if (names.exists(name => name.isEmpty || name.length > MAX_FIELD_NAME_LENGTH)) {
      throw new IllegalArgumentException(
        s"Each field name must be between 1 and $MAX_FIELD_NAME_LENGTH characters")
    }
    if (root.fields.map(_._1).distinct.size != root.fields.size) {
      throw new IllegalArgumentException("schema must not contain duplicate fields")
    }
    root
  }

  private def fieldNames(fieldType: FieldType): Seq[String] = fieldType match {
    case ObjectField(fields) => fields.flatMap { case (name, child) => name +: fieldNames(child) }
    case ArrayField(items) => fieldNames(items)
    case _: ScalarField => Nil
  }

  private def checkNestingLevel(level: Int): Unit = {
    if (level > MAX_NESTING_LEVELS) {
      throw new IllegalArgumentException(
        s"schema must not have more than $MAX_NESTING_LEVELS levels of nesting")
    }
  }

  private def parseFields(node: JsonNode, level: Int): ObjectField = {
    checkNestingLevel(level)
    ObjectField(node.fields().asScala.map { entry =>
      entry.getKey -> parseField(entry.getKey, entry.getValue, level)
    }.toSeq)
  }

  private def parseField(name: String, node: JsonNode, level: Int): FieldType = {
    node.path("type").asText() match {
      case typeName @ (STRING | INTEGER | NUMBER | BOOLEAN) => ScalarField(typeName)
      case ENUM =>
        val labels = node.path("labels")
        if (!labels.isArray || labels.isEmpty || labels.size() > MAX_ENUM_LABELS ||
          !labels.elements().asScala.forall(_.isTextual)) {
          throw new IllegalArgumentException(
            s"Enum field '$name' must have between 1 and $MAX_ENUM_LABELS string labels")
        }
        ScalarField(ENUM, labels.elements().asScala.map(_.asText()).toSet)
      case "object" if node.path("properties").isObject =>
        parseFields(node.path("properties"), level + 1)
      case "array" if node.path("items").isObject =>
        checkNestingLevel(level + 1)
        ArrayField(parseField(name, node.path("items"), level + 1))
      case _ =>
        throw new IllegalArgumentException(
          s"Invalid definition of field '$name', type must be one of string, integer, number, " +
            "boolean, enum, object with properties, or array with items")
    }
  }

  /**
   * Returns the format of the response, e.g. `{"name": <string>, "ids": [<integer>, ...]}`. With
   * only the schema, models often output its structure, e.g. `{"name": {"type": "string", ...}}`.
   */
  private def outputFormat(fieldType: FieldType, options: AiFunctionOptions): String =
    fieldType match {
      case ObjectField(fields) =>
        fields.map { case (name, child) =>
          s"${mapper.writeValueAsString(name)}: ${outputFormat(child, options)}"
        }.mkString("{", ", ", "}")
      case ArrayField(items) => s"[${outputFormat(items, options)}, ...]"
      case ScalarField(typeName, _) if options.enableConfidenceScores =>
        s"""{"$VALUE": <$typeName>, "$CONFIDENCE_SCORE": <number>}"""
      case ScalarField(typeName, _) => s"<$typeName>"
    }

  def prompt(
      content: String,
      schema: JsonNode,
      fields: ObjectField,
      options: AiFunctionOptions): AiPrompt = {
    val confidenceScore =
      if (options.enableConfidenceScores) {
        s""""$CONFIDENCE_SCORE" is a number between 0 and 1 for how certain the value is.\n"""
      } else {
        ""
      }
    val instructions =
      "Extract the fields of the JSON encoded schema from the text in the user message.\n" +
        s"Schema: ${mapper.writeValueAsString(schema)}\n" +
        AiFunctionOptions.instructionsPrompt(options) +
        "Output a JSON object in this format, with each <type> replaced by a value of the type:\n" +
        outputFormat(fields, options) + "\n" +
        confidenceScore +
        "Output null for the value of a field that is not in the text.\n" +
        "Output only the JSON.\n" +
        "Do not output a code block for the JSON."
    AiPrompt.forText(instructions, content)
  }

  def parse(response: String, schema: ObjectField, options: AiFunctionOptions): JsonNode = {
    val root = parseResponse(response)
    if (!root.isObject) {
      throw invalidResponse("expected a JSON object")
    }
    convert("response", root, schema, options.enableConfidenceScores)
  }

  private def convert(
      name: String,
      node: JsonNode,
      fieldType: FieldType,
      withConfidenceScore: Boolean): JsonNode = {
    val isAbsent = node.isNull || node.isMissingNode
    fieldType match {
      case ObjectField(fields) =>
        if (!isAbsent && !node.isObject) {
          throw invalidResponse(s"field '$name' is not an object")
        }
        val result = mapper.createObjectNode()
        fields.foreach { case (childName, childType) =>
          val child = if (isAbsent) MissingNode.getInstance() else node.path(childName)
          result.set[JsonNode](
            childName,
            convert(childName, child, childType, withConfidenceScore))
        }
        result
      case ArrayField(items) =>
        if (!isAbsent && !node.isArray) {
          throw invalidResponse(s"field '$name' is not an array")
        }
        val result: ArrayNode = mapper.createArrayNode()
        node.elements().asScala.foreach { item =>
          result.add(convert(name, item, items, withConfidenceScore))
        }
        result
      case scalar: ScalarField =>
        val result: ObjectNode = mapper.createObjectNode()
        // A scalar which is not wrapped must not be taken as absent.
        if (withConfidenceScore && !isAbsent && !node.isObject) {
          throw invalidResponse(s"field '$name' is not an object with the key '$VALUE'")
        }
        val value =
          convertScalar(name, if (withConfidenceScore) node.path(VALUE) else node, scalar)
        result.set[JsonNode](VALUE, value)
        if (withConfidenceScore) {
          // The score is for the value of the model, which may be a discarded enum label.
          result.set[JsonNode](CONFIDENCE_SCORE, if (value.isNull) value else confidenceScore(node))
        }
        result
    }
  }

  private def convertScalar(name: String, node: JsonNode, scalar: ScalarField): JsonNode = {
    val factory = mapper.getNodeFactory
    if (node.isNull || node.isMissingNode) {
      factory.nullNode()
    } else {
      scalar.typeName match {
        case STRING if node.isValueNode => factory.textNode(node.asText())
        case INTEGER if node.isNumber =>
          try {
            factory.numberNode(node.decimalValue().longValueExact())
          } catch {
            case e: ArithmeticException =>
              throw invalidResponse(s"field '$name' is not a 64-bit integer", e)
          }
        case NUMBER if node.isNumber && !node.doubleValue().isInfinite => node
        case BOOLEAN if node.isBoolean => node
        case ENUM if node.isTextual =>
          if (scalar.enumLabels.contains(node.asText())) node else factory.nullNode()
        case typeName => throw invalidResponse(s"field '$name' is not of type $typeName")
      }
    }
  }
}

private[ai] object MaskTask {
  import AiJson._

  val VERSION = "2.0"

  val DEFAULT_CLASSIFIERS: Seq[String] = Seq(
    "NAME",
    "EMAIL_ADDRESS",
    "PHONE_NUMBER",
    "STREET_ADDRESS",
    "DATE_OF_BIRTH",
    "AGE",
    "US_SSN",
    "US_ITIN",
    "PASSPORT",
    "DRIVER_LICENSE",
    "CREDIT_CARD",
    "CARD_SECURITY_CODE",
    "CARD_EXPIRATION_DATE",
    "CARD_PIN",
    "BANK_NUMBER",
    "IBAN_CODE",
    "IP_ADDRESS",
    "SECRET")

  private val SUPPORTED_CLASSIFIERS: Set[String] = DEFAULT_CLASSIFIERS.toSet ++ Set(
    "GEO_COORDINATES",
    "MEDICAL_LICENSE",
    "URL",
    "VIN",
    "LICENSE_PLATE",
    "MAC_ADDRESS",
    "IMEI",
    "ETHNICITY",
    "MARITAL_STATUS",
    "SEXUAL_ORIENTATION",
    "CRIMINAL_BACKGROUND",
    "HEALTH_DATA",
    "BIOMETRIC_DATA",
    "GENETIC_DATA",
    "RELIGIOUS_BELIEF",
    "POLITICAL_OPINION",
    "TRADE_UNION_MEMBERSHIP",
    "US_BANK_NUMBER",
    "US_DRIVER_LICENSE",
    "US_PASSPORT",
    "UK_NHS",
    "UK_NINO",
    "UK_UTR",
    "DE_ID_CARD",
    "DE_SVNR",
    "DE_TAX_ID",
    "AU_TFN",
    "AU_MEDICARE",
    "BR_CPF",
    "BR_CNPJ",
    "BR_RG",
    "BR_PIS",
    "BR_TITULO_ELEITOR",
    "BR_CNS",
    "IN_AADHAAR",
    "IN_PAN",
    "IN_VOTER_ID",
    "IN_UAN",
    "IN_ESIC",
    "CA_SOCIAL_INSURANCE_NUMBER",
    "CA_HEALTH_NUMBER",
    "CA_PR_CARD",
    "JP_MY_NUMBER",
    "JP_PENSION_NUMBER",
    "IT_CODICE_FISCALE",
    "IT_PARTITA_IVA",
    "IT_ID_CARD",
    "MEDICAL_DEVICE_ID",
    "MEDICAL_RECORD_NUMBER",
    "HEALTH_PLAN_BENEFICIARY_NUMBER",
    "MEDICAL_DATE",
    "NL_BSN",
    "FR_NIR",
    "FR_TAX_ID",
    "FR_ID_CARD",
    "ES_DNI",
    "ES_NIE",
    "ES_BUSINESS_TAX_ID",
    "CH_AHV",
    "SE_PERSONNUMMER",
    "NO_FODSELSNUMMER",
    "NO_D_NUMBER",
    "DK_CPR",
    "CARD_TRACK_DATA",
    "SWIFT_CODE",
    "CREDIT_SCORE",
    "COMPENSATION",
    "EMPLOYMENT_STATUS",
    "POSTAL_CODE",
    "CITY",
    "COUNTRY",
    "PROVINCE")

  /** The function has no option other than the version. */
  def validateOptions(options: Map[String, String]): Unit =
    new AiFunctionOptions(AiFunctions.AI_MASK, VERSION, Set.empty, options)

  def validateClassifiers(classifiers: Seq[String]): Seq[String] = {
    if (classifiers.isEmpty) {
      throw new IllegalArgumentException(
        "The classifiers parameter must contain at least 1 classifier")
    }
    val names = classifiers.map(_.toUpperCase(Locale.ROOT)).distinct
    val unknown = names.filterNot(SUPPORTED_CLASSIFIERS.contains)
    if (unknown.nonEmpty) {
      throw new IllegalArgumentException(
        s"Invalid ${AiFunctions.AI_MASK} classifiers: ${unknown.mkString(", ")}")
    }
    names
  }

  def prompt(content: String, classifiers: Seq[String]): AiPrompt = {
    val instructions =
      "Mask the values for each of the JSON encoded labels in the text in the user message.\n" +
        s"Labels: ${mapper.writeValueAsString(classifiers.asJava)}\n" +
        "Replace each value with its label in square brackets, such as [NAME].\n" +
        "Only if a label has multiple different values, number them in order of appearance, " +
        "such as [NAME_1] and [NAME_2], and use the same number for the same value.\n" +
        "Do not change the rest of the text.\n" +
        "Output only the masked text."
    AiPrompt.forText(instructions, content)
  }
}
