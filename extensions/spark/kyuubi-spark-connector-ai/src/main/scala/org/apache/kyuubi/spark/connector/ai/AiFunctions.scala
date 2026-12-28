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

import com.fasterxml.jackson.databind.node.TextNode
import org.apache.spark.sql.catalyst.util.{ArrayData, MapData}
import org.apache.spark.sql.connector.catalog.functions.{BoundFunction, ScalarFunction, UnboundFunction}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}

object AiFunctions {
  val AI_ANALYZE_SENTIMENT = "ai_analyze_sentiment"
  val AI_CLASSIFY = "ai_classify"
  val AI_EXTRACT = "ai_extract"
  val AI_FIX_GRAMMAR = "ai_fix_grammar"
  val AI_GEN = "ai_gen"
  val AI_MASK = "ai_mask"
  val AI_SIMILARITY = "ai_similarity"
  val AI_SUMMARIZE = "ai_summarize"
  val AI_TRANSLATE = "ai_translate"

  val ALL_NAMES: Seq[String] = Seq(
    AI_ANALYZE_SENTIMENT,
    AI_CLASSIFY,
    AI_EXTRACT,
    AI_FIX_GRAMMAR,
    AI_GEN,
    AI_MASK,
    AI_SIMILARITY,
    AI_SUMMARIZE,
    AI_TRANSLATE)

  val FACTORIES: Map[String, AiConfig => UnboundFunction] = Map(
    AI_ANALYZE_SENTIMENT -> (new AiAnalyzeSentiment(_)),
    AI_CLASSIFY -> (new AiClassify(_)),
    AI_EXTRACT -> (new AiExtract(_)),
    AI_FIX_GRAMMAR -> (new AiFixGrammar(_)),
    AI_GEN -> (new AiGen(_)),
    AI_MASK -> (new AiMask(_)),
    AI_SIMILARITY -> (new AiSimilarity(_)),
    AI_SUMMARIZE -> (new AiSummarize(_)),
    AI_TRANSLATE -> (new AiTranslate(_)))

  val STRING_ARRAY_TYPE: DataType = ArrayType(StringType)
  val STRING_MAP_TYPE: DataType = MapType(StringType, StringType)

  private[ai] def checkArity(funcName: String, inputType: StructType, expected: Int): Unit = {
    val actual = inputType.fields.length
    if (actual != expected) {
      throw new UnsupportedOperationException(
        s"$funcName expects $expected argument(s), got $actual")
    }
  }

  private[ai] def checkArity(
      funcName: String,
      inputType: StructType,
      min: Int,
      max: Int): Unit = {
    val actual = inputType.fields.length
    if (actual < min || actual > max) {
      throw new UnsupportedOperationException(
        s"$funcName expects $min to $max arguments, got $actual")
    }
  }

  /** Returns the type to read the content argument as, which is either STRING or VARIANT. */
  private[ai] def contentType(funcName: String, inputType: StructType): DataType = {
    inputType.fields(0).dataType match {
      case VariantType => VariantType
      case dataType if isStringCompatible(dataType) => StringType
      case dataType =>
        throw new UnsupportedOperationException(
          s"$funcName expects STRING or VARIANT for argument 1, got ${dataType.simpleString}")
    }
  }

  private[ai] def checkOptionsArg(funcName: String, inputType: StructType, index: Int): Unit = {
    inputType.fields(index).dataType match {
      case MapType(keyType, valueType, _)
          if isStringCompatible(keyType) && isStringCompatible(valueType) =>
      case dataType =>
        throw new UnsupportedOperationException(
          s"$funcName expects MAP<STRING, STRING> for argument ${index + 1}, " +
            s"got ${dataType.simpleString}")
    }
  }

  private[ai] def checkStringArg(funcName: String, inputType: StructType, index: Int): Unit = {
    val dataType = inputType.fields(index).dataType
    if (!isStringCompatible(dataType)) {
      throw new UnsupportedOperationException(
        s"$funcName expects STRING for argument ${index + 1}, got ${dataType.simpleString}")
    }
  }

  private[ai] def checkStringArrayArg(funcName: String, inputType: StructType, index: Int): Unit = {
    val dataType = inputType.fields(index).dataType
    if (!isStringArrayCompatible(dataType)) {
      throw new UnsupportedOperationException(
        s"$funcName expects ARRAY<STRING> for argument ${index + 1}, got ${dataType.simpleString}")
    }
  }

  private def isStringCompatible(dataType: DataType): Boolean = dataType match {
    case _: StringType | _: CharType | _: VarcharType | NullType => true
    case _ => false
  }

  private def isStringArrayCompatible(dataType: DataType): Boolean = dataType match {
    case ArrayType(elementType, _) => isStringCompatible(elementType)
    case NullType => true
    case _ => false
  }
}

abstract class AiScalarFunction[R](protected val config: AiConfig) extends ScalarFunction[R] {

  override def isResultNullable(): Boolean = true

  override def isDeterministic(): Boolean = false

  override def canonicalName(): String =
    s"org.apache.kyuubi.spark.connector.ai.${name()}" +
      inputTypes().map(_.simpleString).mkString("(", ",", ")")

  protected def client(): AiClient = AiClientRegistry.get(config)

  protected def toStringSeq(values: ArrayData): Seq[String] = {
    (0 until values.numElements()).map { i =>
      if (values.isNullAt(i)) {
        throw new IllegalArgumentException(s"Array argument of ${name()} must not contain null")
      }
      values.getUTF8String(i).toString
    }
  }

  protected def toStringMap(values: MapData): Map[String, String] = {
    if (values == null) {
      Map.empty
    } else {
      toStringSeq(values.keyArray()).zip(toStringSeq(values.valueArray())).toMap
    }
  }

  override def equals(other: Any): Boolean = other match {
    case that: AiScalarFunction[_] =>
      getClass == that.getClass && config == that.config &&
      inputTypes().sameElements(that.inputTypes())
    case _ => false
  }

  override def hashCode(): Int = {
    31 * getClass.hashCode() + config.hashCode()
  }
}

class AiAnalyzeSentiment(config: AiConfig) extends UnboundFunction {
  override def name(): String = AiFunctions.AI_ANALYZE_SENTIMENT

  override def description(): String =
    "ai_analyze_sentiment(text) -> string: Perform sentiment analysis on text"

  override def bind(inputType: StructType): BoundFunction = {
    AiFunctions.checkArity(name(), inputType, 1)
    AiFunctions.checkStringArg(name(), inputType, 0)
    new AiAnalyzeSentimentBound(config)
  }
}

class AiAnalyzeSentimentBound(config: AiConfig) extends AiScalarFunction[UTF8String](config) {
  override def name(): String = AiFunctions.AI_ANALYZE_SENTIMENT
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = StringType

  def invoke(text: UTF8String): UTF8String = {
    if (text == null) {
      return null
    }
    client().analyzeSentiment(text.toString).map(UTF8String.fromString).orNull
  }
}

class AiClassify(config: AiConfig) extends UnboundFunction {
  override def name(): String = AiFunctions.AI_CLASSIFY

  override def description(): String =
    "ai_classify(content, labels[, options]) -> variant: Classify content with the provided labels"

  override def bind(inputType: StructType): BoundFunction = {
    AiFunctions.checkArity(name(), inputType, 2, 3)
    val contentType = AiFunctions.contentType(name(), inputType)
    AiFunctions.checkStringArg(name(), inputType, 1)
    val hasOptions = inputType.fields.length == 3
    if (hasOptions) {
      AiFunctions.checkOptionsArg(name(), inputType, 2)
    }
    new AiClassifyBound(config, contentType, hasOptions)
  }
}

class AiClassifyBound(config: AiConfig, contentType: DataType, hasOptions: Boolean)
  extends AiScalarFunction[VariantVal](config) {
  override def name(): String = AiFunctions.AI_CLASSIFY
  override def inputTypes(): Array[DataType] =
    Array(contentType, StringType) ++ (if (hasOptions) Some(AiFunctions.STRING_MAP_TYPE) else None)
  override def resultType(): DataType = VariantType

  def invoke(content: UTF8String, labels: UTF8String): VariantVal = invoke(content, labels, null)

  def invoke(content: VariantVal, labels: UTF8String): VariantVal = invoke(content, labels, null)

  def invoke(content: VariantVal, labels: UTF8String, options: MapData): VariantVal =
    invoke(if (content == null) null else UTF8String.fromString(content.toString), labels, options)

  def invoke(content: UTF8String, labels: UTF8String, options: MapData): VariantVal =
    AiResult.toVariant(ClassifyTask.VERSION) {
      if (content == null || labels == null) {
        AiResult.NULL
      } else {
        AiResult(client().classify(content.toString, labels.toString, toStringMap(options)))
      }
    }
}

class AiExtract(config: AiConfig) extends UnboundFunction {
  override def name(): String = AiFunctions.AI_EXTRACT

  override def description(): String =
    "ai_extract(content, schema[, options]) -> variant: Extract structured data from content"

  override def bind(inputType: StructType): BoundFunction = {
    AiFunctions.checkArity(name(), inputType, 2, 3)
    val contentType = AiFunctions.contentType(name(), inputType)
    AiFunctions.checkStringArg(name(), inputType, 1)
    val hasOptions = inputType.fields.length == 3
    if (hasOptions) {
      AiFunctions.checkOptionsArg(name(), inputType, 2)
    }
    new AiExtractBound(config, contentType, hasOptions)
  }
}

class AiExtractBound(config: AiConfig, contentType: DataType, hasOptions: Boolean)
  extends AiScalarFunction[VariantVal](config) {
  override def name(): String = AiFunctions.AI_EXTRACT
  override def inputTypes(): Array[DataType] =
    Array(contentType, StringType) ++ (if (hasOptions) Some(AiFunctions.STRING_MAP_TYPE) else None)
  override def resultType(): DataType = VariantType

  def invoke(content: UTF8String, schema: UTF8String): VariantVal = invoke(content, schema, null)

  def invoke(content: VariantVal, schema: UTF8String): VariantVal = invoke(content, schema, null)

  def invoke(content: VariantVal, schema: UTF8String, options: MapData): VariantVal = {
    if (ExtractTask.options(toStringMap(options)).enableCitations) {
      throw new IllegalArgumentException(
        s"Option '${AiFunctionOptions.ENABLE_CITATIONS}' requires a STRING content")
    }
    invoke(if (content == null) null else UTF8String.fromString(content.toString), schema, options)
  }

  def invoke(content: UTF8String, schema: UTF8String, options: MapData): VariantVal =
    AiResult.toVariant(ExtractTask.VERSION) {
      if (content == null || schema == null) {
        AiResult.NULL
      } else {
        client().extract(content.toString, schema.toString, toStringMap(options))
      }
    }
}

class AiFixGrammar(config: AiConfig) extends UnboundFunction {
  override def name(): String = AiFunctions.AI_FIX_GRAMMAR

  override def description(): String =
    "ai_fix_grammar(text) -> string: Correct grammatical errors in text"

  override def bind(inputType: StructType): BoundFunction = {
    AiFunctions.checkArity(name(), inputType, 1)
    AiFunctions.checkStringArg(name(), inputType, 0)
    new AiFixGrammarBound(config)
  }
}

class AiFixGrammarBound(config: AiConfig) extends AiScalarFunction[UTF8String](config) {
  override def name(): String = AiFunctions.AI_FIX_GRAMMAR
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = StringType

  def invoke(text: UTF8String): UTF8String = {
    if (text == null) {
      return null
    }
    UTF8String.fromString(client().fixGrammar(text.toString))
  }
}

class AiGen(config: AiConfig) extends UnboundFunction {
  override def name(): String = AiFunctions.AI_GEN

  override def description(): String =
    "ai_gen(prompt) -> string: Generate text based on a prompt"

  override def bind(inputType: StructType): BoundFunction = {
    AiFunctions.checkArity(name(), inputType, 1)
    AiFunctions.checkStringArg(name(), inputType, 0)
    new AiGenBound(config)
  }
}

class AiGenBound(config: AiConfig) extends AiScalarFunction[UTF8String](config) {
  override def name(): String = AiFunctions.AI_GEN
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = StringType

  def invoke(prompt: UTF8String): UTF8String = {
    if (prompt == null) {
      return null
    }
    UTF8String.fromString(client().generate(prompt.toString))
  }
}

class AiMask(config: AiConfig) extends UnboundFunction {
  override def name(): String = AiFunctions.AI_MASK

  override def description(): String =
    "ai_mask(content[, classifiers][, options]) -> variant: Mask sensitive data in content"

  override def bind(inputType: StructType): BoundFunction = {
    AiFunctions.checkArity(name(), inputType, 1, 3)
    AiFunctions.checkStringArg(name(), inputType, 0)
    val argumentTypes = inputType.fields.toSeq.map(_.dataType).drop(1) match {
      case Seq() => Nil
      case Seq(_: MapType) =>
        AiFunctions.checkOptionsArg(name(), inputType, 1)
        Seq(AiFunctions.STRING_MAP_TYPE)
      case others =>
        AiFunctions.checkStringArrayArg(name(), inputType, 1)
        if (others.length == 2) {
          AiFunctions.checkOptionsArg(name(), inputType, 2)
          Seq(AiFunctions.STRING_ARRAY_TYPE, AiFunctions.STRING_MAP_TYPE)
        } else {
          Seq(AiFunctions.STRING_ARRAY_TYPE)
        }
    }
    new AiMaskBound(config, argumentTypes)
  }
}

class AiMaskBound(config: AiConfig, argumentTypes: Seq[DataType])
  extends AiScalarFunction[VariantVal](config) {
  override def name(): String = AiFunctions.AI_MASK
  override def inputTypes(): Array[DataType] = (StringType +: argumentTypes).toArray
  override def resultType(): DataType = VariantType

  def invoke(content: UTF8String): VariantVal = invoke(content, null, null)

  def invoke(content: UTF8String, classifiers: ArrayData): VariantVal =
    invoke(content, classifiers, null)

  def invoke(content: UTF8String, options: MapData): VariantVal = invoke(content, null, options)

  def invoke(content: UTF8String, classifiers: ArrayData, options: MapData): VariantVal =
    AiResult.toVariant(MaskTask.VERSION) {
      MaskTask.validateOptions(toStringMap(options))
      if (content == null || content.numBytes() == 0) {
        AiResult.NULL
      } else {
        val names =
          if (classifiers == null) MaskTask.DEFAULT_CLASSIFIERS else toStringSeq(classifiers)
        AiResult(TextNode.valueOf(client().mask(content.toString, names)))
      }
    }
}

class AiSimilarity(config: AiConfig) extends UnboundFunction {
  override def name(): String = AiFunctions.AI_SIMILARITY

  override def description(): String =
    "ai_similarity(expr1, expr2) -> float: Compute the semantic similarity of two strings"

  override def bind(inputType: StructType): BoundFunction = {
    AiFunctions.checkArity(name(), inputType, 2)
    AiFunctions.checkStringArg(name(), inputType, 0)
    AiFunctions.checkStringArg(name(), inputType, 1)
    if (config.provider == AiProvider.Anthropic) {
      throw new UnsupportedOperationException(
        s"${name()} is not supported by provider ${config.provider.name}, " +
          "which does not provide an embeddings API")
    }
    if (config.similarityModel.isEmpty) {
      throw new UnsupportedOperationException(
        s"${name()} requires the AI catalog option '${AiConfig.OPTION_SIMILARITY_MODEL}' " +
          "to be set to an embedding model")
    }
    new AiSimilarityBound(config)
  }
}

class AiSimilarityBound(config: AiConfig) extends AiScalarFunction[java.lang.Float](config) {
  override def name(): String = AiFunctions.AI_SIMILARITY
  override def inputTypes(): Array[DataType] = Array(StringType, StringType)
  override def resultType(): DataType = FloatType

  // An embedding model returns nearly the same vector for the same text, unlike a chat model. Spark
  // allows only deterministic expressions in ORDER BY, which is the main use of this function.
  override def isDeterministic(): Boolean = true

  def invoke(text1: UTF8String, text2: UTF8String): java.lang.Float = {
    if (text1 == null || text2 == null) {
      return null
    }
    client().similarity(text1.toString, text2.toString)
  }
}

class AiSummarize(config: AiConfig) extends UnboundFunction {
  override def name(): String = AiFunctions.AI_SUMMARIZE

  override def description(): String =
    "ai_summarize(content[, max_words]) -> string: Summarize content"

  override def bind(inputType: StructType): BoundFunction = {
    AiFunctions.checkArity(name(), inputType, 1, 2)
    AiFunctions.checkStringArg(name(), inputType, 0)
    val hasMaxWords = inputType.fields.length == 2
    if (hasMaxWords) {
      inputType.fields(1).dataType match {
        case ByteType | ShortType | IntegerType | NullType =>
        case dataType =>
          throw new UnsupportedOperationException(
            s"${name()} expects INT for argument 2, got ${dataType.simpleString}")
      }
    }
    new AiSummarizeBound(config, hasMaxWords)
  }
}

class AiSummarizeBound(config: AiConfig, hasMaxWords: Boolean)
  extends AiScalarFunction[UTF8String](config) {
  override def name(): String = AiFunctions.AI_SUMMARIZE
  override def inputTypes(): Array[DataType] =
    if (hasMaxWords) Array(StringType, IntegerType) else Array(StringType)
  override def resultType(): DataType = StringType

  def invoke(content: UTF8String): UTF8String =
    invoke(content, AiSummarizeBound.DEFAULT_MAX_WORDS)

  def invoke(content: UTF8String, maxWords: Int): UTF8String = {
    if (content == null) {
      return null
    }
    UTF8String.fromString(client().summarize(content.toString, maxWords))
  }
}

object AiSummarizeBound {
  private val DEFAULT_MAX_WORDS = 50
}

class AiTranslate(config: AiConfig) extends UnboundFunction {
  override def name(): String = AiFunctions.AI_TRANSLATE

  override def description(): String =
    "ai_translate(text, language) -> string: Translate text to the specified language"

  override def bind(inputType: StructType): BoundFunction = {
    AiFunctions.checkArity(name(), inputType, 2)
    AiFunctions.checkStringArg(name(), inputType, 0)
    AiFunctions.checkStringArg(name(), inputType, 1)
    new AiTranslateBound(config)
  }
}

class AiTranslateBound(config: AiConfig) extends AiScalarFunction[UTF8String](config) {
  override def name(): String = AiFunctions.AI_TRANSLATE
  override def inputTypes(): Array[DataType] = Array(StringType, StringType)
  override def resultType(): DataType = StringType

  def invoke(text: UTF8String, language: UTF8String): UTF8String = {
    if (text == null || language == null) {
      return null
    }
    UTF8String.fromString(client().translate(text.toString, language.toString))
  }
}
