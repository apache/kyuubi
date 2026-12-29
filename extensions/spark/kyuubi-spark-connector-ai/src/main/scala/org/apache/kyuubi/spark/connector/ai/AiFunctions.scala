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
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.ArrayData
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
      case NullType =>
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

/**
 * A function with multiple signatures has a subclass for each of them. `bind` chooses the subclass,
 * so the signature is not checked for each row.
 *
 * Each subclass must override `produceResult` itself, as Spark does not find an inherited method.
 */
abstract class AiScalarFunction[R](protected val config: AiConfig) extends ScalarFunction[R] {

  override def isResultNullable(): Boolean = true

  override def isDeterministic(): Boolean = false

  override def canonicalName(): String =
    s"org.apache.kyuubi.spark.connector.ai.${name()}" +
      inputTypes().map(_.simpleString).mkString("(", ",", ")")

  protected def client(): AiClient = AiClientRegistry.get(config)

  /** Returns the options argument, or an empty map if it is null. */
  protected def getOptions(input: InternalRow, ordinal: Int): Map[String, String] = {
    if (input.isNullAt(ordinal)) {
      Map.empty
    } else {
      val options = input.getMap(ordinal)
      val keys = options.keyArray()
      val values = options.valueArray()
      (0 until options.numElements()).iterator.map { i =>
        val key = keys.getUTF8String(i).toString
        if (values.isNullAt(i)) {
          throw new IllegalArgumentException(s"Option '$key' of ${name()} must not be null")
        }
        key -> values.getUTF8String(i).toString
      }.toMap
    }
  }

  protected def toStringSeq(values: ArrayData): Seq[String] = {
    (0 until values.numElements()).map { i =>
      if (values.isNullAt(i)) {
        throw new IllegalArgumentException(s"Array argument of ${name()} must not contain null")
      }
      values.getUTF8String(i).toString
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

  override def produceResult(input: InternalRow): UTF8String = {
    if (input.isNullAt(0)) {
      return null
    }
    client().analyzeSentiment(input.getString(0)).map(UTF8String.fromString).orNull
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
    (contentType, hasOptions) match {
      case (VariantType, false) => new AiClassifyVariantBound(config)
      case (VariantType, true) => new AiClassifyVariantWithOptionsBound(config)
      case (_, false) => new AiClassifyStringBound(config)
      case (_, true) => new AiClassifyStringWithOptionsBound(config)
    }
  }
}

abstract class AiClassifyBound(config: AiConfig) extends AiScalarFunction[VariantVal](config) {
  override def name(): String = AiFunctions.AI_CLASSIFY
  override def resultType(): DataType = VariantType

  protected def classify(
      input: InternalRow,
      content: => String,
      options: AiFunctionOptions = ClassifyTask.DEFAULT_OPTIONS): VariantVal =
    AiResult.toVariant(ClassifyTask.VERSION) {
      if (input.isNullAt(0) || input.isNullAt(1)) {
        AiResult.NULL
      } else {
        client().classify(content, input.getString(1), options)
      }
    }
}

class AiClassifyStringBound(config: AiConfig) extends AiClassifyBound(config) {
  override def inputTypes(): Array[DataType] = Array(StringType, StringType)

  override def produceResult(input: InternalRow): VariantVal =
    classify(input, input.getString(0))
}

class AiClassifyStringWithOptionsBound(config: AiConfig) extends AiClassifyBound(config) {
  override def inputTypes(): Array[DataType] =
    Array(StringType, StringType, AiFunctions.STRING_MAP_TYPE)

  override def produceResult(input: InternalRow): VariantVal =
    classify(input, input.getString(0), ClassifyTask.options(getOptions(input, 2)))
}

class AiClassifyVariantBound(config: AiConfig) extends AiClassifyBound(config) {
  override def inputTypes(): Array[DataType] = Array(VariantType, StringType)

  override def produceResult(input: InternalRow): VariantVal =
    classify(input, input.getVariant(0).toString)
}

class AiClassifyVariantWithOptionsBound(config: AiConfig) extends AiClassifyBound(config) {
  override def inputTypes(): Array[DataType] =
    Array(VariantType, StringType, AiFunctions.STRING_MAP_TYPE)

  override def produceResult(input: InternalRow): VariantVal =
    classify(input, input.getVariant(0).toString, ClassifyTask.options(getOptions(input, 2)))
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
    (contentType, hasOptions) match {
      case (VariantType, false) => new AiExtractVariantBound(config)
      case (VariantType, true) => new AiExtractVariantWithOptionsBound(config)
      case (_, false) => new AiExtractStringBound(config)
      case (_, true) => new AiExtractStringWithOptionsBound(config)
    }
  }
}

abstract class AiExtractBound(config: AiConfig) extends AiScalarFunction[VariantVal](config) {
  override def name(): String = AiFunctions.AI_EXTRACT
  override def resultType(): DataType = VariantType

  protected def extract(
      input: InternalRow,
      content: => String,
      options: AiFunctionOptions = ExtractTask.DEFAULT_OPTIONS): VariantVal =
    AiResult.toVariant(ExtractTask.VERSION) {
      if (input.isNullAt(0) || input.isNullAt(1)) {
        AiResult.NULL
      } else {
        client().extract(content, input.getString(1), options)
      }
    }
}

class AiExtractStringBound(config: AiConfig) extends AiExtractBound(config) {
  override def inputTypes(): Array[DataType] = Array(StringType, StringType)

  override def produceResult(input: InternalRow): VariantVal =
    extract(input, input.getString(0))
}

class AiExtractStringWithOptionsBound(config: AiConfig) extends AiExtractBound(config) {
  override def inputTypes(): Array[DataType] =
    Array(StringType, StringType, AiFunctions.STRING_MAP_TYPE)

  override def produceResult(input: InternalRow): VariantVal =
    extract(input, input.getString(0), ExtractTask.options(getOptions(input, 2)))
}

class AiExtractVariantBound(config: AiConfig) extends AiExtractBound(config) {
  override def inputTypes(): Array[DataType] = Array(VariantType, StringType)

  override def produceResult(input: InternalRow): VariantVal =
    extract(input, input.getVariant(0).toString)
}

class AiExtractVariantWithOptionsBound(config: AiConfig) extends AiExtractBound(config) {
  override def inputTypes(): Array[DataType] =
    Array(VariantType, StringType, AiFunctions.STRING_MAP_TYPE)

  override def produceResult(input: InternalRow): VariantVal =
    extract(input, input.getVariant(0).toString, ExtractTask.options(getOptions(input, 2)))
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

  override def produceResult(input: InternalRow): UTF8String = {
    if (input.isNullAt(0)) {
      return null
    }
    UTF8String.fromString(client().fixGrammar(input.getString(0)))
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

  override def produceResult(input: InternalRow): UTF8String = {
    if (input.isNullAt(0)) {
      return null
    }
    UTF8String.fromString(client().generate(input.getString(0)))
  }
}

class AiMask(config: AiConfig) extends UnboundFunction {
  override def name(): String = AiFunctions.AI_MASK

  override def description(): String =
    "ai_mask(content[, classifiers][, options]) -> variant: Mask sensitive data in content"

  override def bind(inputType: StructType): BoundFunction = {
    AiFunctions.checkArity(name(), inputType, 1, 3)
    AiFunctions.checkStringArg(name(), inputType, 0)
    inputType.fields.toSeq.map(_.dataType).drop(1) match {
      case Seq() => new AiMaskContentBound(config)
      case Seq(_: MapType) =>
        AiFunctions.checkOptionsArg(name(), inputType, 1)
        new AiMaskWithOptionsBound(config)
      case Seq(_) =>
        AiFunctions.checkStringArrayArg(name(), inputType, 1)
        new AiMaskWithClassifiersBound(config)
      case _ =>
        AiFunctions.checkStringArrayArg(name(), inputType, 1)
        AiFunctions.checkOptionsArg(name(), inputType, 2)
        new AiMaskWithClassifiersAndOptionsBound(config)
    }
  }
}

abstract class AiMaskBound(config: AiConfig) extends AiScalarFunction[VariantVal](config) {
  override def name(): String = AiFunctions.AI_MASK
  override def resultType(): DataType = VariantType

  protected def mask(
      input: InternalRow,
      classifiers: => Seq[String],
      options: Map[String, String]): VariantVal =
    AiResult.toVariant(MaskTask.VERSION) {
      MaskTask.validateOptions(options)
      if (input.isNullAt(0) || input.getUTF8String(0).numBytes() == 0) {
        AiResult.NULL
      } else {
        TextNode.valueOf(client().mask(input.getString(0), classifiers))
      }
    }

  /** Returns the classifiers argument, or the default classifiers if it is null. */
  protected def getClassifiers(input: InternalRow, ordinal: Int): Seq[String] =
    if (input.isNullAt(ordinal)) MaskTask.DEFAULT_CLASSIFIERS
    else toStringSeq(input.getArray(ordinal))
}

class AiMaskContentBound(config: AiConfig) extends AiMaskBound(config) {
  override def inputTypes(): Array[DataType] = Array(StringType)

  override def produceResult(input: InternalRow): VariantVal =
    mask(input, MaskTask.DEFAULT_CLASSIFIERS, Map.empty)
}

class AiMaskWithClassifiersBound(config: AiConfig) extends AiMaskBound(config) {
  override def inputTypes(): Array[DataType] = Array(StringType, AiFunctions.STRING_ARRAY_TYPE)

  override def produceResult(input: InternalRow): VariantVal =
    mask(input, getClassifiers(input, 1), Map.empty)
}

class AiMaskWithOptionsBound(config: AiConfig) extends AiMaskBound(config) {
  override def inputTypes(): Array[DataType] = Array(StringType, AiFunctions.STRING_MAP_TYPE)

  override def produceResult(input: InternalRow): VariantVal =
    mask(input, MaskTask.DEFAULT_CLASSIFIERS, getOptions(input, 1))
}

class AiMaskWithClassifiersAndOptionsBound(config: AiConfig) extends AiMaskBound(config) {
  override def inputTypes(): Array[DataType] =
    Array(StringType, AiFunctions.STRING_ARRAY_TYPE, AiFunctions.STRING_MAP_TYPE)

  override def produceResult(input: InternalRow): VariantVal =
    mask(input, getClassifiers(input, 1), getOptions(input, 2))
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

  override def produceResult(input: InternalRow): java.lang.Float = {
    if (input.isNullAt(0) || input.isNullAt(1)) {
      return null
    }
    client().similarity(input.getString(0), input.getString(1))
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
    if (hasMaxWords) new AiSummarizeWithMaxWordsBound(config)
    else new AiSummarizeContentBound(config)
  }
}

abstract class AiSummarizeBound(config: AiConfig) extends AiScalarFunction[UTF8String](config) {
  override def name(): String = AiFunctions.AI_SUMMARIZE
  override def resultType(): DataType = StringType

  protected def summarize(input: InternalRow, maxWords: Int): UTF8String =
    UTF8String.fromString(client().summarize(input.getString(0), maxWords))
}

object AiSummarizeBound {
  private[ai] val DEFAULT_MAX_WORDS = 50
}

class AiSummarizeContentBound(config: AiConfig) extends AiSummarizeBound(config) {
  override def inputTypes(): Array[DataType] = Array(StringType)

  override def produceResult(input: InternalRow): UTF8String = {
    if (input.isNullAt(0)) {
      return null
    }
    summarize(input, AiSummarizeBound.DEFAULT_MAX_WORDS)
  }
}

class AiSummarizeWithMaxWordsBound(config: AiConfig) extends AiSummarizeBound(config) {
  override def inputTypes(): Array[DataType] = Array(StringType, IntegerType)

  override def produceResult(input: InternalRow): UTF8String = {
    if (input.isNullAt(0) || input.isNullAt(1)) {
      return null
    }
    summarize(input, input.getInt(1))
  }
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

  override def produceResult(input: InternalRow): UTF8String = {
    if (input.isNullAt(0) || input.isNullAt(1)) {
      return null
    }
    UTF8String.fromString(client().translate(input.getString(0), input.getString(1)))
  }
}
