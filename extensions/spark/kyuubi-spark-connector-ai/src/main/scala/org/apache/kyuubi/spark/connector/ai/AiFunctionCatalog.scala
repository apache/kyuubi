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

import java.util
import java.util.{Collections, Locale}

import org.apache.spark.sql.catalyst.analysis.{NoSuchFunctionException, NoSuchNamespaceException}
import org.apache.spark.sql.connector.catalog.{FunctionCatalog, Identifier, NamespaceChange, SupportsNamespaces}
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Spark DataSource V2 [[FunctionCatalog]] exposing AI scalar functions under
 * the `ai` namespace.
 *
 * Example configuration:
 * {{{
 *   spark.sql.catalog.ai=org.apache.kyuubi.spark.connector.ai.AiFunctionCatalog
 *   spark.sql.catalog.ai.provider=openai
 *   spark.sql.catalog.ai.model=gpt-4o-mini
 *   spark.sql.catalog.ai.openai.apiToken=env:OPENAI_API_KEY
 * }}}
 */
class AiFunctionCatalog extends FunctionCatalog with SupportsNamespaces {

  private var catalogName: String = _
  private var aiConfig: AiConfig = _

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    this.catalogName = name
    this.aiConfig = AiConfig.fromOptions(options)
  }

  override def name(): String = catalogName

  override def defaultNamespace(): Array[String] = Array(AiFunctionCatalog.SCHEMA_NAME)

  override def listFunctions(namespace: Array[String]): Array[Identifier] = {
    if (isAiNamespace(namespace)) {
      AiFunctions.ALL_NAMES.map(Identifier.of(Array(AiFunctionCatalog.SCHEMA_NAME), _)).toArray
    } else {
      throw new NoSuchNamespaceException(namespace)
    }
  }

  override def loadFunction(ident: Identifier): UnboundFunction = {
    val ns = ident.namespace()
    if (ns.nonEmpty && !isAiNamespace(ns)) {
      throw new NoSuchFunctionException(ident)
    }
    AiFunctions.FACTORIES.get(ident.name().toLowerCase(Locale.ROOT)) match {
      case Some(factory) => factory(aiConfig)
      case None => throw new NoSuchFunctionException(ident)
    }
  }

  override def listNamespaces(): Array[Array[String]] = {
    Array(Array(AiFunctionCatalog.SCHEMA_NAME))
  }

  override def listNamespaces(namespace: Array[String]): Array[Array[String]] = namespace match {
    case Array() => listNamespaces()
    case ns if isAiNamespace(ns) => Array.empty
    case _ => throw new NoSuchNamespaceException(namespace)
  }

  override def namespaceExists(namespace: Array[String]): Boolean = {
    isAiNamespace(namespace)
  }

  override def loadNamespaceMetadata(namespace: Array[String]): util.Map[String, String] = {
    if (isAiNamespace(namespace)) {
      Collections.emptyMap()
    } else {
      throw new NoSuchNamespaceException(namespace)
    }
  }

  override def createNamespace(
      namespace: Array[String],
      metadata: util.Map[String, String]): Unit = {
    throw new UnsupportedOperationException(
      "AiFunctionCatalog does not support creating namespaces")
  }

  override def alterNamespace(namespace: Array[String], changes: NamespaceChange*): Unit = {
    throw new UnsupportedOperationException(
      "AiFunctionCatalog does not support altering namespaces")
  }

  override def dropNamespace(namespace: Array[String], cascade: Boolean): Boolean = {
    throw new UnsupportedOperationException(
      "AiFunctionCatalog does not support dropping namespaces")
  }

  private def isAiNamespace(namespace: Array[String]): Boolean = {
    namespace.length == 1 && namespace(0).equalsIgnoreCase(AiFunctionCatalog.SCHEMA_NAME)
  }
}

object AiFunctionCatalog {
  val SCHEMA_NAME = "ai"
}
