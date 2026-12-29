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

import java.util.Locale

sealed trait AiProvider extends Serializable {
  def name: String
}

object AiProvider {
  case object OpenAi extends AiProvider {
    override val name: String = "openai"
  }

  case object Anthropic extends AiProvider {
    override val name: String = "anthropic"
  }

  def fromName(value: String): AiProvider = {
    if (value == null || value.trim.isEmpty) {
      throw new IllegalArgumentException("AI provider must not be empty")
    }
    value.trim.toLowerCase(Locale.ROOT) match {
      case OpenAi.name => OpenAi
      case Anthropic.name => Anthropic
      case other =>
        throw new IllegalArgumentException(
          s"Unsupported AI provider: $other. " +
            s"Supported providers: ${OpenAi.name}, ${Anthropic.name}")
    }
  }
}
