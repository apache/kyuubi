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

/**
 * @param affectsAllRows whether other rows would fail for the same reason, e.g. a rejected API key
 * @param providerMessage text from the provider, which may quote the input
 */
class AiFunctionException(
    message: String,
    cause: Throwable = null,
    val affectsAllRows: Boolean = false,
    providerMessage: Option[String] = None)
  extends RuntimeException(message + providerMessage.map(": " + _).getOrElse(""), cause) {

  /** Whether the failure can be reported in the result of the row instead of failing the query. */
  def isRowFailure: Boolean = !affectsAllRows && !cause.isInstanceOf[InterruptedException]

  def withoutProviderMessage: AiFunctionException =
    if (providerMessage.isEmpty) this else new AiFunctionException(message, cause, affectsAllRows)
}
