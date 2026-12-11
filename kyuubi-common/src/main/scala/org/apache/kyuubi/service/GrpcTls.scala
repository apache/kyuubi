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

package org.apache.kyuubi.service

import java.io.File

import io.grpc.netty.GrpcSslContexts
import io.netty.handler.ssl.SslContext

import org.apache.kyuubi.Logging
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.{AUTHENTICATION_METHOD, FRONTEND_GRPC_SSL_CERT_CHAIN_PATH, FRONTEND_GRPC_SSL_PRIVATE_KEY_PATH}

object GrpcTls extends Logging {

  /**
   * The TLS context of the gRPC frontend, `None` when no certificate is configured. The
   * certificate chain and the private key only make sense together, so setting one of them
   * fails at startup instead of silently serving plaintext.
   */
  def serverSslContext(conf: KyuubiConf): Option[SslContext] = {
    (
      conf.get(FRONTEND_GRPC_SSL_CERT_CHAIN_PATH),
      conf.get(FRONTEND_GRPC_SSL_PRIVATE_KEY_PATH)) match {
      case (Some(chain), Some(key)) =>
        Some(GrpcSslContexts.forServer(new File(chain), new File(key)).build())
      case (None, None) =>
        if (conf.get(AUTHENTICATION_METHOD).exists(m =>
            !Set("NONE", "NOSASL").contains(m.toUpperCase))) {
          warn(s"${AUTHENTICATION_METHOD.key} is enabled for the gRPC frontend but TLS is not " +
            s"configured, credentials are sent in clear text. Set " +
            s"${FRONTEND_GRPC_SSL_CERT_CHAIN_PATH.key} and " +
            s"${FRONTEND_GRPC_SSL_PRIVATE_KEY_PATH.key}.")
        }
        None
      case _ =>
        throw new IllegalArgumentException(
          s"${FRONTEND_GRPC_SSL_CERT_CHAIN_PATH.key} and " +
            s"${FRONTEND_GRPC_SSL_PRIVATE_KEY_PATH.key} must be set together")
    }
  }
}
