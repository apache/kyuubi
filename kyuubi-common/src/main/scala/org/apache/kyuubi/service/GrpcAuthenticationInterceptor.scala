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

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

import scala.util.control.NonFatal

import io.grpc._

import org.apache.kyuubi.Logging
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.AUTHENTICATION_METHOD
import org.apache.kyuubi.service.authentication.{AuthenticationProviderFactory, AuthMethods, PasswdAuthenticationProvider}

/**
 * Authenticates a gRPC call from the transport (the `authorization` header) instead of trusting
 * the `user_id` that the client puts into the request body, and exposes the authenticated user
 * to handlers through [[GrpcAuthenticationInterceptor.authenticatedUser]].
 *
 * Only HTTP Basic credentials checked by a [[PasswdAuthenticationProvider]] are supported.
 * A call without valid credentials is closed with UNAUTHENTICATED before it reaches a handler.
 */
class GrpcAuthenticationInterceptor(providers: Seq[PasswdAuthenticationProvider])
  extends ServerInterceptor with Logging {
  import GrpcAuthenticationInterceptor._

  require(providers.nonEmpty, "At least one authentication provider is required")

  override def interceptCall[ReqT, RespT](
      call: ServerCall[ReqT, RespT],
      headers: Metadata,
      next: ServerCallHandler[ReqT, RespT]): ServerCall.Listener[ReqT] = {
    authenticate(headers.get(AUTHORIZATION)) match {
      case Right(user) =>
        val context = Context.current().withValue(AUTHENTICATED_USER, user)
        Contexts.interceptCall(context, call, headers, next)
      case Left(reason) =>
        call.close(Status.UNAUTHENTICATED.withDescription(reason), new Metadata())
        new ServerCall.Listener[ReqT] {}
    }
  }

  private def authenticate(authorization: String): Either[String, String] = {
    if (authorization == null || !authorization.regionMatches(true, 0, BASIC_PREFIX, 0, 6)) {
      return Left("Basic authorization credentials are required")
    }
    val decoded =
      try {
        new String(Base64.getDecoder.decode(authorization.substring(6).trim), UTF_8)
      } catch {
        case _: IllegalArgumentException => return Left("Malformed authorization credentials")
      }
    val idx = decoded.indexOf(':')
    if (idx <= 0) return Left("Malformed authorization credentials")
    val user = decoded.substring(0, idx)
    val password = decoded.substring(idx + 1)
    // as the SASL PLAIN of the Thrift frontend, an empty password is never checked: some
    // providers, such as an LDAP one, take it for an anonymous bind and let the user in
    if (password.isEmpty) return Left("Invalid credentials")
    val authenticated = providers.exists { provider =>
      try {
        provider.authenticate(user, password)
        true
      } catch {
        case NonFatal(e) =>
          debug(s"Authentication of $user failed", e)
          false
      }
    }
    if (authenticated) Right(user) else Left("Invalid credentials")
  }
}

object GrpcAuthenticationInterceptor {

  private val BASIC_PREFIX = "Basic "

  val AUTHORIZATION: Metadata.Key[String] =
    Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER)

  val AUTHENTICATED_USER: Context.Key[String] = Context.key("kyuubi.grpc.authenticated.user")

  /** The user authenticated for the current call, `None` when authentication is disabled. */
  def authenticatedUser(): Option[String] = Option(AUTHENTICATED_USER.get())

  private val PASSWD_METHODS = Seq(AuthMethods.LDAP, AuthMethods.JDBC, AuthMethods.CUSTOM)
  private val NO_AUTH_METHODS = Set("NONE", "NOSASL")

  /**
   * Builds the interceptor for `kyuubi.authentication`. `None` means authentication is turned
   * off. A configuration the gRPC frontend cannot enforce, such as KERBEROS only, is rejected
   * so that the port is never left unauthenticated by accident.
   */
  def create(conf: KyuubiConf): Option[ServerInterceptor] = {
    val methods = conf.get(AUTHENTICATION_METHOD).map(_.toUpperCase)
    val passwdMethods = PASSWD_METHODS.filter(m => methods.contains(m.toString))
    if (passwdMethods.nonEmpty) {
      val providers = passwdMethods.map(
        AuthenticationProviderFactory.getAuthenticationProvider(_, conf, isServer = true))
      Some(new GrpcAuthenticationInterceptor(providers))
    } else if (methods.forall(NO_AUTH_METHODS.contains)) {
      None
    } else {
      throw new IllegalArgumentException(
        s"${AUTHENTICATION_METHOD.key}=${methods.mkString(",")} is not supported by the gRPC " +
          s"frontend, supported methods: NONE, ${PASSWD_METHODS.mkString(", ")}")
    }
  }
}
