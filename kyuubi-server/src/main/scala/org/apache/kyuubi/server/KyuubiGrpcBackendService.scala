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

package org.apache.kyuubi.server

import scala.collection.JavaConverters._

import com.google.protobuf.Message
import io.grpc._
import io.grpc.MethodDescriptor.PrototypeMarshaller
import io.grpc.protobuf.ProtoUtils
import io.grpc.stub.StreamObserver

import org.apache.kyuubi.{KyuubiSQLException, Logging}
import org.apache.kyuubi.service.{AbstractBackendService, GrpcAuthenticationInterceptor, GrpcRemoteAddressInterceptor}
import org.apache.kyuubi.session.{GrpcSessionHandle, KyuubiGrpcSession, KyuubiGrpcSessionManager}
import org.apache.kyuubi.shaded.spark.connect.proto

/**
 * The full proxy of the Spark Connect service. Every RPC of the current
 * Spark Connect proto is implemented with typed request and response messages,
 * which allows inspecting and rewriting the traffic before forwarding it to
 * the engine of the resolved session. RPCs of unknown services, e.g. methods
 * introduced by extension plugins, are covered by the byte-level fallback
 * handler in the frontend service.
 */
class KyuubiGrpcBackendService extends AbstractBackendService("KyuubiGrpcBackendService")
  with proto.SparkConnectServiceGrpc.AsyncService with BindableService with Logging {

  override val sessionManager: KyuubiGrpcSessionManager = new KyuubiGrpcSessionManager()

  override def executePlan(
      req: proto.ExecutePlanRequest,
      respObserver: StreamObserver[proto.ExecutePlanResponse]): Unit = forward(respObserver) {
    val session = resolveSession(req.getUserContext, req.getSessionId, observedSessionId(req))
    serve(session, respObserver) { tracked =>
      session.client.astub.executePlan(normalized(req, session), tracked)
    }
  }

  override def analyzePlan(
      req: proto.AnalyzePlanRequest,
      respObserver: StreamObserver[proto.AnalyzePlanResponse]): Unit = forward(respObserver) {
    val session = resolveSession(req.getUserContext, req.getSessionId, observedSessionId(req))
    session.client.astub.analyzePlan(normalized(req, session), respObserver)
  }

  override def config(
      req: proto.ConfigRequest,
      respObserver: StreamObserver[proto.ConfigResponse]): Unit = forward(respObserver) {
    val session = resolveSession(req.getUserContext, req.getSessionId, observedSessionId(req))
    session.client.astub.config(
      normalized(req, session),
      KyuubiGrpcBackendService.withWarnings(respObserver, session.engineWarnings))
  }

  override def addArtifacts(respObserver: StreamObserver[proto.AddArtifactsResponse])
      : StreamObserver[proto.AddArtifactsRequest] = {
    new StreamObserver[proto.AddArtifactsRequest] {
      private var session: KyuubiGrpcSession = _
      private var engineObserver: StreamObserver[proto.AddArtifactsRequest] = _

      override def onNext(req: proto.AddArtifactsRequest): Unit = {
        try {
          if (session == null) {
            session = resolveSession(req.getUserContext, req.getSessionId, observedSessionId(req))
            engineObserver = session.client.astub.addArtifacts(respObserver)
          }
          engineObserver.onNext(normalized(req, session))
        } catch {
          case t: Throwable => onError(t)
        }
      }

      override def onError(t: Throwable): Unit = {
        if (engineObserver != null) {
          engineObserver.onError(t)
        } else {
          respObserver.onError(t)
        }
      }

      override def onCompleted(): Unit = {
        if (engineObserver != null) {
          engineObserver.onCompleted()
        } else {
          respObserver.onError(
            Status.INTERNAL.withDescription("No artifact chunk received").asRuntimeException())
        }
      }
    }
  }

  override def artifactStatus(
      req: proto.ArtifactStatusesRequest,
      respObserver: StreamObserver[proto.ArtifactStatusesResponse]): Unit = forward(respObserver) {
    val session = resolveSession(
      req.getUserContext,
      req.getSessionId,
      observedSessionId(req),
      createIfAbsent = false)
    session.client.astub.artifactStatus(normalized(req, session), respObserver)
  }

  override def interrupt(
      req: proto.InterruptRequest,
      respObserver: StreamObserver[proto.InterruptResponse]): Unit = forward(respObserver) {
    val session = resolveSession(
      req.getUserContext,
      req.getSessionId,
      observedSessionId(req),
      createIfAbsent = false)
    session.client.astub.interrupt(normalized(req, session), respObserver)
  }

  override def reattachExecute(
      req: proto.ReattachExecuteRequest,
      respObserver: StreamObserver[proto.ExecutePlanResponse]): Unit = forward(respObserver) {
    val session = resolveSession(
      req.getUserContext,
      req.getSessionId,
      observedSessionId(req),
      createIfAbsent = false)
    serve(session, respObserver) { tracked =>
      session.client.astub.reattachExecute(normalized(req, session), tracked)
    }
  }

  override def releaseExecute(
      req: proto.ReleaseExecuteRequest,
      respObserver: StreamObserver[proto.ReleaseExecuteResponse]): Unit = forward(respObserver) {
    val session = resolveSession(
      req.getUserContext,
      req.getSessionId,
      observedSessionId(req),
      createIfAbsent = false)
    session.client.astub.releaseExecute(normalized(req, session), respObserver)
  }

  override def releaseSession(
      req: proto.ReleaseSessionRequest,
      respObserver: StreamObserver[proto.ReleaseSessionResponse]): Unit = forward(respObserver) {
    // releasing a session that is not there is done already, as it is for Spark
    val existing =
      try {
        Some(resolveSession(req.getUserContext, req.getSessionId, None, createIfAbsent = false))
      } catch {
        case e: StatusRuntimeException if e.getStatus.getCode == Status.Code.NOT_FOUND => None
      }
    existing match {
      case None =>
        respObserver.onNext(
          proto.ReleaseSessionResponse.newBuilder().setSessionId(req.getSessionId).build())
        respObserver.onCompleted()
      case Some(session) =>
        session.client.astub.releaseSession(
          normalized(req, session),
          new StreamObserver[proto.ReleaseSessionResponse] {
            override def onNext(resp: proto.ReleaseSessionResponse): Unit =
              respObserver.onNext(resp)

            override def onError(t: Throwable): Unit = respObserver.onError(t)

            override def onCompleted(): Unit = {
              try {
                sessionManager.unregisterConnectionSession(session)
                sessionManager.closeSession(session.handle)
              } finally {
                respObserver.onCompleted()
              }
            }
          })
    }
  }

  override def fetchErrorDetails(
      req: proto.FetchErrorDetailsRequest,
      respObserver: StreamObserver[proto.FetchErrorDetailsResponse]): Unit = forward(respObserver) {
    val session = resolveSession(
      req.getUserContext,
      req.getSessionId,
      observedSessionId(req),
      createIfAbsent = false)
    session.client.astub.fetchErrorDetails(normalized(req, session), respObserver)
  }

  private def resolveSession(
      userContext: proto.UserContext,
      sessionId: String,
      previouslyObservedSessionId: Option[String],
      createIfAbsent: Boolean = true): KyuubiGrpcSession = {
    val requestedUser = KyuubiGrpcBackendService.resolveUser(
      GrpcAuthenticationInterceptor.authenticatedUser(),
      userContext.getUserId)
    val session =
      if (requestedUser.nonEmpty) {
        val key = new GrpcSessionHandle(requestedUser, sessionId)
        val s =
          if (createIfAbsent) {
            sessionManager.getOrCreateSession(key, previouslyObservedSessionId)
          } else {
            sessionManager.findSession(key).getOrElse(throw sessionNotFound(sessionId))
          }
        sessionManager.registerConnectionSession(
          GrpcRemoteAddressInterceptor.get(),
          GrpcAuthenticationInterceptor.authenticatedUser(),
          s)
        s
      } else {
        val s = sessionManager.getConnectionSession(
          GrpcRemoteAddressInterceptor.get(),
          GrpcAuthenticationInterceptor.authenticatedUser())
        if (s == null) {
          throw Status.UNIMPLEMENTED
            .withDescription("Unable to resolve the engine without a user context")
            .asRuntimeException()
        }
        s
      }
    // every call counts as use of the session, as it does with the operations of a Thrift one
    session.touch()
    session
  }

  // These calls work on what a session already did, so they must not launch an engine for a
  // session that does not exist: an unknown id is an answer, not a reason to start a session.
  private def sessionNotFound(sessionId: String): StatusRuntimeException =
    Status.NOT_FOUND.withDescription(s"Session $sessionId does not exist").asRuntimeException()

  /**
   * Serves a call whose answer can last long, such as the result of a query: the session is
   * not idle until the answer is complete.
   */
  private def serve[T](session: KyuubiGrpcSession, respObserver: StreamObserver[T])(
      call: StreamObserver[T] => Unit): Unit = {
    val tracked = session.track(respObserver)
    forward(tracked)(call(tracked))
  }

  private def normalizeUserContext(
      userContext: proto.UserContext,
      session: KyuubiGrpcSession): proto.UserContext = {
    if (userContext.getUserId == session.user && userContext.getUserName == session.user) {
      userContext
    } else {
      userContext.toBuilder.setUserId(session.user).setUserName(session.user).build()
    }
  }

  private def normalized(
      req: proto.ExecutePlanRequest,
      session: KyuubiGrpcSession): proto.ExecutePlanRequest =
    req.toBuilder.setUserContext(normalizeUserContext(req.getUserContext, session)).build()

  private def normalized(
      req: proto.AnalyzePlanRequest,
      session: KyuubiGrpcSession): proto.AnalyzePlanRequest =
    req.toBuilder.setUserContext(normalizeUserContext(req.getUserContext, session)).build()

  private def normalized(
      req: proto.ConfigRequest,
      session: KyuubiGrpcSession): proto.ConfigRequest =
    req.toBuilder.setUserContext(normalizeUserContext(req.getUserContext, session)).build()

  private def normalized(
      req: proto.AddArtifactsRequest,
      session: KyuubiGrpcSession): proto.AddArtifactsRequest =
    req.toBuilder.setUserContext(normalizeUserContext(req.getUserContext, session)).build()

  private def normalized(
      req: proto.ArtifactStatusesRequest,
      session: KyuubiGrpcSession): proto.ArtifactStatusesRequest =
    req.toBuilder.setUserContext(normalizeUserContext(req.getUserContext, session)).build()

  private def normalized(
      req: proto.InterruptRequest,
      session: KyuubiGrpcSession): proto.InterruptRequest =
    req.toBuilder.setUserContext(normalizeUserContext(req.getUserContext, session)).build()

  private def normalized(
      req: proto.ReattachExecuteRequest,
      session: KyuubiGrpcSession): proto.ReattachExecuteRequest =
    req.toBuilder.setUserContext(normalizeUserContext(req.getUserContext, session)).build()

  private def normalized(
      req: proto.ReleaseExecuteRequest,
      session: KyuubiGrpcSession): proto.ReleaseExecuteRequest =
    req.toBuilder.setUserContext(normalizeUserContext(req.getUserContext, session)).build()

  private def normalized(
      req: proto.ReleaseSessionRequest,
      session: KyuubiGrpcSession): proto.ReleaseSessionRequest =
    req.toBuilder.setUserContext(normalizeUserContext(req.getUserContext, session)).build()

  private def normalized(
      req: proto.FetchErrorDetailsRequest,
      session: KyuubiGrpcSession): proto.FetchErrorDetailsRequest =
    req.toBuilder.setUserContext(normalizeUserContext(req.getUserContext, session)).build()

  private def observedSessionId(req: proto.ExecutePlanRequest): Option[String] =
    if (req.hasClientObservedServerSideSessionId) {
      Some(req.getClientObservedServerSideSessionId)
    } else {
      None
    }

  private def observedSessionId(req: proto.AnalyzePlanRequest): Option[String] =
    if (req.hasClientObservedServerSideSessionId) {
      Some(req.getClientObservedServerSideSessionId)
    } else {
      None
    }

  private def observedSessionId(req: proto.ConfigRequest): Option[String] =
    if (req.hasClientObservedServerSideSessionId) {
      Some(req.getClientObservedServerSideSessionId)
    } else {
      None
    }

  private def observedSessionId(req: proto.AddArtifactsRequest): Option[String] =
    if (req.hasClientObservedServerSideSessionId) {
      Some(req.getClientObservedServerSideSessionId)
    } else {
      None
    }

  private def observedSessionId(req: proto.ArtifactStatusesRequest): Option[String] =
    if (req.hasClientObservedServerSideSessionId) {
      Some(req.getClientObservedServerSideSessionId)
    } else {
      None
    }

  private def observedSessionId(req: proto.InterruptRequest): Option[String] =
    if (req.hasClientObservedServerSideSessionId) {
      Some(req.getClientObservedServerSideSessionId)
    } else {
      None
    }

  private def observedSessionId(req: proto.ReattachExecuteRequest): Option[String] =
    if (req.hasClientObservedServerSideSessionId) {
      Some(req.getClientObservedServerSideSessionId)
    } else {
      None
    }

  private def observedSessionId(req: proto.ReleaseExecuteRequest): Option[String] =
    if (req.hasClientObservedServerSideSessionId) {
      Some(req.getClientObservedServerSideSessionId)
    } else {
      None
    }

  private def observedSessionId(req: proto.FetchErrorDetailsRequest): Option[String] =
    if (req.hasClientObservedServerSideSessionId) {
      Some(req.getClientObservedServerSideSessionId)
    } else {
      None
    }

  private def forward(respObserver: StreamObserver[_])(f: => Unit): Unit = {
    try {
      f
    } catch {
      case e: StatusRuntimeException => respObserver.onError(e)
      case e: Throwable =>
        respObserver.onError(
          Status.INTERNAL.withCause(e).withDescription(KyuubiSQLException(e).getMessage)
            .asRuntimeException())
    }
  }

  override def bindService(): ServerServiceDefinition = {
    val serviceDef = proto.SparkConnectServiceGrpc.bindService(this)

    val builder = ServerServiceDefinition.builder(serviceDef.getServiceDescriptor.getName)

    serviceDef.getMethods.asScala
      .asInstanceOf[Iterable[ServerMethodDefinition[Message, Message]]]
      .foreach { method =>
        builder.addMethod(
          methodWithCustomMarshallers(method.getMethodDescriptor),
          method.getServerCallHandler)
      }

    builder.build()
  }

  private def methodWithCustomMarshallers(methodDesc: MethodDescriptor[Message, Message])
      : MethodDescriptor[Message, Message] = {
    val recursionLimit = 1024
    val requestMarshaller = ProtoUtils.marshallerWithRecursionLimit(
      methodDesc.getRequestMarshaller
        .asInstanceOf[PrototypeMarshaller[Message]]
        .getMessagePrototype,
      recursionLimit)
    val responseMarshaller =
      ProtoUtils.marshallerWithRecursionLimit(
        methodDesc.getResponseMarshaller
          .asInstanceOf[PrototypeMarshaller[Message]]
          .getMessagePrototype,
        recursionLimit)
    methodDesc.toBuilder
      .setRequestMarshaller(requestMarshaller)
      .setResponseMarshaller(responseMarshaller)
      .build()
  }
}

object KyuubiGrpcBackendService {

  /**
   * Adds the warnings to what the engine answers to a config request. Spark Connect clients
   * show them to the user, which makes the answer the way to tell a client about its engine.
   */
  private[server] def withWarnings(
      observer: StreamObserver[proto.ConfigResponse],
      warnings: Seq[String]): StreamObserver[proto.ConfigResponse] = {
    if (warnings.isEmpty) {
      observer
    } else {
      new StreamObserver[proto.ConfigResponse] {
        override def onNext(response: proto.ConfigResponse): Unit =
          observer.onNext(response.toBuilder.addAllWarnings(warnings.asJava).build())
        override def onError(t: Throwable): Unit = observer.onError(t)
        override def onCompleted(): Unit = observer.onCompleted()
      }
    }
  }

  /**
   * The user a request acts as. With authentication, the user comes from the transport and a
   * `user_id` in the request body may only repeat it; without, the request body is trusted.
   */
  private[server] def resolveUser(authenticatedUser: Option[String], requestedUser: String)
      : String = authenticatedUser match {
    case Some(user) if requestedUser.nonEmpty && requestedUser != user =>
      throw Status.PERMISSION_DENIED
        .withDescription(s"user_id '$requestedUser' does not match the authenticated user")
        .asRuntimeException()
    case Some(user) => user
    case None => requestedUser
  }
}
