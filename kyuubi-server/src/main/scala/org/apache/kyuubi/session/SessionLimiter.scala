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

package org.apache.kyuubi.session

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import org.apache.commons.lang3.StringUtils

import org.apache.kyuubi.KyuubiSQLException
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._

trait SessionLimiter {

  /**
   * Counts a new session, or throws [[SessionLimiterRejectedException]] if it is refused.
   *
   * @return whether the session may be given back with [[decrement]]. It is false for a session
   *         this limiter never counts, such as one of an unlimited user: the address counters are
   *         shared by all users of the address, so giving such a session back would free a place
   *         another session holds. It may be true while no key is counted, when no limit applies
   *         to the session or its user or address is blank, as [[decrement]] skips the same keys.
   */
  def increment(userIpAddress: UserIpAddress): Boolean

  def decrement(userIpAddress: UserIpAddress): Unit
}

case class UserIpAddress(user: String, ipAddress: String)

/**
 * A session refused by the limiter, kept apart from other failures to open a session so that it
 * reaches the client as it is.
 */
class SessionLimiterRejectedException(reason: String, cause: Throwable)
  extends KyuubiSQLException(reason, null, 0, cause) {

  def this(reason: String) = this(reason, null)
}

class SessionLimiterImpl(userLimit: Int, ipAddressLimit: Int, userIpAddressLimit: Int)
  extends SessionLimiter {

  private val _counters: java.util.Map[String, AtomicInteger] =
    new ConcurrentHashMap[String, AtomicInteger]()

  private[session] def counters(): java.util.Map[String, AtomicInteger] = _counters

  override def increment(userIpAddress: UserIpAddress): Boolean = {
    val user = userIpAddress.user
    val ipAddress = userIpAddress.ipAddress
    // A rejected session is never opened, so nobody would decrement the keys counted before the
    // one that rejects it: they are given back here.
    var countedKeys = List.empty[String]
    try {
      // increment userIpAddress count
      if (userIpAddressLimit > 0 && StringUtils.isNotBlank(user) &&
        StringUtils.isNotBlank(ipAddress)) {
        val userIpAddressKey = s"$user:$ipAddress"
        incrLimitCount(
          userIpAddressKey,
          userIpAddressLimit,
          "Connection limit per user:ipaddress reached" +
            s" (user:ipaddress: $user:$ipAddress limit: $userIpAddressLimit)")
        countedKeys = userIpAddressKey :: countedKeys
      }
      // increment user count
      if (userLimit > 0 && StringUtils.isNotBlank(user)) {
        incrLimitCount(
          user,
          userLimit,
          s"Connection limit per user reached (user: $user limit: $userLimit)")
        countedKeys = user :: countedKeys
      }
      // increment ipAddress count
      if (ipAddressLimit > 0 && StringUtils.isNotBlank(ipAddress)) {
        incrLimitCount(
          ipAddress,
          ipAddressLimit,
          s"Connection limit per ipaddress reached (ipaddress: $ipAddress limit: $ipAddressLimit)")
      }
    } catch {
      case e: KyuubiSQLException =>
        countedKeys.foreach(decrLimitCount)
        throw e
    }
    true
  }

  override def decrement(userIpAddress: UserIpAddress): Unit = {
    val user = userIpAddress.user
    val ipAddress = userIpAddress.ipAddress
    // decrement user count
    if (userLimit > 0 && StringUtils.isNotBlank(user)) {
      decrLimitCount(user)
    }
    // decrement ipAddress count
    if (ipAddressLimit > 0 && StringUtils.isNotBlank(ipAddress)) {
      decrLimitCount(ipAddress)
    }
    // decrement userIpAddress count
    if (userIpAddressLimit > 0 && StringUtils.isNotBlank(user) &&
      StringUtils.isNotBlank(ipAddress)) {
      decrLimitCount(s"$user:$ipAddress")
    }
  }

  private def incrLimitCount(key: String, limit: Int, errorMsg: String): Unit = {
    val count = _counters.computeIfAbsent(key, _ => new AtomicInteger())
    if (count.incrementAndGet() > limit) {
      count.decrementAndGet()
      throw new SessionLimiterRejectedException(errorMsg)
    }
  }

  private def decrLimitCount(key: String): Unit = {
    _counters.get(key) match {
      case count: AtomicInteger =>
        count.accumulateAndGet(1, (l, r) => if (l > 0) l - r else l)
      case _ =>
    }
  }
}

class SessionLimiterWithAccessControlListImpl(
    userLimit: Int,
    ipAddressLimit: Int,
    userIpAddressLimit: Int,
    var unlimitedUsers: Set[String],
    var denyUsers: Set[String],
    var denyIps: Set[String])
  extends SessionLimiterImpl(userLimit, ipAddressLimit, userIpAddressLimit) {
  override def increment(userIpAddress: UserIpAddress): Boolean = {
    val user = userIpAddress.user
    if (StringUtils.isNotBlank(user) && denyUsers.contains(user)) {
      val errorMsg =
        s"Connection denied because the user is in the deny user list. (user: $user)"
      throw new SessionLimiterRejectedException(errorMsg)
    }
    val ip = userIpAddress.ipAddress
    if (StringUtils.isNotBlank(ip) && denyIps.contains(ip)) {
      val errorMsg =
        s"Connection denied because the client ip is in the deny ip list. (ipAddress: $ip)"
      throw new SessionLimiterRejectedException(errorMsg)
    }

    !unlimitedUsers.contains(user) && super.increment(userIpAddress)
  }

  private[kyuubi] def setUnlimitedUsers(unlimitedUsers: Set[String]): Unit = {
    this.unlimitedUsers = unlimitedUsers
  }

  private[kyuubi] def setDenyUsers(denyUsers: Set[String]): Unit = {
    this.denyUsers = denyUsers
  }

  private[kyuubi] def setDenyIps(denyIps: Set[String]): Unit = {
    this.denyIps = denyIps
  }
}

object SessionLimiter {

  /**
   * The limits of the connections of the interactive sessions an admin configured with
   * `kyuubi.server.limit.connections.*`, none when nothing is limited or denied.
   */
  def forInteractiveSessions(conf: KyuubiConf): Option[SessionLimiter] = {
    val userLimit = conf.get(SERVER_LIMIT_CONNECTIONS_PER_USER).getOrElse(0)
    val ipAddressLimit = conf.get(SERVER_LIMIT_CONNECTIONS_PER_IPADDRESS).getOrElse(0)
    val userIpAddressLimit = conf.get(SERVER_LIMIT_CONNECTIONS_PER_USER_IPADDRESS).getOrElse(0)
    val unlimitedUsers = conf.get(SERVER_LIMIT_CONNECTIONS_USER_UNLIMITED_LIST).filter(_.nonEmpty)
    val denyUsers = conf.get(SERVER_LIMIT_CONNECTIONS_USER_DENY_LIST).filter(_.nonEmpty)
    val denyIps = conf.get(SERVER_LIMIT_CONNECTIONS_IP_DENY_LIST).filter(_.nonEmpty)
    if (Seq(userLimit, ipAddressLimit, userIpAddressLimit).exists(_ > 0) ||
      denyUsers.nonEmpty || denyIps.nonEmpty) {
      Some(apply(
        userLimit,
        ipAddressLimit,
        userIpAddressLimit,
        unlimitedUsers,
        denyUsers,
        denyIps))
    } else {
      None
    }
  }

  def apply(
      userLimit: Int,
      ipAddressLimit: Int,
      userIpAddressLimit: Int,
      unlimitedUsers: Set[String] = Set.empty,
      denyUsers: Set[String] = Set.empty,
      denyIps: Set[String] = Set.empty): SessionLimiter = {
    new SessionLimiterWithAccessControlListImpl(
      userLimit,
      ipAddressLimit,
      userIpAddressLimit,
      unlimitedUsers,
      denyUsers,
      denyIps)
  }

  def resetUnlimitedUsers(limiter: SessionLimiter, unlimitedUsers: Set[String]): Unit =
    limiter match {
      case l: SessionLimiterWithAccessControlListImpl => l.setUnlimitedUsers(unlimitedUsers)
      case _ =>
    }

  def getUnlimitedUsers(limiter: SessionLimiter): Set[String] = limiter match {
    case l: SessionLimiterWithAccessControlListImpl => l.unlimitedUsers
    case _ => Set.empty
  }

  def resetDenyUsers(limiter: SessionLimiter, denyUsers: Set[String]): Unit =
    limiter match {
      case l: SessionLimiterWithAccessControlListImpl => l.setDenyUsers(denyUsers)
      case _ =>
    }

  def getDenyUsers(limiter: SessionLimiter): Set[String] = limiter match {
    case l: SessionLimiterWithAccessControlListImpl => l.denyUsers
    case _ => Set.empty
  }

  def resetDenyIps(limiter: SessionLimiter, denyIps: Set[String]): Unit =
    limiter match {
      case l: SessionLimiterWithAccessControlListImpl => l.setDenyIps(denyIps)
      case _ =>
    }

  def getDenyIps(limiter: SessionLimiter): Set[String] = limiter match {
    case l: SessionLimiterWithAccessControlListImpl => l.denyIps
    case _ => Set.empty
  }
}
