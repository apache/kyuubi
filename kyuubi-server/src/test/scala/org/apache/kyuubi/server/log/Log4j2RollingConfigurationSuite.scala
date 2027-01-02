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

package org.apache.kyuubi.server.log

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.{Instant, ZoneId}
import java.util.concurrent.TimeUnit

import scala.xml.Utility.escape

import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.LoggerContext
import org.apache.logging.log4j.core.appender.RollingFileAppender
import org.apache.logging.log4j.core.impl.Log4jLogEvent
import org.apache.logging.log4j.message.SimpleMessage

import org.apache.kyuubi.{KyuubiFunSuite, Utils}

class Log4j2RollingConfigurationSuite extends KyuubiFunSuite {

  private case class Audit(appender: String, prefix: String, logger: String)

  private val audits = Seq(
    Audit(
      "restAudit",
      "rest-audit",
      "org.apache.kyuubi.server.http.authentication.AuthenticationAuditLogger"),
    Audit("k8sAudit", "k8s-audit", "org.apache.kyuubi.engine.KubernetesApplicationAuditLogger"),
    Audit("opAudit", "operation-audit", "org.apache.kyuubi.operation.OperationAuditLogger"))

  private lazy val template = {
    val file = Iterator.iterate(new File(".").getCanonicalFile)(_.getParentFile)
      .takeWhile(_ != null).map(new File(_, "conf/log4j2.xml.template")).find(_.isFile)
      .getOrElse(fail("Cannot find conf/log4j2.xml.template"))
    new String(Files.readAllBytes(file.toPath), UTF_8)
  }

  private val oversizeMessage = "x" * 1025
  private val nextMessage = "after size rollover"
  private val beforeMidnightMessage = "before midnight"
  private val afterMidnightMessage = "after midnight"

  audits.foreach { audit =>
    test(s"${audit.appender}: the first event of the next day rolls a small file") {
      val dir = Utils.createTempDir().toFile
      rollByDay(dir, audit)
      assertMessagesAfterRoll(dir, audit, beforeMidnightMessage, afterMidnightMessage)
    }

    test(s"${audit.appender}: size rollover preserves messages and expires only its own archives") {
      val dir = Utils.createTempDir().toFile
      val expired = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(30)
      val own = createArchive(dir, audit, "2026-01-01", 1, expired)
      val others = audits.filterNot(_ == audit).map(createArchive(dir, _, "2026-01-01", 1, expired))
      rollBySize(dir, audit)
      assert(!own.exists())
      assert(others.forall(_.exists()))
      assertMessagesAfterRoll(dir, audit, oversizeMessage, nextMessage)
    }

    test(s"${audit.appender}: cleanup ignores backups with the same prefix") {
      val dir = Utils.createTempDir().toFile
      val now = System.currentTimeMillis()
      val expiredBackup = new File(dir, s"${audit.prefix}-backup.log")
      assert(expiredBackup.createNewFile())
      assert(expiredBackup.setLastModified(now - TimeUnit.DAYS.toMillis(10)))
      val largeBackup = new File(dir, s"${audit.prefix}-2026-01-01-backup.log")
      Files.write(largeBackup.toPath, new Array[Byte](4096))
      val archive = createArchive(dir, audit, "2026-01-01", 1024, now - 10000)

      rollBySize(dir, audit)
      assert(expiredBackup.exists())
      assert(largeBackup.exists())
      assert(archive.exists(), "A backup must not count toward the archive size cap")
    }

    test(s"${audit.appender}: cleanup follows a symlinked log directory") {
      val dir = Utils.createTempDir().toFile
      val target = new File(dir, "target")
      assert(target.mkdir())
      val link = Files.createSymbolicLink(new File(dir, "logs").toPath, target.toPath).toFile
      val expired = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(30)
      val own = createArchive(link, audit, "2026-01-01", 1, expired)
      rollBySize(link, audit)
      assert(!own.exists())
    }

    test(s"${audit.appender}: the size cap evicts the oldest archives across dates") {
      val dir = Utils.createTempDir().toFile
      val now = System.currentTimeMillis()
      val oldest = createArchive(dir, audit, "2026-01-01", 2048, now - 30000)
      val middle = createArchive(dir, audit, "2026-01-02", 2048, now - 20000)
      val newest = createArchive(dir, audit, "2026-01-03", 2048, now - 10000)
      rollBySize(dir, audit)
      val remaining = archives(dir, audit)
      assert(!oldest.exists() && !middle.exists() && newest.exists())
      assert(remaining.size == 2 && remaining.map(_.length()).sum <= 4096)
    }
  }

  private def withContext(dir: File, audit: Audit)(f: LoggerContext => Unit): Unit = {
    // Do not let JVM system properties redirect the appenders or their Delete actions.
    val config = template.replace("status=\"INFO\"", "status=\"WARN\"")
      .replace("${sys:logDir}", escape(dir.getAbsolutePath))
      .replace("${sys:", "${")
      .replaceAll(s"""(?<=${audit.appender}MaxTotalSize">)[^<]+""", "4KB")
      .replace("size=\"51200KB\"", "size=\"1KB\"")
    val file = new File(dir, "log4j2-test.xml")
    Files.write(file.toPath, config.getBytes(UTF_8))
    val ctx = new LoggerContext(dir.getName)
    try {
      ctx.setConfigLocation(file.toURI)
      f(ctx)
    } finally {
      assert(ctx.stop(30, TimeUnit.SECONDS), "Timed out waiting for audit log cleanup")
    }
  }

  private def rollByDay(dir: File, audit: Audit): Unit = withContext(dir, audit) { ctx =>
    val appender = ctx.getConfiguration.getAppender[RollingFileAppender](audit.appender)
    val zone = ZoneId.systemDefault()
    val midnight = Instant.ofEpochMilli(appender.getManager.getFileTime).atZone(zone)
      .toLocalDate.plusDays(1).atStartOfDay(zone).toInstant.toEpochMilli
    val logger = ctx.getConfiguration.getLoggerConfig(audit.logger)
    def logAt(time: Long, message: String): Unit = logger.log(Log4jLogEvent.newBuilder()
      .setLoggerName(audit.logger).setLevel(Level.INFO).setTimeMillis(time)
      .setMessage(new SimpleMessage(message)).build())
    logAt(midnight - 1, beforeMidnightMessage)
    logAt(midnight, afterMidnightMessage)
  }

  private def rollBySize(dir: File, audit: Audit): Unit = withContext(dir, audit) { ctx =>
    val logger = ctx.getLogger(audit.logger)
    logger.info(oversizeMessage)
    logger.info(nextMessage)
  }

  private def createArchive(
      dir: File,
      audit: Audit,
      date: String,
      bytes: Int,
      mtime: Long): File = {
    val file = new File(dir, s"${audit.prefix}-$date-1.log")
    Files.write(file.toPath, new Array[Byte](bytes))
    assert(file.setLastModified(mtime))
    file
  }

  private def archives(dir: File, audit: Audit): Seq[File] =
    dir.listFiles().toSeq.filter(f =>
      f.getName.startsWith(audit.prefix + "-") &&
        f.getName.endsWith(".log"))

  private def assertMessagesAfterRoll(
      dir: File,
      audit: Audit,
      before: String,
      after: String): Unit = {
    val rolled = archives(dir, audit)
    assert(rolled.size == 1)
    Seq(rolled.head -> before, new File(dir, audit.prefix + ".log") -> after).foreach {
      case (file, expected) =>
        val lines = Files.readAllLines(file.toPath, UTF_8)
        assert(lines.size() == 1 && lines.get(0).endsWith(expected), file.getName)
    }
  }
}
