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

package org.apache.kyuubi.spark.connector.hive.write

import java.io.IOException

import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapreduce.JobContext
import org.apache.spark.internal.io.FileCommitProtocol.TaskCommitMessage
import org.apache.spark.internal.io.HadoopMapReduceCommitProtocol

class FailingCommitProtocol(jobId: String, outputPath: String)
  extends HadoopMapReduceCommitProtocol(jobId, outputPath) {

  private def rollbackMarker = new Path(outputPath, "rollback-marker")

  override def commitJob(jobContext: JobContext, taskCommits: Seq[TaskCommitMessage]): Unit = {
    rollbackMarker.getFileSystem(jobContext.getConfiguration).create(rollbackMarker).close()
    throw new IOException("injected file commit failure")
  }

  override def abortJob(jobContext: JobContext): Unit = {
    require(rollbackMarker.getFileSystem(jobContext.getConfiguration).exists(rollbackMarker))
    throw new IOException("injected abort failure")
  }
}
