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

package org.apache.kyuubi.engine.flink

import scala.collection.mutable

import org.apache.kyuubi.KyuubiException
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.engine.{ApplicationManagerInfo, KyuubiApplicationManager}
import org.apache.kyuubi.engine.flink.FlinkProcessBuilder._
import org.apache.kyuubi.operation.log.OperationLog

/**
 * A process builder to submit a Flink batch job, which is a user jar and its main class, to
 * YARN in the application mode by the `flink` command.
 *
 * Unlike [[FlinkProcessBuilder]], which launches the Flink SQL engine, the main class and the
 * main resource are provided by the batch request.
 */
class FlinkBatchProcessBuilder(
    override val proxyUser: String,
    override val conf: KyuubiConf,
    batchId: String,
    batchName: String,
    override val mainResource: Option[String],
    override val mainClass: String,
    batchConf: Map[String, String],
    batchArgs: Seq[String],
    override val extraEngineLog: Option[OperationLog])
  extends FlinkProcessBuilder(proxyUser, false, conf, batchId, extraEngineLog) {

  override protected def module: String = "kyuubi-flink-batch-submit"

  // the Flink batch job is submitted to YARN by the application mode only
  override def isClusterMode(): Boolean = true

  override def clusterManager(): Option[String] = Some("yarn")

  override def appMgrInfo(): ApplicationManagerInfo = ApplicationManagerInfo(clusterManager())

  override def validateConf(): Unit = {
    if (!executionTarget.contains("yarn-application")) {
      throw new KyuubiException(
        s"Flink batch job submission requires flink.execution.target=yarn-application, " +
          s"but got ${executionTarget.getOrElse("<unset>")}")
    }
  }

  override protected[kyuubi] lazy val commands: Iterable[String] = {
    val batchKyuubiConf = new KyuubiConf(false)
    batchConf.foreach { case (k, v) => batchKyuubiConf.set(k, v) }
    // tag the batch application to be tracked by the YARN application operation
    KyuubiApplicationManager.tagApplication(batchId, shortName, clusterManager(), batchKyuubiConf)

    val flinkConf = batchKyuubiConf.getAllWithPrefix(FLINK_CONF_PREFIX, "") ++
      conf.getAllWithPrefix(FLINK_CONF_PREFIX, "").filterKeys(!_.startsWith("app.name"))

    val buffer = new mutable.ListBuffer[String]()
    buffer += flinkExecutable
    buffer += runApplicationCommand(flinkVersion)
    buffer += "-t"
    buffer += "yarn-application"
    Option(batchName).filterNot(_.isEmpty).foreach { name =>
      buffer += s"-D$YARN_APPLICATION_NAME_KEY=$name"
    }
    batchKyuubiConf.getOption(YARN_TAG_KEY).foreach { tags =>
      buffer += s"-D$YARN_TAG_KEY=$tags"
    }
    // The session user is impersonated by the Hadoop proxy user, which is set to the environment
    // variable `HADOOP_PROXY_USER` by `env`. Flink supports it only if its own delegation token
    // management is disabled, see FLINK-31109. The Hadoop client of the `flink` process obtains the
    // delegation tokens of the session user by itself, on behalf of the Kyuubi server user.
    val impersonationConf =
      if (proxyUserEnable) Map(FLINK_DELEGATION_TOKENS_ENABLED_KEY -> "false") else Map.empty
    (flinkConf ++ impersonationConf).filterNot { case (k, _) =>
      Seq(YARN_TAG_KEY, YARN_APPLICATION_NAME_KEY).contains(k)
    }.foreach { case (k, v) =>
      buffer += s"-D$k=$v"
    }
    Option(mainClass).foreach { mainClassName =>
      buffer += "-c"
      buffer += mainClassName
    }
    assert(mainResource.isDefined)
    buffer += mainResource.get
    batchArgs.foreach { arg => buffer += arg }
    buffer
  }
}
