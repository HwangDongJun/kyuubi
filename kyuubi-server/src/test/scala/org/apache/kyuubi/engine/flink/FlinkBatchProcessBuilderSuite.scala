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

import java.nio.file.{Files, Paths}
import java.util.UUID

import scala.collection.immutable.ListMap

import org.apache.kyuubi.{KyuubiException, KyuubiFunSuite}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiReservedKeys.KYUUBI_ENGINE_APP_MGR_INFO_KEY
import org.apache.kyuubi.engine.{ApplicationManagerInfo, KyuubiApplicationManager}
import org.apache.kyuubi.engine.ApplicationManagerInfo.serialize

class FlinkBatchProcessBuilderSuite extends KyuubiFunSuite {

  private val tempFlinkHome = {
    val home = Files.createTempDirectory("flink-home").toFile
    val lib = Files.createDirectories(Paths.get(home.getPath, "lib"))
    Files.createFile(Paths.get(lib.toString, "flink-dist-1.20.5.jar"))
    home
  }

  private val batchId = UUID.randomUUID().toString
  private val mainResource = "hdfs:///path/to/batch.jar"
  private val mainClass = "org.example.BatchJob"

  private def newConf(target: Option[String] = Some("yarn-application")): KyuubiConf = {
    val conf = KyuubiConf(false)
      .set(KYUUBI_ENGINE_APP_MGR_INFO_KEY, serialize(ApplicationManagerInfo(None)))
    target.foreach(conf.set("flink.execution.target", _))
    conf
  }

  private def newBuilder(
      conf: KyuubiConf = newConf(),
      batchName: String = "flink-batch",
      batchConf: Map[String, String] = Map.empty,
      batchArgs: Seq[String] = Seq.empty,
      className: String = mainClass): FlinkBatchProcessBuilder = {
    new FlinkBatchProcessBuilder(
      "kyuubi",
      conf,
      batchId,
      batchName,
      Some(mainResource),
      className,
      batchConf,
      batchArgs,
      None) {
      override def env: Map[String, String] = ListMap("FLINK_HOME" -> tempFlinkHome.getPath)
    }
  }

  // the same as the other builder suites, which verify the command which is actually executed
  private def commandsOf(builder: FlinkBatchProcessBuilder): Seq[String] =
    builder.toString.split("\\s+").toSeq.filterNot(t => t == "\\" || t.isEmpty)

  test("submit the batch jar to YARN in the application mode") {
    val builder = newBuilder(batchArgs = Seq("--input", "in", "--output", "out"))
    val commands = commandsOf(builder)

    assert(commands.head === builder.flinkExecutable)
    assert(commands.slice(1, 4) === Seq("run-application", "-t", "yarn-application"))
    // the main class and the user jar come after the options, followed by the arguments
    val mainClassIndex = commands.indexOf("-c")
    assert(commands.slice(
      mainClassIndex,
      mainClassIndex + 3) === Seq("-c", mainClass, mainResource))
    assert(commands.drop(mainClassIndex + 3) === Seq("--input", "in", "--output", "out"))
  }

  test("the batch name and the batch tag are passed as YARN options") {
    val commands = commandsOf(newBuilder(batchName = "my-flink-batch"))

    assert(commands.contains("-Dyarn.application.name=my-flink-batch"))
    // the tag is what the YARN application operation uses to find the application
    assert(commands.exists(c => c.startsWith("-Dyarn.tags=") && c.contains(batchId)))
  }

  test("the batch is tracked as a YARN application") {
    val builder = newBuilder()

    assert(builder.clusterManager() === Some("yarn"))
    assert(builder.isClusterMode())
    assert(builder.appMgrInfo() === ApplicationManagerInfo(Some("yarn")))
  }

  test("the submit process follows kyuubi.session.engine.startup.waitCompletion") {
    // the Flink application runs on YARN, so the client process can be destroyed after submitting
    val destroyConf = newConf().set(KyuubiConf.SESSION_ENGINE_STARTUP_WAIT_COMPLETION, false)
    assert(!newBuilder(destroyConf).waitEngineCompletion)

    val waitConf = newConf().set(KyuubiConf.SESSION_ENGINE_STARTUP_WAIT_COMPLETION, true)
    assert(newBuilder(waitConf).waitEngineCompletion)
  }

  test("flink configurations of the batch are passed as Flink options") {
    val commands = commandsOf(newBuilder(batchConf = Map(
      "flink.parallelism.default" -> "2",
      "flink.taskmanager.numberOfTaskSlots" -> "3")))

    assert(commands.contains("-Dparallelism.default=2"))
    assert(commands.contains("-Dtaskmanager.numberOfTaskSlots=3"))
  }

  test("a batch tag given by the client is kept and the batch id is appended") {
    val commands = commandsOf(newBuilder(batchConf = Map("flink.yarn.tags" -> "team-a")))
    val tags = commands.find(_.startsWith("-Dyarn.tags=")).get.stripPrefix("-Dyarn.tags=")

    assert(tags.split(",").toSet.contains("team-a"))
    assert(tags.contains(batchId))
  }

  test("reject the batch when the Flink execution target is not yarn-application") {
    Seq(None, Some("yarn-session"), Some("local")).foreach { target =>
      val e = intercept[KyuubiException](newBuilder(newConf(target)).validateConf())
      assert(e.getMessage.contains("flink.execution.target=yarn-application"))
    }
    // should not throw
    newBuilder().validateConf()
  }

  // the user impersonation takes effect only on a Kerberized environment, which is not available
  // in a unit test, so the check of it is overridden
  private def newImpersonatingBuilder(
      impersonation: Boolean,
      proxyUser: String = "alice"): FlinkBatchProcessBuilder = {
    val conf = newConf().set(KyuubiConf.ENGINE_FLINK_DOAS_ENABLED, impersonation)
    new FlinkBatchProcessBuilder(
      proxyUser,
      conf,
      batchId,
      "flink-batch",
      Some(mainResource),
      mainClass,
      Map.empty,
      Seq.empty,
      None) {
      override def env: Map[String, String] = {
        // keep the environment variables which are computed by the Flink process builder
        super.env ++ Map("FLINK_HOME" -> tempFlinkHome.getPath)
      }
      override protected lazy val proxyUserEnable: Boolean = impersonation
    }
  }

  test("the batch is submitted as the session user by the Hadoop proxy user") {
    val builder = newImpersonatingBuilder(impersonation = true, proxyUser = "alice")
    // the Hadoop client of the flink process impersonates the session user
    assert(builder.env.get(FlinkProcessBuilder.FLINK_PROXY_USER_KEY).contains("alice"))
    // the proxy user is supported by Flink only without its own delegation token management
    // the value of the option is redacted in the string form of the builder
    assert(builder.commands.toSeq.contains("-Dsecurity.delegation.tokens.enabled=false"))
    // the impersonation does not reject the batch
    builder.validateConf()
  }

  test("the batch is submitted as the server user without the user impersonation") {
    val builder = newImpersonatingBuilder(impersonation = false)
    assert(!builder.env.contains(FlinkProcessBuilder.FLINK_PROXY_USER_KEY))
    assert(!builder.commands.exists(_.startsWith("-Dsecurity.delegation.tokens.enabled")))
    builder.validateConf()
  }

  test("the supported batch types of the application manager tag Flink applications") {
    val conf = KyuubiConf(false)
    KyuubiApplicationManager.tagApplication(batchId, "flink", Some("yarn"), conf)
    assert(conf.getOption("yarn.tags").exists(_.contains(batchId)))
  }
}
