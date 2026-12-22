package io.ignifyr.test.engine

import com.typesafe.config.ConfigFactory
import io.ignifyr.engine.Execution
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * A configuration written for Ignifyr 2.x configures the actor system and the HTTP server under `akka`. Those settings
 * are not read any more, and nothing else would tell the user so.
 */
class ExecutionTest extends AnyFlatSpec with Matchers {

  "Execution" should "warn about a configuration that still has an akka block" in {
    val config = ConfigFactory.parseString("""
        |akka = {
        |  daemonic = "on"
        |  http.server.request-timeout = 120 s
        |}
        |""".stripMargin)
    val warning = Execution.legacyAkkaSettingsWarning(config)
    warning shouldBe defined
    warning.get should include("pekko")
  }

  it should "warn about a single akka setting, as a -Dakka.* property gives" in {
    val config = ConfigFactory.parseString("akka.http.server.idle-timeout = 5 s")
    Execution.legacyAkkaSettingsWarning(config) shouldBe defined
  }

  it should "say nothing about a configuration with a pekko block" in {
    val config = ConfigFactory.parseString("""
        |pekko = {
        |  daemonic = "on"
        |  http.server.request-timeout = 120 s
        |}
        |""".stripMargin)
    Execution.legacyAkkaSettingsWarning(config) shouldBe empty
  }

  it should "say nothing about the application configuration of this module" in {
    Execution.legacyAkkaSettingsWarning(ConfigFactory.defaultApplication()) shouldBe empty
  }
}
