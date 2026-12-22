package io.ignifyr.engine

import com.typesafe.config.{Config, ConfigFactory}
import com.typesafe.scalalogging.Logger
import org.apache.pekko.actor.ActorSystem

object Execution {
  private val logger: Logger = Logger(this.getClass)

  implicit lazy val actorSystem: ActorSystem = {
    val system = ActorSystem("Ignifyr")
    legacyAkkaSettingsWarning(userConfiguration).foreach(warning => logger.warn(warning))
    system
  }

  /**
   * What the user configured: the system properties over the application configuration (`-Dconfig.file`, else
   * `application.conf`), without the `reference.conf` files of the libraries, as a library that is still built on
   * Akka brings an `akka` block of its own.
   */
  private def userConfiguration: Config =
    ConfigFactory.defaultOverrides().withFallback(ConfigFactory.defaultApplication())

  /**
   * Until 3.0 the actor system and the HTTP server were configured under `akka`. They are Apache Pekko now and read
   * `pekko`, so a configuration that still has an `akka` block (or `-Dakka.*` properties) would lose those settings
   * without a word.
   *
   * @param config what the user configured (not resolved, so no value is read from it)
   * @return what to tell the user, if the configuration still has settings under `akka`
   */
  private[ignifyr] def legacyAkkaSettingsWarning(config: Config): Option[String] =
    if (config.root().containsKey("akka"))
      Some(
        "The configuration has settings under 'akka', which are ignored: since 3.0 Ignifyr runs on Apache Pekko. " +
          "Rename the block (or the -Dakka.* properties) to 'pekko', its content unchanged: " +
          "e.g. akka.http.server.request-timeout becomes pekko.http.server.request-timeout."
      )
    else None
}
