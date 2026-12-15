package com.lunatech.sensors.testkit

import com.lunatech.sensors.{RunningApp, SensorsApp}
import com.typesafe.config.{Config, ConfigFactory}

import scala.concurrent.Await
import scala.concurrent.duration.*

/** Starts the service against the Postgres test container. */
object PostgresAppFixture extends AppFixture:

  val name = "Postgres"

  def start(overrides: Config): RunningApp =
    startWith(overrides.withFallback(PostgresTestContainer.config))

  /** Postgres is unreachable. The service still starts, and each request gives 503. */
  def startWithUnavailableStorage(): RunningApp =
    startWith(ConfigFactory.parseString("""
      postgres.url = "jdbc:postgresql://127.0.0.1:1/sensors"
      postgres.connection-timeout = 1s
      postgres.migrate-on-start = false
    """))

  private def startWith(config: Config): RunningApp =
    val resolved = config
      .withFallback(ConfigFactory.parseString("app.http.port = 0"))
      .withFallback(ConfigFactory.load())
      .resolve()
    Await.result(SensorsApp.start(resolved), 60.seconds)
