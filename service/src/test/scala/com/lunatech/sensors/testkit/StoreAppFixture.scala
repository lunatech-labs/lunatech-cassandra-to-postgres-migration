package com.lunatech.sensors.testkit

import com.lunatech.sensors.{RunningApp, SensorsApp}
import com.typesafe.config.{Config, ConfigFactory}

import scala.concurrent.Await
import scala.concurrent.duration.*

/** Starts the service against the test containers, with one store. */
class StoreAppFixture(store: String) extends AppFixture:

  val name = s"store=$store"

  def start(overrides: Config): RunningApp =
    startWith(
      overrides
        .withFallback(ConfigFactory.parseString(s"""
          datastax-java-driver.basic.contact-points = ["${CassandraTestContainer.contactPoint}"]
        """))
        .withFallback(PostgresTestContainer.config)
    )

  /** Both stores are unreachable. The service still starts, and each request gives 503. */
  def startWithUnavailableStorage(): RunningApp =
    startWith(ConfigFactory.parseString("""
      datastax-java-driver.basic.contact-points = ["127.0.0.1:1"]
      datastax-java-driver.advanced.connection.connect-timeout = 1s
      postgres.url = "jdbc:postgresql://127.0.0.1:1/sensors"
      postgres.connection-timeout = 1s
      postgres.migrate-on-start = false
    """))

  private def startWith(config: Config): RunningApp =
    val resolved = config
      .withFallback(ConfigFactory.parseString(s"""
        app.http.port = 0
        storage.store = $store
      """))
      .withFallback(ConfigFactory.load())
      .resolve()
    Await.result(SensorsApp.start(resolved), 60.seconds)
