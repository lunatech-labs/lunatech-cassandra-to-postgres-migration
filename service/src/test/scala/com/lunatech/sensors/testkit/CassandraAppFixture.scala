package com.lunatech.sensors.testkit

import com.lunatech.sensors.{RunningApp, SensorsApp}
import com.typesafe.config.{Config, ConfigFactory}

import scala.concurrent.Await
import scala.concurrent.duration.*

object CassandraAppFixture extends AppFixture:

  val name = "Cassandra"

  def start(overrides: Config): RunningApp =
    startWith(overrides, CassandraTestContainer.contactPoint)

  def startWithUnavailableStorage(): RunningApp =
    startWith(
      ConfigFactory.parseString("datastax-java-driver.advanced.connection.connect-timeout = 1s"),
      "127.0.0.1:1"
    )

  private def startWith(overrides: Config, contactPoint: String): RunningApp =
    val config = overrides
      .withFallback(ConfigFactory.parseString(s"""
        app.http.port = 0
        datastax-java-driver.basic.contact-points = ["$contactPoint"]
      """))
      .withFallback(PostgresTestContainer.config)
      .withFallback(ConfigFactory.load())
      .resolve()
    Await.result(SensorsApp.start(config), 60.seconds)
