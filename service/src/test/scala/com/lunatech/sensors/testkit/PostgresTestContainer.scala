package com.lunatech.sensors.testkit

import com.typesafe.config.{Config, ConfigFactory, ConfigValueFactory}
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName

import java.sql.DriverManager
import scala.util.Using

/** One Postgres container for the whole test run. */
object PostgresTestContainer:

  private lazy val container: PostgreSQLContainer =
    val c = PostgreSQLContainer(DockerImageName.parse("postgres:19.0"))
      .withDatabaseName("sensors")
    c.start()
    c

  /** The `postgres` config of the service for the shared database. */
  def config: Config = configFor(container.getJdbcUrl)

  /** Creates an empty database, for a test that must not share its data. */
  def newDatabase(name: String): Config =
    Using.resource(
      DriverManager.getConnection(
        container.getJdbcUrl,
        container.getUsername,
        container.getPassword
      )
    )(_.createStatement().execute(s"CREATE DATABASE $name"))
    configFor(container.getJdbcUrl.replace("/sensors", s"/$name"))

  private def configFor(url: String): Config =
    ConfigFactory
      .empty()
      .withValue("postgres.url", ConfigValueFactory.fromAnyRef(url))
      .withValue("postgres.user", ConfigValueFactory.fromAnyRef(container.getUsername))
      .withValue("postgres.password", ConfigValueFactory.fromAnyRef(container.getPassword))
