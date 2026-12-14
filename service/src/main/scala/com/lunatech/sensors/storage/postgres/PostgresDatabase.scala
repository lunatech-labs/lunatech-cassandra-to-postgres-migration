package com.lunatech.sensors.storage.postgres

import com.typesafe.config.Config
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import org.flywaydb.core.Flyway
import org.slf4j.LoggerFactory

object PostgresDatabase:

  private val log = LoggerFactory.getLogger(getClass)

  /** The connection pool. The service starts even if Postgres is not available: each call then
    * fails, and the API gives 503.
    */
  def dataSource(config: Config): HikariDataSource =
    val hikari = HikariConfig()
    hikari.setPoolName("postgres")
    hikari.setJdbcUrl(config.getString("url"))
    hikari.setUsername(config.getString("user"))
    hikari.setPassword(config.getString("password"))
    hikari.setMaximumPoolSize(config.getInt("pool-size"))
    hikari.setConnectionTimeout(config.getDuration("connection-timeout").toMillis)
    hikari.setInitializationFailTimeout(-1)
    HikariDataSource(hikari)

  /** Applies the migrations in `db/migration`. */
  def migrate(dataSource: HikariDataSource): Unit =
    val result = Flyway.configure().dataSource(dataSource).load().migrate()
    log.info(
      s"Postgres schema is at version ${result.targetSchemaVersion} " +
        s"(${result.migrationsExecuted} migrations applied)"
    )
