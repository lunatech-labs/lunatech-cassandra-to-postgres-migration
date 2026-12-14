package com.lunatech.sensors.storage

import com.lunatech.sensors.storage.migration.{MigrationRepositories, Store}

import scala.concurrent.ExecutionContext

/** Chooses the repositories of the service from the storage mode. */
object Storage:

  /** The service connects to Cassandra only if the mode uses it. */
  def repositories(mode: StorageMode, cassandra: => Repositories, postgres: Repositories)(using
      ExecutionContext
  ): Repositories =
    lazy val cassandraStore = Store("Cassandra", cassandra)
    val postgresStore = Store("Postgres", postgres)
    val writeTo = mode.writeMode match
      case WriteMode.Cassandra => Seq(cassandraStore)
      case WriteMode.Dual      => Seq(cassandraStore, postgresStore)
      case WriteMode.Postgres  => Seq(postgresStore)
    val readFrom = mode.readFrom match
      case ReadFrom.Cassandra => cassandraStore
      case ReadFrom.Postgres  => postgresStore
    MigrationRepositories(mode, writeTo, readFrom)
