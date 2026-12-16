package com.lunatech.sensors.testkit

import com.lunatech.sensors.storage.postgres.{
  PartitionMaintenance,
  PostgresDatabase,
  PostgresRepositories
}
import com.typesafe.config.ConfigFactory
import org.apache.pekko.Done

import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{ExecutionContext, Future}

object PostgresRepositoryFixture extends RepositoryFixture:

  val name = "Postgres"

  private val databases = AtomicInteger()

  /** Each start uses a new database, with the migrations and the partitions in place. */
  def start(readingsRetention: Duration): RepositoryHandle =
    val config = PostgresTestContainer
      .newDatabase(s"repositories_${databases.incrementAndGet()}")
      .withFallback(ConfigFactory.load())
      .getConfig("postgres")
    val dataSource = PostgresDatabase.dataSource(config)
    PostgresDatabase.migrate(dataSource)
    PartitionMaintenance(dataSource, readingsRetention, daysAhead = 7).run()

    val executor = Executors.newFixedThreadPool(config.getInt("pool-size"))
    val repositories = PostgresRepositories(
      dataSource,
      readingsRetention,
      ExecutionContext.fromExecutorService(executor)
    )
    RepositoryHandle(
      repositories,
      () =>
        executor.shutdown()
        dataSource.close()
        Future.successful(Done)
    )
