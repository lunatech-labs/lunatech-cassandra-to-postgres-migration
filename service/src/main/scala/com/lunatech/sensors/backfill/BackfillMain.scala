package com.lunatech.sensors.backfill

import com.lunatech.sensors.storage.postgres.{PostgresDatabase, PostgresDb}
import com.typesafe.config.ConfigFactory
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.actor.typed.{ActorSystem, DispatcherSelector}
import org.apache.pekko.stream.connectors.cassandra.CassandraSessionSettings
import org.apache.pekko.stream.connectors.cassandra.scaladsl.CassandraSessionRegistry
import org.slf4j.LoggerFactory
import scalikejdbc.DataSourceConnectionPool

import scala.concurrent.Await
import scala.concurrent.duration.Duration
import scala.util.control.NonFatal

/** Copies devices and campaigns from Cassandra to Postgres, then stops.
  *
  * `sbt "service/runMain com.lunatech.sensors.backfill.BackfillMain"`
  */
object BackfillMain:

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit =
    log.warn(
      "Every service instance must already run with write-mode=dual. " +
        "If an instance still writes only to Cassandra, its writes during the backfill are " +
        "missing in Postgres."
    )
    val config = ConfigFactory.load()
    given system: ActorSystem[Nothing] = ActorSystem(Behaviors.empty, "backfill", config)
    val dataSource = PostgresDatabase.dataSource(config.getConfig("postgres"))
    val exitCode =
      try
        val session = CassandraSessionRegistry(system).sessionFor(CassandraSessionSettings())
        val blockingJdbc =
          system.dispatchers.lookup(DispatcherSelector.fromConfig("blocking-jdbc-dispatcher"))
        val db = PostgresDb(DataSourceConnectionPool(dataSource), blockingJdbc)
        Await.result(Backfill(session, db).run(), Duration.Inf)
        log.info("Backfill complete")
        0
      catch
        case NonFatal(e) =>
          log.error("Backfill failed. It is safe to run it again.", e)
          1
      finally
        system.terminate()
        Await.ready(system.whenTerminated, Duration.Inf)
        dataSource.close()
    sys.exit(exitCode)
