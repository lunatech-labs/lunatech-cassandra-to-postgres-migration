package com.lunatech.sensors.cutover

import com.lunatech.sensors.storage.postgres.{PartitionMaintenance, PostgresDatabase, PostgresDb}
import com.typesafe.config.{Config, ConfigFactory}
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.actor.typed.{ActorSystem, DispatcherSelector}
import org.apache.pekko.stream.connectors.cassandra.CassandraSessionSettings
import org.apache.pekko.stream.connectors.cassandra.scaladsl.{
  CassandraSession,
  CassandraSessionRegistry
}
import org.slf4j.{Logger, LoggerFactory}
import scalikejdbc.DataSourceConnectionPool

import java.time.Duration
import scala.concurrent.Await
import scala.concurrent.duration.Duration as ScalaDuration
import scala.util.control.NonFatal

/** Copies the data from Cassandra to Postgres, then stops.
  *
  * `sbt "service/runMain com.lunatech.sensors.cutover.CopyMain"`
  */
object CopyMain:

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit =
    log.warn(
      "Each service instance must run in read-only mode (STORAGE_READ_ONLY=true). " +
        "Otherwise, the writes during the copy are missing in Postgres."
    )
    CutoverJob.run(log) { job =>
      // The readings partitions must exist before the copy inserts the readings.
      PartitionMaintenance(job.dataSource, job.retention, job.daysAhead).run()
      Await.result(Copy(job.session, job.db)(using job.system).run(), ScalaDuration.Inf)
      log.info("Copy complete. Run VerifyMain to compare the stores.")
      0
    }

/** Compares the row counts of the two stores. Exits with code 1 if a count is different.
  *
  * `sbt "service/runMain com.lunatech.sensors.cutover.VerifyMain"`
  */
object VerifyMain:

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit =
    CutoverJob.run(log) { job =>
      val comparisons = Await.result(
        Verification(job.session, job.db, job.retention, java.time.Clock.systemUTC())(using
          job.system
        ).run(),
        ScalaDuration.Inf
      )
      comparisons.foreach { c =>
        val result = if c.matches then "OK" else "DIFFERENT"
        log.info(f"${c.table}%-50s Cassandra ${c.cassandra}%8d  Postgres ${c.postgres}%8d  $result")
      }
      if comparisons.forall(_.matches) then
        log.info("The two stores have the same data. You can start the service on Postgres.")
        0
      else
        log.error("The stores are different. Do not start the service on Postgres.")
        1
    }

/** The connections that the cutover jobs use. */
private final class CutoverJob(config: Config, val system: ActorSystem[Nothing]):
  val retention: Duration = config.getDuration("app.readings.retention")
  val daysAhead: Int = config.getInt("postgres.partition-maintenance.days-ahead")
  val dataSource = PostgresDatabase.dataSource(config.getConfig("postgres"))
  val session: CassandraSession =
    CassandraSessionRegistry(system).sessionFor(CassandraSessionSettings())
  val db: PostgresDb = PostgresDb(
    DataSourceConnectionPool(dataSource),
    system.dispatchers.lookup(DispatcherSelector.fromConfig("blocking-jdbc-dispatcher"))
  )

private object CutoverJob:

  /** Runs `body`, closes the connections, and exits with the code that `body` gives. */
  def run(log: Logger)(body: CutoverJob => Int): Unit =
    val config = ConfigFactory.load()
    val system: ActorSystem[Nothing] = ActorSystem(Behaviors.empty, "cutover", config)
    val job = CutoverJob(config, system)
    val exitCode =
      try body(job)
      catch
        case NonFatal(e) =>
          log.error("The job failed. It is safe to run it again.", e)
          1
      finally
        system.terminate()
        Await.ready(system.whenTerminated, ScalaDuration.Inf)
        job.dataSource.close()
    sys.exit(exitCode)
