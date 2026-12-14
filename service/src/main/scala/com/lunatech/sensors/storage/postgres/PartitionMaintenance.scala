package com.lunatech.sensors.storage.postgres

import org.apache.pekko.actor.Cancellable
import org.apache.pekko.actor.typed.ActorSystem
import org.slf4j.LoggerFactory

import java.time.Duration
import javax.sql.DataSource
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.FiniteDuration
import scala.util.Using
import scala.util.control.NonFatal

/** Calls `maintain_readings_partitions` (see `V2__readings_partitions.sql`). It creates the daily
  * partitions ahead of time and drops the partitions that are older than the retention.
  */
final class PartitionMaintenance(dataSource: DataSource, retention: Duration, daysAhead: Int):

  private val log = LoggerFactory.getLogger(getClass)

  /** Blocks the calling thread. */
  def run(): Unit =
    Using.resource(dataSource.getConnection) { connection =>
      Using.resource(
        connection.prepareStatement("SELECT maintain_readings_partitions(?::interval, ?)")
      ) { statement =>
        // Postgres reads ISO-8601 durations such as PT2160H.
        statement.setString(1, retention.toString)
        statement.setInt(2, daysAhead)
        statement.execute()
      }
    }
    log.info(s"Readings partitions are up to date (retention $retention, $daysAhead days ahead)")

  /** Runs the maintenance at a fixed interval. A failure is logged: the partitions are created days
    * ahead, so the next run has time to correct it.
    */
  def schedule(interval: FiniteDuration, blockingEc: ExecutionContext)(using
      system: ActorSystem[?]
  ): Cancellable =
    system.scheduler.scheduleAtFixedRate(interval, interval) { () =>
      try run()
      catch case NonFatal(e) => log.error("Readings partition maintenance failed", e)
    }(using blockingEc)
