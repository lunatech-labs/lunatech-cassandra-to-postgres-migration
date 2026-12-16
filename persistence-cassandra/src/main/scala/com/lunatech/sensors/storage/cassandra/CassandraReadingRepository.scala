package com.lunatech.sensors.storage.cassandra

import com.datastax.oss.driver.api.core.cql.{PreparedStatement, Row}
import com.lunatech.sensors.domain.{Reading, ReadingsQuery}
import com.lunatech.sensors.storage.ReadingRepository
import org.apache.pekko.Done
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.stream.connectors.cassandra.scaladsl.CassandraSession
import org.apache.pekko.stream.scaladsl.{Sink, Source}

import java.time.{Clock, Duration, Instant}
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** Readings live in two query tables: `readings_by_device` and `readings_by_campaign`.
  *
  * The campaign fan-out is a Cassandra concern: Cassandra cannot join, so each reading is copied to
  * each campaign that contains it. A TTL on each row applies the retention.
  */
final class CassandraReadingRepository(
    session: CassandraSession,
    retention: Duration,
    clock: Clock
)(using
    system: ActorSystem[?]
) extends ReadingRepository:
  import CassandraReadingRepository.*

  private given ExecutionContext = system.executionContext

  private lazy val selectCampaignWindows = session.prepare(
    "SELECT campaign_id, starts_at, ends_at FROM campaigns_by_device WHERE device_id = ?"
  )
  private lazy val insertReadingByDevice = session.prepare(
    "INSERT INTO readings_by_device (device_id, recorded_at, metric, value) VALUES (?, ?, ?, ?) " +
      "USING TTL ?"
  )
  private lazy val insertReadingByCampaign = session.prepare(
    "INSERT INTO readings_by_campaign (campaign_id, recorded_at, device_id, metric, value) " +
      "VALUES (?, ?, ?, ?, ?) USING TTL ?"
  )
  private lazy val selectReadingsByDevice = session.prepare(
    "SELECT device_id, metric, recorded_at, value FROM readings_by_device " +
      "WHERE device_id = ? AND recorded_at >= ? AND recorded_at < ? LIMIT ?"
  )
  private lazy val selectReadingsByCampaign = session.prepare(
    "SELECT device_id, metric, recorded_at, value FROM readings_by_campaign " +
      "WHERE campaign_id = ? AND recorded_at >= ? AND recorded_at < ? LIMIT ?"
  )

  /** Each reading goes to `readings_by_device` and to `readings_by_campaign` for each campaign
    * whose window contains `recordedAt`.
    */
  def insert(deviceId: UUID, readings: Seq[Reading]): Future[Done] =
    val writeTime = clock.instant()
    for
      windows <- selectCampaignWindows.flatMap(s => session.selectAll(s.bind(deviceId)))
      byDevice <- insertReadingByDevice
      byCampaign <- insertReadingByCampaign
      statements = readings.flatMap { reading =>
        val ttl = Integer.valueOf(ttlSeconds(reading, writeTime))
        val value = java.lang.Double.valueOf(reading.value)
        val deviceRow =
          byDevice.bind(reading.deviceId, reading.recordedAt, reading.metric, value, ttl)
        val campaignRows = windows.map(toWindow).filter(_.covers(reading.recordedAt)).map { w =>
          byCampaign.bind(
            w.campaignId,
            reading.recordedAt,
            reading.deviceId,
            reading.metric,
            value,
            ttl
          )
        }
        deviceRow +: campaignRows
      }
      done <- Source(statements)
        .mapAsyncUnordered(WriteParallelism)(session.executeWrite)
        .runWith(Sink.ignore)
    yield done

  /** The TTL follows the age of the reading, not its write time. A reading that is 10 minutes old
    * when it arrives expires 10 minutes before the retention ends.
    */
  private def ttlSeconds(reading: Reading, writeTime: Instant): Int =
    val remaining = retention.minus(Duration.between(reading.recordedAt, writeTime))
    // TTL 0 means "never expire" in Cassandra, so keep at least 1 second.
    math.max(1L, math.ceil(remaining.toMillis / 1000.0).toLong).toInt

  def findByDevice(deviceId: UUID, query: ReadingsQuery): Future[Seq[Reading]] =
    select(selectReadingsByDevice, deviceId, query)

  def findByCampaign(campaignId: UUID, query: ReadingsQuery): Future[Seq[Reading]] =
    select(selectReadingsByCampaign, campaignId, query)

  private def select(statement: Future[PreparedStatement], key: UUID, query: ReadingsQuery) =
    statement
      .flatMap { s =>
        session.selectAll(s.bind(key, query.from, query.to, Integer.valueOf(ReadingsQuery.MaxRows)))
      }
      .map(_.map(toReading))

object CassandraReadingRepository:

  private val WriteParallelism = 16

  /** The window `[startsAt, endsAt)` of a campaign that contains the device. */
  private final case class CampaignWindow(campaignId: UUID, startsAt: Instant, endsAt: Instant):
    def covers(instant: Instant): Boolean = !instant.isBefore(startsAt) && instant.isBefore(endsAt)

  private def toWindow(row: Row): CampaignWindow =
    CampaignWindow(
      row.getUuid("campaign_id"),
      row.getInstant("starts_at"),
      row.getInstant("ends_at")
    )

  private[sensors] def toReading(row: Row): Reading =
    Reading(
      deviceId = row.getUuid("device_id"),
      metric = row.getString("metric"),
      recordedAt = row.getInstant("recorded_at"),
      value = row.getDouble("value")
    )
