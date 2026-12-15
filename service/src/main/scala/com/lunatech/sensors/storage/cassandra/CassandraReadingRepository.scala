package com.lunatech.sensors.storage.cassandra

import com.datastax.oss.driver.api.core.cql.Row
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
    campaigns: CassandraCampaignRepository,
    retention: Duration,
    clock: Clock
)(using system: ActorSystem[?])
    extends ReadingRepository:
  import CassandraReadingRepository.*

  private given ExecutionContext = system.executionContext

  private lazy val insertReadingByDevice = session.prepare(
    "INSERT INTO readings_by_device (device_id, recorded_at, metric, value, unit) " +
      "VALUES (?, ?, ?, ?, ?) USING TTL ?"
  )
  private lazy val insertReadingByCampaign = session.prepare(
    "INSERT INTO readings_by_campaign (campaign_id, recorded_at, device_id, metric, value, unit) " +
      "VALUES (?, ?, ?, ?, ?, ?) USING TTL ?"
  )
  private lazy val selectReadingsByDevice = session.prepare(
    "SELECT device_id, metric, recorded_at, value, unit FROM readings_by_device " +
      "WHERE device_id = ? AND recorded_at >= ? AND recorded_at < ? LIMIT ?"
  )
  private lazy val selectReadingsByCampaign = session.prepare(
    "SELECT device_id, metric, recorded_at, value, unit FROM readings_by_campaign " +
      "WHERE campaign_id = ? AND recorded_at >= ? AND recorded_at < ? LIMIT ?"
  )

  /** Each reading goes to `readings_by_device` and to `readings_by_campaign` for each campaign
    * whose window contains `recordedAt`.
    */
  def insert(deviceId: UUID, readings: Seq[Reading]): Future[Done] =
    val writeTime = clock.instant()
    for
      deviceCampaigns <- campaigns.findByDevice(deviceId)
      byDevice <- insertReadingByDevice
      byCampaign <- insertReadingByCampaign
      statements = readings.flatMap { reading =>
        val ttl = Integer.valueOf(ttlSeconds(reading, writeTime))
        val deviceRow = byDevice.bind(
          reading.deviceId,
          reading.recordedAt,
          reading.metric,
          java.lang.Double.valueOf(reading.value),
          reading.unit,
          ttl
        )
        val campaignRows = deviceCampaigns.filter(_.covers(reading.recordedAt)).map { campaign =>
          byCampaign.bind(
            campaign.campaignId,
            reading.recordedAt,
            reading.deviceId,
            reading.metric,
            java.lang.Double.valueOf(reading.value),
            reading.unit,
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
    selectReadingsByDevice
      .flatMap { statement =>
        session.selectAll(
          statement.bind(deviceId, query.from, query.to, Integer.valueOf(query.limit))
        )
      }
      .map(_.map(toReading))

  def findByCampaign(campaignId: UUID, query: ReadingsQuery): Future[Seq[Reading]] =
    selectReadingsByCampaign
      .flatMap { statement =>
        session.selectAll(
          statement.bind(campaignId, query.from, query.to, Integer.valueOf(query.limit))
        )
      }
      .map(_.map(toReading))

object CassandraReadingRepository:

  private val WriteParallelism = 16

  private[sensors] def toReading(row: Row): Reading =
    Reading(
      deviceId = row.getUuid("device_id"),
      metric = row.getString("metric"),
      recordedAt = row.getInstant("recorded_at"),
      value = row.getDouble("value"),
      unit = row.getString("unit")
    )
