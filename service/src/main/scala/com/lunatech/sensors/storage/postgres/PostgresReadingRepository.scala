package com.lunatech.sensors.storage.postgres

import com.lunatech.sensors.domain.{Reading, ReadingsQuery}
import com.lunatech.sensors.storage.ReadingRepository
import com.lunatech.sensors.storage.postgres.PostgresBinders.*
import org.apache.pekko.Done
import scalikejdbc.*

import java.time.Duration
import java.util.UUID
import scala.concurrent.Future

/** One `readings` table replaces the two query tables of Cassandra. Campaign readings come from a
  * join, so a write does not need a fan-out.
  *
  * The partition maintenance drops whole days. Each query also filters on the retention, so that
  * the results are the same as with the TTL of Cassandra.
  */
final class PostgresReadingRepository(db: PostgresDb, retention: Duration)
    extends ReadingRepository:
  import PostgresReadingRepository.*

  // Postgres reads ISO-8601 durations such as PT2160H.
  private val retentionInterval = retention.toString

  /** An upsert on the natural key, like the INSERT of Cassandra: the last write wins. */
  def insert(deviceId: UUID, readings: Seq[Reading]): Future[Done] =
    db.localTx { implicit session =>
      sql"""INSERT INTO readings (device_id, recorded_at, metric, value, unit)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (device_id, recorded_at, metric) DO UPDATE SET
              value = EXCLUDED.value,
              unit = EXCLUDED.unit"""
        .batch(readings.map(r => Seq(r.deviceId, r.recordedAt, r.metric, r.value, r.unit))*)
        .apply()
      Done
    }

  def findByDevice(deviceId: UUID, query: ReadingsQuery): Future[Seq[Reading]] =
    db.readOnly { implicit session =>
      sql"""SELECT device_id, metric, recorded_at, value, unit
            FROM readings
            WHERE device_id = $deviceId
              AND recorded_at >= ${query.from} AND recorded_at < ${query.to}
              AND recorded_at >= now() - $retentionInterval::interval
            ORDER BY recorded_at DESC, metric
            LIMIT ${query.limit}"""
        .map(toReading)
        .list
        .apply()
    }

  def findByCampaign(campaignId: UUID, query: ReadingsQuery): Future[Seq[Reading]] =
    db.readOnly { implicit session =>
      sql"""SELECT r.device_id, r.metric, r.recorded_at, r.value, r.unit
            FROM campaigns c
            JOIN campaign_devices cd ON cd.campaign_id = c.campaign_id
            JOIN readings r ON r.device_id = cd.device_id
              AND r.recorded_at >= c.starts_at AND r.recorded_at < c.ends_at
            WHERE c.campaign_id = $campaignId
              AND r.recorded_at >= ${query.from} AND r.recorded_at < ${query.to}
              AND r.recorded_at >= now() - $retentionInterval::interval
            ORDER BY r.recorded_at DESC, r.device_id, r.metric
            LIMIT ${query.limit}"""
        .map(toReading)
        .list
        .apply()
    }

object PostgresReadingRepository:

  private def toReading(rs: WrappedResultSet): Reading =
    Reading(
      deviceId = rs.uuid("device_id"),
      metric = rs.string("metric"),
      recordedAt = rs.instant("recorded_at"),
      value = rs.double("value"),
      unit = rs.string("unit")
    )
