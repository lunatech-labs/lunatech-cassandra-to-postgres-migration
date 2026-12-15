package com.lunatech.sensors.cutover

import com.datastax.oss.driver.api.core.cql.{Row, SimpleStatement}
import com.lunatech.sensors.domain.{Campaign, Device, Reading}
import com.lunatech.sensors.storage.cassandra.{
  CassandraCampaignRepository,
  CassandraDeviceRepository,
  CassandraReadingRepository
}
import com.lunatech.sensors.storage.postgres.PostgresBinders.*
import com.lunatech.sensors.storage.postgres.PostgresDb
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.stream.connectors.cassandra.scaladsl.{CassandraSession, CassandraSource}
import org.slf4j.LoggerFactory
import scalikejdbc.*

import scala.concurrent.{ExecutionContext, Future}

/** The counts of one table. `skipped` rows were already in Postgres. */
final case class Counts(read: Long, inserted: Long):
  def skipped: Long = read - inserted
  def +(other: Counts): Counts = Counts(read + other.read, inserted + other.inserted)

final case class CopyResult(devices: Counts, campaigns: Counts, readings: Counts)

/** Copies the data from Cassandra to Postgres, once, during the write freeze.
  *
  * The copy reads only the tables that own the data: `devices`, `campaigns`, and
  * `readings_by_device`. It does not copy the query tables `campaigns_by_device` and
  * `readings_by_campaign`: Postgres gets the same results with a join. Cassandra does not return
  * expired rows, so the copy keeps the retention of the readings.
  *
  * The inserts use `ON CONFLICT DO NOTHING`, so that a second run after a failure inserts only the
  * rows that are missing.
  */
final class Copy(session: CassandraSession, db: PostgresDb)(using system: ActorSystem[?]):
  import Copy.*

  private val log = LoggerFactory.getLogger(getClass)
  private given ExecutionContext = system.executionContext

  def run(): Future[CopyResult] =
    for
      devices <- copy("devices", SelectDevices, CassandraDeviceRepository.toDevice)(insertDevices)
      campaigns <- copy("campaigns", SelectCampaigns, CassandraCampaignRepository.toCampaign)(
        insertCampaigns
      )
      readings <- copy("readings", SelectReadings, CassandraReadingRepository.toReading)(
        insertReadings
      )
    yield CopyResult(devices, campaigns, readings)

  private def copy[A](table: String, cql: String, toEntity: Row => A)(
      insert: Seq[A] => DBSession => Long
  ): Future[Counts] =
    log.info(s"Copy of $table: start")
    CassandraSource(SimpleStatement.newInstance(cql).setPageSize(FetchSize))(using session)
      .map(toEntity)
      .grouped(GroupSize)
      // One group at a time: each group is one Postgres transaction.
      .mapAsync(1)(group => db.localTx(insert(group)).map(inserted => Counts(group.size, inserted)))
      .runFold(Counts(0, 0))(_ + _)
      .map { counts =>
        log.info(
          s"Copy of $table: ${counts.read} read, ${counts.inserted} inserted, " +
            s"${counts.skipped} skipped"
        )
        counts
      }

object Copy:

  private val FetchSize = 500
  private val GroupSize = 500

  private val SelectDevices =
    "SELECT device_id, name, model, location, tags, attributes, created_at, updated_at FROM devices"
  private val SelectCampaigns =
    "SELECT campaign_id, name, starts_at, ends_at, device_ids, created_at FROM campaigns"
  private val SelectReadings =
    "SELECT device_id, metric, recorded_at, value, unit FROM readings_by_device"

  private def insertDevices(devices: Seq[Device])(session: DBSession): Long =
    given DBSession = session
    devices.map { device =>
      val location = device.location
      sql"""INSERT INTO devices (device_id, name, model, latitude, longitude, altitude_m, tags,
                                 attributes, created_at, updated_at)
            VALUES (${device.deviceId}, ${device.name}, ${device.model},
                    ${location.map(_.latitude)}, ${location.map(_.longitude)},
                    ${location.flatMap(_.altitudeM)}, ${textArray(device.tags)},
                    ${jsonb(device.attributes)}, ${device.createdAt}, ${device.updatedAt})
            ON CONFLICT (device_id) DO NOTHING""".update.apply().toLong
    }.sum

  /** The campaigns of the group and their devices, in the transaction of the group. */
  private def insertCampaigns(campaigns: Seq[Campaign])(session: DBSession): Long =
    given DBSession = session
    val inserted = sql"""INSERT INTO campaigns (campaign_id, name, starts_at, ends_at, created_at)
                         VALUES (?, ?, ?, ?, ?)
                         ON CONFLICT (campaign_id) DO NOTHING"""
      .batch(campaigns.map(c => Seq(c.campaignId, c.name, c.startsAt, c.endsAt, c.createdAt))*)
      .apply[Seq]()
    sql"""INSERT INTO campaign_devices (campaign_id, device_id) VALUES (?, ?)
          ON CONFLICT DO NOTHING"""
      .batch(campaigns.flatMap(c => c.deviceIds.toSeq.map(d => Seq(c.campaignId, d)))*)
      .apply()
    inserted.sum.toLong

  private def insertReadings(readings: Seq[Reading])(session: DBSession): Long =
    given DBSession = session
    sql"""INSERT INTO readings (device_id, recorded_at, metric, value, unit)
          VALUES (?, ?, ?, ?, ?)
          ON CONFLICT (device_id, recorded_at, metric) DO NOTHING"""
      .batch(readings.map(r => Seq(r.deviceId, r.recordedAt, r.metric, r.value, r.unit))*)
      .apply[Seq]()
      .sum
      .toLong
