package com.lunatech.sensors.backfill

import com.datastax.oss.driver.api.core.cql.{Row, SimpleStatement}
import com.lunatech.sensors.domain.{Campaign, Device}
import com.lunatech.sensors.storage.cassandra.{
  CassandraCampaignRepository,
  CassandraDeviceRepository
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

final case class BackfillResult(devices: Counts, campaigns: Counts)

/** Copies devices and campaigns from Cassandra to Postgres. Readings are not copied: they age out
  * of Cassandra while dual-write fills Postgres.
  *
  * Run it only when every service instance is in dual write mode. Then a row that is already in
  * Postgres came from dual-write, and is at least as recent as the row that the backfill reads. So
  * the inserts use `ON CONFLICT DO NOTHING`: the newest version always wins. This also makes the
  * backfill safe to run again.
  */
final class Backfill(session: CassandraSession, db: PostgresDb)(using system: ActorSystem[?]):
  import Backfill.*

  private val log = LoggerFactory.getLogger(getClass)
  private given ExecutionContext = system.executionContext

  def run(): Future[BackfillResult] =
    for
      devices <- copy("devices", SelectDevices, CassandraDeviceRepository.toDevice)(insertDevices)
      campaigns <- copy("campaigns", SelectCampaigns, CassandraCampaignRepository.toCampaign)(
        insertCampaigns
      )
    yield BackfillResult(devices, campaigns)

  private def copy[A](
      table: String,
      cql: String,
      toEntity: Row => A
  )(
      insert: Seq[A] => DBSession => Long
  ): Future[Counts] =
    log.info(s"Backfill of $table: start")
    CassandraSource(SimpleStatement.newInstance(cql).setPageSize(FetchSize))(using session)
      .map(toEntity)
      .grouped(GroupSize)
      // One group at a time: each group is one Postgres transaction.
      .mapAsync(1)(group => db.localTx(insert(group)).map(inserted => Counts(group.size, inserted)))
      .runFold(Counts(0, 0)) { (total, group) =>
        val next = total + group
        log.debug(s"Backfill of $table: ${next.read} rows read")
        next
      }
      .map { counts =>
        log.info(
          s"Backfill of $table: ${counts.read} read, ${counts.inserted} inserted, " +
            s"${counts.skipped} skipped"
        )
        counts
      }

object Backfill:

  private val FetchSize = 500
  private val GroupSize = 500

  private val SelectDevices =
    "SELECT device_id, name, model, location, tags, attributes, created_at, updated_at FROM devices"
  private val SelectCampaigns =
    "SELECT campaign_id, name, starts_at, ends_at, device_ids, created_at FROM campaigns"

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
