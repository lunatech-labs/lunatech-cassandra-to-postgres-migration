package com.lunatech.sensors.service

import com.datastax.oss.driver.api.core.`type`.UserDefinedType
import com.datastax.oss.driver.api.core.cql.{
  BatchStatement,
  DefaultBatchType,
  PreparedStatement,
  Row
}
import com.lunatech.sensors.domain.*
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.stream.connectors.cassandra.scaladsl.CassandraSession
import org.apache.pekko.stream.scaladsl.{Sink, Source}

import java.time.temporal.ChronoUnit
import java.time.{Clock, Duration, Instant}
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*

final case class ServiceSettings(readingsRetention: Duration)

/** The business rules of the sensors service, on top of the Cassandra tables.
  *
  * Each table serves one query. The service keeps the query tables in sync on each write.
  */
final class SensorService(session: CassandraSession, settings: ServiceSettings, clock: Clock)(using
    system: ActorSystem[?]
):
  import SensorService.*

  private given ExecutionContext = system.executionContext

  def now(): Instant = clock.instant().truncatedTo(ChronoUnit.MILLIS)

  // Devices

  def putDevice(deviceId: UUID, input: DeviceInput): Future[Either[ServiceError, Device]] =
    val device = input.toDevice(deviceId)
    insertDevice
      .flatMap { statement =>
        val locationType =
          statement.getVariableDefinitions.get("location").getType.asInstanceOf[UserDefinedType]
        val location = device.location.map { l =>
          locationType
            .newValue()
            .setDouble("latitude", l.latitude)
            .setDouble("longitude", l.longitude)
        }
        session.executeWrite(
          statement.bind(device.deviceId, device.name, location.orNull, device.tags.asJava)
        )
      }
      .map(_ => Right(device))

  // Campaigns

  /** Creates the campaign. A retry with the same body gives the stored campaign. */
  def putCampaign(campaignId: UUID, input: CampaignInput): Future[Either[ServiceError, Campaign]] =
    Validation.campaign(input) match
      case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
      case Right(valid)  =>
        findCampaign(campaignId).flatMap {
          case Some(existing) if valid.sameAs(existing) => Future.successful(Right(existing))
          case Some(_)                                  =>
            Future.successful(
              Left(ServiceError.Conflict(s"campaign $campaignId has a different body"))
            )
          case None =>
            Validation.campaignStart(valid, now()) match
              case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
              case Right(_)      => createCampaign(valid.toCampaign(campaignId))
        }

  // Two concurrent creates with different bodies are not detected: the last write wins.
  private def createCampaign(campaign: Campaign): Future[Either[ServiceError, Campaign]] =
    Future
      .traverse(campaign.deviceIds.toSeq)(id => deviceExists(id).map(Option.unless(_)(id)))
      .flatMap { unknown =>
        if unknown.flatten.nonEmpty then
          Future.successful(
            Left(
              ServiceError.ValidationFailed(s"unknown devices: ${unknown.flatten.mkString(", ")}")
            )
          )
        else
          // A logged batch writes the campaign and its query rows, so that they cannot diverge.
          for
            campaignStatement <- insertCampaign
            byDeviceStatement <- insertCampaignByDevice
            byDeviceRows = campaign.deviceIds.toSeq.map { deviceId =>
              byDeviceStatement.bind(
                deviceId,
                campaign.startsAt,
                campaign.campaignId,
                campaign.endsAt
              )
            }
            campaignRow = campaignStatement.bind(
              campaign.campaignId,
              campaign.name,
              campaign.startsAt,
              campaign.endsAt,
              campaign.deviceIds.asJava
            )
            _ <- session.executeWriteBatch(
              BatchStatement.newInstance(DefaultBatchType.LOGGED, (campaignRow +: byDeviceRows)*)
            )
          yield Right(campaign)
      }

  private def findCampaign(campaignId: UUID): Future[Option[Campaign]] =
    selectCampaign
      .flatMap(statement => session.selectOne(statement.bind(campaignId)))
      .map(_.map(toCampaign))

  // Readings

  /** Writes a batch of readings. Each reading goes to `readings_by_device` and to
    * `readings_by_campaign` for each campaign whose window contains `recordedAt`.
    */
  def addReadings(deviceId: UUID, inputs: Seq[ReadingInput]): Future[Either[ServiceError, Int]] =
    val writeTime = now()
    Validation.readings(inputs, writeTime, settings.readingsRetention) match
      case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
      case Right(valid)  =>
        whenDeviceExists(deviceId) {
          val readings = valid.map(_.forDevice(deviceId))
          for
            windows <- selectCampaignWindows.flatMap(s => session.selectAll(s.bind(deviceId)))
            byDevice <- insertReadingByDevice
            byCampaign <- insertReadingByCampaign
            statements = readings.flatMap { reading =>
              val ttl = Integer.valueOf(ttlSeconds(reading, writeTime))
              val value = java.lang.Double.valueOf(reading.value)
              val deviceRow =
                byDevice.bind(reading.deviceId, reading.recordedAt, reading.metric, value, ttl)
              val campaignRows =
                windows.map(toWindow).filter(_.covers(reading.recordedAt)).map { w =>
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
            _ <- Source(statements)
              .mapAsyncUnordered(WriteParallelism)(session.executeWrite)
              .runWith(Sink.ignore)
          yield readings.size
        }

  /** The TTL follows the age of the reading, not its write time. A reading that is 10 minutes old
    * when it arrives expires 10 minutes before the retention ends.
    */
  private def ttlSeconds(reading: Reading, writeTime: Instant): Int =
    val remaining =
      settings.readingsRetention.minus(Duration.between(reading.recordedAt, writeTime))
    // TTL 0 means "never expire" in Cassandra, so keep at least 1 second.
    math.max(1L, math.ceil(remaining.toMillis / 1000.0).toLong).toInt

  /** Readings in `[from, to)`, ordered by `recordedAt` descending, then `metric`. */
  def deviceReadings(
      deviceId: UUID,
      query: ReadingsQuery
  ): Future[Either[ServiceError, Seq[Reading]]] =
    whenDeviceExists(deviceId)(select(selectReadingsByDevice, deviceId, query.from, query.to))

  /** Readings of the member devices inside the campaign window, intersected with `[from, to)`.
    * Ordered by `recordedAt` descending, then `deviceId`, then `metric`.
    */
  def campaignReadings(
      campaignId: UUID,
      query: ReadingsQuery
  ): Future[Either[ServiceError, Seq[Reading]]] =
    findCampaign(campaignId).flatMap {
      case None =>
        Future.successful(Left(ServiceError.NotFound(s"campaign $campaignId does not exist")))
      case Some(campaign) =>
        val from = if query.from.isAfter(campaign.startsAt) then query.from else campaign.startsAt
        val to = if query.to.isBefore(campaign.endsAt) then query.to else campaign.endsAt
        if !from.isBefore(to) then Future.successful(Right(Seq.empty))
        else select(selectReadingsByCampaign, campaignId, from, to).map(Right(_))
    }

  private def select(
      statement: Future[PreparedStatement],
      key: UUID,
      from: Instant,
      to: Instant
  ): Future[Seq[Reading]] =
    statement
      .flatMap(s =>
        session.selectAll(s.bind(key, from, to, Integer.valueOf(ReadingsQuery.MaxRows)))
      )
      .map(_.map(toReading))

  private def deviceExists(deviceId: UUID): Future[Boolean] =
    selectDevice.flatMap(s => session.selectOne(s.bind(deviceId))).map(_.isDefined)

  private def whenDeviceExists[A](
      deviceId: UUID
  )(action: => Future[A]): Future[Either[ServiceError, A]] =
    deviceExists(deviceId).flatMap {
      case false =>
        Future.successful(Left(ServiceError.NotFound(s"device $deviceId does not exist")))
      case true => action.map(Right(_))
    }

  // Prepared statements. The driver config sets the consistency level to LOCAL_QUORUM.

  private lazy val insertDevice = session.prepare(
    "INSERT INTO devices (device_id, name, location, tags) VALUES (?, ?, ?, ?)"
  )
  private lazy val selectDevice =
    session.prepare("SELECT device_id FROM devices WHERE device_id = ?")
  private lazy val insertCampaign = session.prepare(
    "INSERT INTO campaigns (campaign_id, name, starts_at, ends_at, device_ids) VALUES (?, ?, ?, ?, ?)"
  )
  private lazy val selectCampaign = session.prepare(
    "SELECT campaign_id, name, starts_at, ends_at, device_ids FROM campaigns WHERE campaign_id = ?"
  )
  private lazy val insertCampaignByDevice = session.prepare(
    "INSERT INTO campaigns_by_device (device_id, starts_at, campaign_id, ends_at) VALUES (?, ?, ?, ?)"
  )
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

object SensorService:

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

  private def toCampaign(row: Row): Campaign =
    Campaign(
      campaignId = row.getUuid("campaign_id"),
      name = row.getString("name"),
      startsAt = row.getInstant("starts_at"),
      endsAt = row.getInstant("ends_at"),
      deviceIds = row.getSet("device_ids", classOf[UUID]).asScala.toSet
    )

  private def toReading(row: Row): Reading =
    Reading(
      deviceId = row.getUuid("device_id"),
      metric = row.getString("metric"),
      recordedAt = row.getInstant("recorded_at"),
      value = row.getDouble("value")
    )
