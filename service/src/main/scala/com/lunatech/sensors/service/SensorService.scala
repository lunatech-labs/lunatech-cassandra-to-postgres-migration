package com.lunatech.sensors.service

import com.datastax.oss.driver.api.core.cql.{BatchStatement, DefaultBatchType, Row}
import com.datastax.oss.driver.api.core.data.UdtValue
import com.datastax.oss.driver.api.core.`type`.UserDefinedType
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
    Validation.device(input) match
      case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
      case Right(valid)  =>
        for
          existing <- getDevice(deviceId)
          timestamp = now()
          device = Device(
            deviceId,
            valid.name,
            valid.model,
            valid.location,
            valid.tags,
            valid.attributes,
            createdAt = existing.fold(timestamp)(_.createdAt),
            updatedAt = timestamp
          )
          statement <- insertDevice
          locationType = statement.getVariableDefinitions.get("location").getType
          _ <- session.executeWrite(
            statement.bind(
              device.deviceId,
              device.name,
              device.model,
              device.location.map(toUdt(locationType.asInstanceOf[UserDefinedType], _)).orNull,
              device.tags.asJava,
              device.attributes.asJava,
              device.createdAt,
              device.updatedAt
            )
          )
        yield Right(device)

  def getDevice(deviceId: UUID): Future[Option[Device]] =
    selectDevice
      .flatMap(statement => session.selectOne(statement.bind(deviceId)))
      .map(_.map(toDevice))

  // Campaigns

  /** Creates the campaign. A retry with the same body gives the stored campaign. */
  def putCampaign(campaignId: UUID, input: CampaignInput): Future[Either[ServiceError, Campaign]] =
    Validation.campaign(input) match
      case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
      case Right(valid)  =>
        getCampaign(campaignId).flatMap {
          case Some(existing) if valid.sameAs(existing) => Future.successful(Right(existing))
          case Some(_)                                  =>
            Future.successful(
              Left(ServiceError.Conflict(s"campaign $campaignId exists with a different body"))
            )
          case None =>
            Validation.campaignStart(valid, now()) match
              case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
              case Right(_)      => createCampaign(campaignId, valid)
        }

  private def createCampaign(
      campaignId: UUID,
      input: CampaignInput
  ): Future[Either[ServiceError, Campaign]] =
    unknownDevices(input.deviceIds).flatMap { unknown =>
      if unknown.nonEmpty then Future.successful(Left(ServiceError.UnknownDevices(unknown)))
      else
        val campaign = Campaign(
          campaignId,
          input.name,
          input.startsAt,
          input.endsAt,
          input.deviceIds,
          createdAt = now()
        )
        // A logged batch writes the campaign and its query rows, so that they cannot diverge.
        // Two concurrent creates with different bodies are not detected: the last write wins.
        for
          campaignStatement <- insertCampaign
          byDeviceStatement <- insertCampaignByDevice
          byDeviceRows = campaign.deviceIds.toSeq.map { deviceId =>
            byDeviceStatement.bind(
              deviceId,
              campaign.startsAt,
              campaign.campaignId,
              campaign.name,
              campaign.endsAt
            )
          }
          campaignRow = campaignStatement.bind(
            campaign.campaignId,
            campaign.name,
            campaign.startsAt,
            campaign.endsAt,
            campaign.deviceIds.asJava,
            campaign.createdAt
          )
          _ <- session.executeWriteBatch(
            BatchStatement.newInstance(DefaultBatchType.LOGGED, (campaignRow +: byDeviceRows)*)
          )
        yield Right(campaign)
    }

  def getCampaign(campaignId: UUID): Future[Option[Campaign]] =
    selectCampaign
      .flatMap(statement => session.selectOne(statement.bind(campaignId)))
      .map(_.map(toCampaign))

  /** The campaigns of the device, ordered by `startsAt`, then `campaignId`. */
  def deviceCampaigns(deviceId: UUID): Future[Either[ServiceError, Seq[CampaignSummary]]] =
    whenDeviceExists(deviceId)(campaignsByDevice(deviceId))

  private def campaignsByDevice(deviceId: UUID): Future[Seq[CampaignSummary]] =
    selectCampaignsByDevice
      .flatMap(statement => session.selectAll(statement.bind(deviceId)))
      .map(_.map(toCampaignSummary))

  private def unknownDevices(deviceIds: Set[UUID]): Future[Set[UUID]] =
    Future
      .traverse(deviceIds.toSeq)(id => getDevice(id).map(device => Option.when(device.isEmpty)(id)))
      .map(_.flatten.toSet)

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
            campaigns <- campaignsByDevice(deviceId)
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
              val campaignRows = campaigns
                .filter(_.covers(reading.recordedAt))
                .map { campaign =>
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
    whenDeviceExists(deviceId) {
      selectReadingsByDevice
        .flatMap { statement =>
          session.selectAll(
            statement.bind(deviceId, query.from, query.to, Integer.valueOf(query.limit))
          )
        }
        .map(_.map(toReading))
    }

  /** Readings of the member devices inside the campaign window, intersected with `[from, to)`.
    * Ordered by `recordedAt` descending, then `deviceId`, then `metric`.
    */
  def campaignReadings(
      campaignId: UUID,
      query: ReadingsQuery
  ): Future[Either[ServiceError, Seq[Reading]]] =
    getCampaign(campaignId).flatMap {
      case None =>
        Future.successful(Left(ServiceError.NotFound(s"campaign $campaignId does not exist")))
      case Some(campaign) =>
        val from = later(query.from, campaign.startsAt)
        val to = earlier(query.to, campaign.endsAt)
        if !from.isBefore(to) then Future.successful(Right(Seq.empty))
        else
          selectReadingsByCampaign
            .flatMap { statement =>
              session.selectAll(statement.bind(campaignId, from, to, Integer.valueOf(query.limit)))
            }
            .map(rows => Right(rows.map(toReading)))
    }

  private def whenDeviceExists[A](deviceId: UUID)(
      action: => Future[A]
  ): Future[Either[ServiceError, A]] =
    getDevice(deviceId).flatMap {
      case None =>
        Future.successful(Left(ServiceError.NotFound(s"device $deviceId does not exist")))
      case Some(_) => action.map(Right(_))
    }

  // Prepared statements. The driver config sets the consistency level to LOCAL_QUORUM.

  private lazy val insertDevice = session.prepare(
    "INSERT INTO devices (device_id, name, model, location, tags, attributes, created_at, updated_at) " +
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
  )
  private lazy val selectDevice = session.prepare(
    "SELECT device_id, name, model, location, tags, attributes, created_at, updated_at " +
      "FROM devices WHERE device_id = ?"
  )
  private lazy val insertCampaign = session.prepare(
    "INSERT INTO campaigns (campaign_id, name, starts_at, ends_at, device_ids, created_at) " +
      "VALUES (?, ?, ?, ?, ?, ?)"
  )
  private lazy val selectCampaign = session.prepare(
    "SELECT campaign_id, name, starts_at, ends_at, device_ids, created_at " +
      "FROM campaigns WHERE campaign_id = ?"
  )
  private lazy val insertCampaignByDevice = session.prepare(
    "INSERT INTO campaigns_by_device (device_id, starts_at, campaign_id, name, ends_at) " +
      "VALUES (?, ?, ?, ?, ?)"
  )
  private lazy val selectCampaignsByDevice = session.prepare(
    "SELECT campaign_id, name, starts_at, ends_at FROM campaigns_by_device WHERE device_id = ?"
  )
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

object SensorService:

  private val WriteParallelism = 16

  private def later(a: Instant, b: Instant): Instant = if a.isAfter(b) then a else b
  private def earlier(a: Instant, b: Instant): Instant = if a.isBefore(b) then a else b

  private def toUdt(udt: UserDefinedType, location: GeoLocation): UdtValue =
    val value = udt
      .newValue()
      .setDouble("latitude", location.latitude)
      .setDouble("longitude", location.longitude)
    location.altitudeM.fold(value.setToNull("altitude_m"))(value.setDouble("altitude_m", _))

  private def toDevice(row: Row): Device =
    Device(
      deviceId = row.getUuid("device_id"),
      name = row.getString("name"),
      model = row.getString("model"),
      location = Option(row.getUdtValue("location")).map { udt =>
        GeoLocation(
          udt.getDouble("latitude"),
          udt.getDouble("longitude"),
          Option.unless(udt.isNull("altitude_m"))(udt.getDouble("altitude_m"))
        )
      },
      tags = row.getSet("tags", classOf[String]).asScala.toSet,
      attributes = row.getMap("attributes", classOf[String], classOf[String]).asScala.toMap,
      createdAt = row.getInstant("created_at"),
      updatedAt = row.getInstant("updated_at")
    )

  private def toCampaign(row: Row): Campaign =
    Campaign(
      campaignId = row.getUuid("campaign_id"),
      name = row.getString("name"),
      startsAt = row.getInstant("starts_at"),
      endsAt = row.getInstant("ends_at"),
      deviceIds = row.getSet("device_ids", classOf[UUID]).asScala.toSet,
      createdAt = row.getInstant("created_at")
    )

  private def toCampaignSummary(row: Row): CampaignSummary =
    CampaignSummary(
      campaignId = row.getUuid("campaign_id"),
      name = row.getString("name"),
      startsAt = row.getInstant("starts_at"),
      endsAt = row.getInstant("ends_at")
    )

  private def toReading(row: Row): Reading =
    Reading(
      deviceId = row.getUuid("device_id"),
      metric = row.getString("metric"),
      recordedAt = row.getInstant("recorded_at"),
      value = row.getDouble("value"),
      unit = row.getString("unit")
    )
