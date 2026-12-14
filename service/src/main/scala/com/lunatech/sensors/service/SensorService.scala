package com.lunatech.sensors.service

import com.lunatech.sensors.domain.*
import com.lunatech.sensors.storage.Repositories

import java.time.temporal.ChronoUnit
import java.time.{Clock, Duration, Instant}
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

final case class ServiceSettings(readingsRetention: Duration)

/** The business rules of the sensors service. The repositories hide the storage. */
final class SensorService(repositories: Repositories, settings: ServiceSettings, clock: Clock)(using
    ExecutionContext
):
  import SensorService.*

  private val devices = repositories.devices
  private val campaigns = repositories.campaigns
  private val readings = repositories.readings

  def now(): Instant = clock.instant().truncatedTo(ChronoUnit.MILLIS)

  // Devices

  def putDevice(deviceId: UUID, input: DeviceInput): Future[Either[ServiceError, Device]] =
    Validation.device(input) match
      case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
      case Right(valid)  =>
        for
          existing <- devices.find(deviceId)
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
          _ <- devices.upsert(device)
        yield Right(device)

  def getDevice(deviceId: UUID): Future[Option[Device]] = devices.find(deviceId)

  // Campaigns

  /** Creates the campaign. A retry with the same body gives the stored campaign. */
  def putCampaign(campaignId: UUID, input: CampaignInput): Future[Either[ServiceError, Campaign]] =
    Validation.campaign(input) match
      case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
      case Right(valid)  =>
        campaigns.find(campaignId).flatMap {
          case Some(existing) if valid.sameAs(existing) =>
            // A retry writes the campaign again. If a write to one store failed before, the
            // retry completes it. The write is idempotent.
            campaigns.insert(existing).map(_ => Right(existing))
          case Some(_) =>
            Future.successful(
              Left(ServiceError.Conflict(s"campaign $campaignId exists with a different body"))
            )
          case None =>
            Validation.campaignStart(valid, now()) match
              case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
              case Right(_)      => createCampaign(campaignId, valid)
        }

  // Two concurrent creates with different bodies are not detected: the last write wins.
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
        campaigns.insert(campaign).map(_ => Right(campaign))
    }

  def getCampaign(campaignId: UUID): Future[Option[Campaign]] = campaigns.find(campaignId)

  /** The campaigns of the device, ordered by `startsAt`, then `campaignId`. */
  def deviceCampaigns(deviceId: UUID): Future[Either[ServiceError, Seq[CampaignSummary]]] =
    whenDeviceExists(deviceId)(campaigns.findByDevice(deviceId))

  private def unknownDevices(deviceIds: Set[UUID]): Future[Set[UUID]] =
    Future
      .traverse(deviceIds.toSeq)(id =>
        devices.find(id).map(device => Option.when(device.isEmpty)(id))
      )
      .map(_.flatten.toSet)

  // Readings

  def addReadings(deviceId: UUID, inputs: Seq[ReadingInput]): Future[Either[ServiceError, Int]] =
    Validation.readings(inputs, now(), settings.readingsRetention) match
      case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
      case Right(valid)  =>
        whenDeviceExists(deviceId) {
          val batch = valid.map(_.forDevice(deviceId))
          readings.insert(deviceId, batch).map(_ => batch.size)
        }

  /** Readings in `[from, to)`, ordered by `recordedAt` descending, then `metric`. */
  def deviceReadings(
      deviceId: UUID,
      query: ReadingsQuery
  ): Future[Either[ServiceError, Seq[Reading]]] =
    whenDeviceExists(deviceId)(readings.findByDevice(deviceId, query))

  /** Readings of the member devices inside the campaign window, intersected with `[from, to)`.
    * Ordered by `recordedAt` descending, then `deviceId`, then `metric`.
    */
  def campaignReadings(
      campaignId: UUID,
      query: ReadingsQuery
  ): Future[Either[ServiceError, Seq[Reading]]] =
    campaigns.find(campaignId).flatMap {
      case None =>
        Future.successful(Left(ServiceError.NotFound(s"campaign $campaignId does not exist")))
      case Some(campaign) =>
        val from = later(query.from, campaign.startsAt)
        val to = earlier(query.to, campaign.endsAt)
        if !from.isBefore(to) then Future.successful(Right(Seq.empty))
        else readings.findByCampaign(campaignId, query.copy(from = from, to = to)).map(Right(_))
    }

  private def whenDeviceExists[A](deviceId: UUID)(
      action: => Future[A]
  ): Future[Either[ServiceError, A]] =
    devices.find(deviceId).flatMap {
      case None =>
        Future.successful(Left(ServiceError.NotFound(s"device $deviceId does not exist")))
      case Some(_) => action.map(Right(_))
    }

object SensorService:
  private def later(a: Instant, b: Instant): Instant = if a.isAfter(b) then a else b
  private def earlier(a: Instant, b: Instant): Instant = if a.isBefore(b) then a else b
