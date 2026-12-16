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
  private val devices = repositories.devices
  private val campaigns = repositories.campaigns
  private val readings = repositories.readings

  def now(): Instant = clock.instant().truncatedTo(ChronoUnit.MILLIS)

  def putDevice(deviceId: UUID, input: DeviceInput): Future[Either[ServiceError, Device]] =
    val device = input.toDevice(deviceId)
    devices.upsert(device).map(_ => Right(device))

  /** Creates the campaign. A retry with the same body gives the stored campaign. */
  def putCampaign(campaignId: UUID, input: CampaignInput): Future[Either[ServiceError, Campaign]] =
    Validation.campaign(input) match
      case Left(message) => Future.successful(Left(ServiceError.ValidationFailed(message)))
      case Right(valid)  =>
        campaigns.find(campaignId).flatMap {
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
      .traverse(campaign.deviceIds.toSeq)(id =>
        devices.find(id).map(d => Option.when(d.isEmpty)(id))
      )
      .flatMap { unknown =>
        if unknown.flatten.nonEmpty then
          Future.successful(
            Left(
              ServiceError.ValidationFailed(s"unknown devices: ${unknown.flatten.mkString(", ")}")
            )
          )
        else campaigns.insert(campaign).map(_ => Right(campaign))
      }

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
        val from = if query.from.isAfter(campaign.startsAt) then query.from else campaign.startsAt
        val to = if query.to.isBefore(campaign.endsAt) then query.to else campaign.endsAt
        if !from.isBefore(to) then Future.successful(Right(Seq.empty))
        else readings.findByCampaign(campaignId, ReadingsQuery(from, to)).map(Right(_))
    }

  private def whenDeviceExists[A](
      deviceId: UUID
  )(action: => Future[A]): Future[Either[ServiceError, A]] =
    devices.find(deviceId).flatMap {
      case None =>
        Future.successful(Left(ServiceError.NotFound(s"device $deviceId does not exist")))
      case Some(_) => action.map(Right(_))
    }
