package com.lunatech.sensors.domain

import java.time.Instant
import java.util.UUID

final case class GeoLocation(latitude: Double, longitude: Double, altitudeM: Option[Double])

final case class Device(
    deviceId: UUID,
    name: String,
    model: String,
    location: Option[GeoLocation],
    tags: Set[String],
    attributes: Map[String, String],
    createdAt: Instant,
    updatedAt: Instant
)

final case class Campaign(
    campaignId: UUID,
    name: String,
    startsAt: Instant,
    endsAt: Instant,
    deviceIds: Set[UUID],
    createdAt: Instant
)

/** The row that `GET /devices/{deviceId}/campaigns` returns for each campaign. */
final case class CampaignSummary(
    campaignId: UUID,
    name: String,
    startsAt: Instant,
    endsAt: Instant
):
  /** The campaign window is half-open: `[startsAt, endsAt)`. */
  def covers(instant: Instant): Boolean = !instant.isBefore(startsAt) && instant.isBefore(endsAt)

final case class Reading(
    deviceId: UUID,
    metric: String,
    recordedAt: Instant,
    value: Double,
    unit: String
)

/** A time range `[from, to)` with a maximum row count. */
final case class ReadingsQuery(from: Instant, to: Instant, limit: Int)

// Request bodies. The path gives the ids.

final case class DeviceInput(
    name: String,
    model: String,
    location: Option[GeoLocation],
    tags: Set[String],
    attributes: Map[String, String]
)

final case class CampaignInput(
    name: String,
    startsAt: Instant,
    endsAt: Instant,
    deviceIds: Set[UUID]
):
  def sameAs(campaign: Campaign): Boolean =
    name == campaign.name && startsAt == campaign.startsAt && endsAt == campaign.endsAt &&
      deviceIds == campaign.deviceIds

final case class ReadingInput(metric: String, recordedAt: Instant, value: Double, unit: String):
  def forDevice(deviceId: UUID): Reading = Reading(deviceId, metric, recordedAt, value, unit)
