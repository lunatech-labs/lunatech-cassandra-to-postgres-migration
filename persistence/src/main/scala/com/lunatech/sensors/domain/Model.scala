package com.lunatech.sensors.domain

import java.time.Instant
import java.util.UUID

final case class GeoLocation(latitude: Double, longitude: Double)

final case class Device(
    deviceId: UUID,
    name: String,
    location: Option[GeoLocation],
    tags: Set[String]
)

final case class Campaign(
    campaignId: UUID,
    name: String,
    startsAt: Instant,
    endsAt: Instant,
    deviceIds: Set[UUID]
)

final case class Reading(deviceId: UUID, metric: String, recordedAt: Instant, value: Double)

/** A time range `[from, to)`. A query gives at most `ReadingsQuery.MaxRows` readings. */
final case class ReadingsQuery(from: Instant, to: Instant)

object ReadingsQuery:
  val MaxRows = 1000

// Request bodies. The path gives the ids.

final case class DeviceInput(name: String, location: Option[GeoLocation], tags: Set[String]):
  def toDevice(deviceId: UUID): Device = Device(deviceId, name, location, tags)

final case class CampaignInput(
    name: String,
    startsAt: Instant,
    endsAt: Instant,
    deviceIds: Set[UUID]
):
  def toCampaign(campaignId: UUID): Campaign =
    Campaign(campaignId, name, startsAt, endsAt, deviceIds)
  def sameAs(campaign: Campaign): Boolean = toCampaign(campaign.campaignId) == campaign

final case class ReadingInput(metric: String, recordedAt: Instant, value: Double):
  def forDevice(deviceId: UUID): Reading = Reading(deviceId, metric, recordedAt, value)
