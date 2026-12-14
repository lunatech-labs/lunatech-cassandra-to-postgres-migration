package com.lunatech.sensors.storage

import com.lunatech.sensors.domain.*
import org.apache.pekko.Done

import java.util.UUID
import scala.concurrent.Future

/** Storage of devices. A failed `Future` means that the storage is not available. */
trait DeviceRepository:
  def find(deviceId: UUID): Future[Option[Device]]

  /** Creates or replaces the device. */
  def upsert(device: Device): Future[Done]

/** Storage of campaigns. A campaign does not change after it is created. */
trait CampaignRepository:
  def find(campaignId: UUID): Future[Option[Campaign]]

  /** Writes the campaign and its device memberships as one unit. */
  def insert(campaign: Campaign): Future[Done]

  /** The campaigns of the device, ordered by `startsAt`, then `campaignId`. */
  def findByDevice(deviceId: UUID): Future[Seq[CampaignSummary]]

/** Storage of readings. Each implementation applies the retention of readings. */
trait ReadingRepository:

  /** Writes the readings of one device. A second write of the same reading replaces it. The
    * implementation makes the readings visible to the campaign queries.
    */
  def insert(deviceId: UUID, readings: Seq[Reading]): Future[Done]

  /** Readings in `[from, to)`, ordered by `recordedAt` descending, then `metric`. */
  def findByDevice(deviceId: UUID, query: ReadingsQuery): Future[Seq[Reading]]

  /** Readings of the member devices of the campaign in `[from, to)`. The caller limits the range to
    * the campaign window. Ordered by `recordedAt` descending, then `deviceId`, then `metric`.
    */
  def findByCampaign(campaignId: UUID, query: ReadingsQuery): Future[Seq[Reading]]

final case class Repositories(
    devices: DeviceRepository,
    campaigns: CampaignRepository,
    readings: ReadingRepository
)
