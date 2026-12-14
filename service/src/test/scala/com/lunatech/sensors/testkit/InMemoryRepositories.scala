package com.lunatech.sensors.testkit

import com.lunatech.sensors.domain.*
import com.lunatech.sensors.storage.*
import org.apache.pekko.Done

import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.concurrent.TrieMap
import scala.concurrent.Future

/** Repositories in memory, for unit tests. `failWrites` makes each write fail. */
final class InMemoryRepositories:

  val failWrites = AtomicBoolean(false)

  val devicesById = TrieMap.empty[UUID, Device]
  val campaignsById = TrieMap.empty[UUID, Campaign]
  val readingsByKey = TrieMap.empty[(UUID, java.time.Instant, String), Reading]

  private def write(action: => Unit): Future[Done] =
    if failWrites.get then Future.failed(IllegalStateException("the store is down"))
    else
      action
      Future.successful(Done)

  val repositories: Repositories = Repositories(
    devices = new DeviceRepository:
      def find(deviceId: UUID) = Future.successful(devicesById.get(deviceId))
      def upsert(device: Device) = write(devicesById.update(device.deviceId, device))
    ,
    campaigns = new CampaignRepository:
      def find(campaignId: UUID) = Future.successful(campaignsById.get(campaignId))
      def insert(campaign: Campaign) = write(campaignsById.update(campaign.campaignId, campaign))
      def findByDevice(deviceId: UUID) = Future.successful(
        campaignsById.values.toSeq
          .filter(_.deviceIds.contains(deviceId))
          .sortBy(c => (c.startsAt, c.campaignId.toString))
          .map(c => CampaignSummary(c.campaignId, c.name, c.startsAt, c.endsAt))
      )
    ,
    readings = new ReadingRepository:
      def insert(deviceId: UUID, readings: Seq[Reading]) =
        write(readings.foreach(r => readingsByKey.update((r.deviceId, r.recordedAt, r.metric), r)))
      def findByDevice(deviceId: UUID, query: ReadingsQuery) = Future.successful(Seq.empty)
      def findByCampaign(campaignId: UUID, query: ReadingsQuery) = Future.successful(Seq.empty)
  )
