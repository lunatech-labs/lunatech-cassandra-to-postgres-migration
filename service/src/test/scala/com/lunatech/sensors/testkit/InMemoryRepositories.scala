package com.lunatech.sensors.testkit

import com.lunatech.sensors.domain.*
import com.lunatech.sensors.storage.*
import org.apache.pekko.Done

import java.time.Instant
import java.util.UUID
import scala.collection.concurrent.TrieMap
import scala.concurrent.Future

/** Repositories in memory, for unit tests. */
final class InMemoryRepositories:

  val devicesById = TrieMap.empty[UUID, Device]
  val campaignsById = TrieMap.empty[UUID, Campaign]
  val readingsByKey = TrieMap.empty[(UUID, Instant, String), Reading]

  private def write(action: => Unit): Future[Done] =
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
    ,
    readings = new ReadingRepository:
      def insert(deviceId: UUID, readings: Seq[Reading]) =
        write(readings.foreach(r => readingsByKey.update((r.deviceId, r.recordedAt, r.metric), r)))
      def findByDevice(deviceId: UUID, query: ReadingsQuery) =
        Future.successful(readingsByKey.values.filter(_.deviceId == deviceId).toSeq)
      def findByCampaign(campaignId: UUID, query: ReadingsQuery) = Future.successful(Seq.empty)
  )
