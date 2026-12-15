package com.lunatech.sensors.storage

import com.lunatech.sensors.domain.*
import org.apache.pekko.Done

import java.util.UUID
import scala.concurrent.Future

/** The storage refuses the request for now. The API gives 503, and the client retries later. */
final class StorageUnavailableException(message: String) extends RuntimeException(message)

/** Repositories for the write freeze of the cutover. Reads go to the wrapped store. Each write
  * fails, so that the store does not change while the data is copied to Postgres.
  *
  * The clients keep their writes and send them again after the cutover. In the production
  * migration, Kafka kept the messages while the writers stopped.
  */
object ReadOnlyRepositories:

  private def refused: Future[Done] =
    Future.failed(StorageUnavailableException("the service is read-only during a migration"))

  def apply(store: Repositories): Repositories =
    Repositories(
      devices = new DeviceRepository:
        def find(deviceId: UUID): Future[Option[Device]] = store.devices.find(deviceId)
        def upsert(device: Device): Future[Done] = refused
      ,
      campaigns = new CampaignRepository:
        def find(campaignId: UUID): Future[Option[Campaign]] = store.campaigns.find(campaignId)
        def insert(campaign: Campaign): Future[Done] = refused
        def findByDevice(deviceId: UUID): Future[Seq[CampaignSummary]] =
          store.campaigns.findByDevice(deviceId)
      ,
      readings = new ReadingRepository:
        def insert(deviceId: UUID, readings: Seq[Reading]): Future[Done] = refused
        def findByDevice(deviceId: UUID, query: ReadingsQuery): Future[Seq[Reading]] =
          store.readings.findByDevice(deviceId, query)
        def findByCampaign(campaignId: UUID, query: ReadingsQuery): Future[Seq[Reading]] =
          store.readings.findByCampaign(campaignId, query)
    )
