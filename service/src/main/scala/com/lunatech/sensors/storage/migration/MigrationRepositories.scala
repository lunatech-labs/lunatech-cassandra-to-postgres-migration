package com.lunatech.sensors.storage.migration

import com.lunatech.sensors.domain.*
import com.lunatech.sensors.storage.*
import org.apache.pekko.Done
import org.slf4j.LoggerFactory

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** A write to one store failed. The API gives 503, and the client retries the request. */
final class StorageUnavailableException(message: String, cause: Throwable)
    extends RuntimeException(message, cause)

/** The repositories of one store, with a name for the logs. */
final case class Store(name: String, repositories: Repositories)

/** Repositories for the migration. They write to each store of the write mode, one after the other,
  * and read from the store of the read-from mode.
  *
  * The writes are not atomic across the stores. If a write fails, the request fails, and the client
  * retries it. This is safe because each write is idempotent: a device write is an upsert, a
  * reading has a natural key, and a campaign retry with the same body writes the same rows again.
  */
object MigrationRepositories:

  def apply(mode: StorageMode, writeTo: Seq[Store], readFrom: Store)(using
      ExecutionContext
  ): Repositories =
    val writes = SequentialWrites(mode, writeTo)
    val reads = readFrom.repositories
    Repositories(
      devices = MigrationDeviceRepository(writes, reads.devices),
      campaigns = MigrationCampaignRepository(writes, reads.campaigns),
      readings = MigrationReadingRepository(writes, reads.readings)
    )

/** Writes to each store in order. The first failure stops the sequence. */
private final class SequentialWrites(mode: StorageMode, stores: Seq[Store])(using
    ExecutionContext
):
  private val log = LoggerFactory.getLogger(classOf[MigrationRepositories.type])

  def apply(entity: String)(write: Repositories => Future[Done]): Future[Done] =
    stores.foldLeft(Future.successful[Done](Done)) { (previous, store) =>
      previous.flatMap { _ =>
        write(store.repositories).recoverWith { case NonFatal(e) =>
          log.error(s"Write of $entity to ${store.name} failed ($mode)", e)
          Future.failed(StorageUnavailableException(s"write of $entity to ${store.name} failed", e))
        }
      }
    }

private final class MigrationDeviceRepository(writes: SequentialWrites, reads: DeviceRepository)
    extends DeviceRepository:
  def find(deviceId: UUID): Future[Option[Device]] = reads.find(deviceId)
  def upsert(device: Device): Future[Done] =
    writes(s"device ${device.deviceId}")(_.devices.upsert(device))

private final class MigrationCampaignRepository(
    writes: SequentialWrites,
    reads: CampaignRepository
) extends CampaignRepository:
  def find(campaignId: UUID): Future[Option[Campaign]] = reads.find(campaignId)
  def insert(campaign: Campaign): Future[Done] =
    writes(s"campaign ${campaign.campaignId}")(_.campaigns.insert(campaign))
  def findByDevice(deviceId: UUID): Future[Seq[CampaignSummary]] = reads.findByDevice(deviceId)

private final class MigrationReadingRepository(writes: SequentialWrites, reads: ReadingRepository)
    extends ReadingRepository:
  def insert(deviceId: UUID, readings: Seq[Reading]): Future[Done] =
    writes(s"${readings.size} readings of device $deviceId")(_.readings.insert(deviceId, readings))
  def findByDevice(deviceId: UUID, query: ReadingsQuery): Future[Seq[Reading]] =
    reads.findByDevice(deviceId, query)
  def findByCampaign(campaignId: UUID, query: ReadingsQuery): Future[Seq[Reading]] =
    reads.findByCampaign(campaignId, query)
