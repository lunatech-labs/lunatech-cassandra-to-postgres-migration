package com.lunatech.sensors.storage.cassandra

import com.datastax.oss.driver.api.core.cql.{BatchStatement, DefaultBatchType, Row}
import com.lunatech.sensors.domain.Campaign
import com.lunatech.sensors.storage.CampaignRepository
import org.apache.pekko.Done
import org.apache.pekko.stream.connectors.cassandra.scaladsl.CassandraSession

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*

/** Campaigns live in two tables: `campaigns` by id, and the query table `campaigns_by_device`. */
final class CassandraCampaignRepository(session: CassandraSession)(using ExecutionContext)
    extends CampaignRepository:
  import CassandraCampaignRepository.*

  private lazy val insertCampaign = session.prepare(
    "INSERT INTO campaigns (campaign_id, name, starts_at, ends_at, device_ids) VALUES (?, ?, ?, ?, ?)"
  )
  private lazy val selectCampaign = session.prepare(
    "SELECT campaign_id, name, starts_at, ends_at, device_ids FROM campaigns WHERE campaign_id = ?"
  )
  private lazy val insertCampaignByDevice = session.prepare(
    "INSERT INTO campaigns_by_device (device_id, starts_at, campaign_id, ends_at) VALUES (?, ?, ?, ?)"
  )

  def find(campaignId: UUID): Future[Option[Campaign]] =
    selectCampaign.flatMap(s => session.selectOne(s.bind(campaignId))).map(_.map(toCampaign))

  /** A logged batch writes the campaign and its query rows, so that they cannot diverge. */
  def insert(campaign: Campaign): Future[Done] =
    for
      campaignStatement <- insertCampaign
      byDeviceStatement <- insertCampaignByDevice
      byDeviceRows = campaign.deviceIds.toSeq.map { deviceId =>
        byDeviceStatement.bind(deviceId, campaign.startsAt, campaign.campaignId, campaign.endsAt)
      }
      campaignRow = campaignStatement.bind(
        campaign.campaignId,
        campaign.name,
        campaign.startsAt,
        campaign.endsAt,
        campaign.deviceIds.asJava
      )
      done <- session.executeWriteBatch(
        BatchStatement.newInstance(DefaultBatchType.LOGGED, (campaignRow +: byDeviceRows)*)
      )
    yield done

object CassandraCampaignRepository:

  private[sensors] def toCampaign(row: Row): Campaign =
    Campaign(
      campaignId = row.getUuid("campaign_id"),
      name = row.getString("name"),
      startsAt = row.getInstant("starts_at"),
      endsAt = row.getInstant("ends_at"),
      deviceIds = row.getSet("device_ids", classOf[UUID]).asScala.toSet
    )
