package com.lunatech.sensors.storage.cassandra

import com.datastax.oss.driver.api.core.cql.{BatchStatement, DefaultBatchType, Row}
import com.lunatech.sensors.domain.{Campaign, CampaignSummary}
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
    "INSERT INTO campaigns (campaign_id, name, starts_at, ends_at, device_ids, created_at) " +
      "VALUES (?, ?, ?, ?, ?, ?)"
  )
  private lazy val selectCampaign = session.prepare(
    "SELECT campaign_id, name, starts_at, ends_at, device_ids, created_at " +
      "FROM campaigns WHERE campaign_id = ?"
  )
  private lazy val insertCampaignByDevice = session.prepare(
    "INSERT INTO campaigns_by_device (device_id, starts_at, campaign_id, name, ends_at) " +
      "VALUES (?, ?, ?, ?, ?)"
  )
  private lazy val selectCampaignsByDevice = session.prepare(
    "SELECT campaign_id, name, starts_at, ends_at FROM campaigns_by_device WHERE device_id = ?"
  )

  def find(campaignId: UUID): Future[Option[Campaign]] =
    selectCampaign
      .flatMap(statement => session.selectOne(statement.bind(campaignId)))
      .map(_.map(toCampaign))

  /** A logged batch writes the campaign and its query rows, so that they cannot diverge. */
  def insert(campaign: Campaign): Future[Done] =
    for
      campaignStatement <- insertCampaign
      byDeviceStatement <- insertCampaignByDevice
      byDeviceRows = campaign.deviceIds.toSeq.map { deviceId =>
        byDeviceStatement.bind(
          deviceId,
          campaign.startsAt,
          campaign.campaignId,
          campaign.name,
          campaign.endsAt
        )
      }
      campaignRow = campaignStatement.bind(
        campaign.campaignId,
        campaign.name,
        campaign.startsAt,
        campaign.endsAt,
        campaign.deviceIds.asJava,
        campaign.createdAt
      )
      done <- session.executeWriteBatch(
        BatchStatement.newInstance(DefaultBatchType.LOGGED, (campaignRow +: byDeviceRows)*)
      )
    yield done

  def findByDevice(deviceId: UUID): Future[Seq[CampaignSummary]] =
    selectCampaignsByDevice
      .flatMap(statement => session.selectAll(statement.bind(deviceId)))
      .map(_.map(toCampaignSummary))

object CassandraCampaignRepository:

  private[sensors] def toCampaign(row: Row): Campaign =
    Campaign(
      campaignId = row.getUuid("campaign_id"),
      name = row.getString("name"),
      startsAt = row.getInstant("starts_at"),
      endsAt = row.getInstant("ends_at"),
      deviceIds = row.getSet("device_ids", classOf[UUID]).asScala.toSet,
      createdAt = row.getInstant("created_at")
    )

  private def toCampaignSummary(row: Row): CampaignSummary =
    CampaignSummary(
      campaignId = row.getUuid("campaign_id"),
      name = row.getString("name"),
      startsAt = row.getInstant("starts_at"),
      endsAt = row.getInstant("ends_at")
    )
