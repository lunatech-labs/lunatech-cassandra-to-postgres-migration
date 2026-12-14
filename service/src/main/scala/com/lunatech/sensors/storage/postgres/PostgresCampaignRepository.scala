package com.lunatech.sensors.storage.postgres

import com.lunatech.sensors.domain.{Campaign, CampaignSummary}
import com.lunatech.sensors.storage.CampaignRepository
import com.lunatech.sensors.storage.postgres.PostgresBinders.*
import org.apache.pekko.Done
import scalikejdbc.*

import java.util.UUID
import scala.concurrent.Future

/** The join table `campaign_devices` replaces the device set and the query table of Cassandra. */
final class PostgresCampaignRepository(db: PostgresDb) extends CampaignRepository:

  def find(campaignId: UUID): Future[Option[Campaign]] =
    db.readOnly { implicit session =>
      sql"""SELECT campaign_id, name, starts_at, ends_at, created_at
            FROM campaigns WHERE campaign_id = $campaignId"""
        .map { rs =>
          val deviceIds =
            sql"SELECT device_id FROM campaign_devices WHERE campaign_id = $campaignId"
              .map(_.uuid("device_id"))
              .list
              .apply()
          Campaign(
            campaignId = rs.uuid("campaign_id"),
            name = rs.string("name"),
            startsAt = rs.instant("starts_at"),
            endsAt = rs.instant("ends_at"),
            deviceIds = deviceIds.toSet,
            createdAt = rs.instant("created_at")
          )
        }
        .single
        .apply()
    }

  /** One transaction writes the campaign and its devices. A second insert of the same campaign has
    * no effect, so a client can retry it.
    */
  def insert(campaign: Campaign): Future[Done] =
    db.localTx { implicit session =>
      sql"""INSERT INTO campaigns (campaign_id, name, starts_at, ends_at, created_at)
            VALUES (${campaign.campaignId}, ${campaign.name}, ${campaign.startsAt},
                    ${campaign.endsAt}, ${campaign.createdAt})
            ON CONFLICT (campaign_id) DO NOTHING""".update.apply()
      sql"""INSERT INTO campaign_devices (campaign_id, device_id) VALUES (?, ?)
            ON CONFLICT DO NOTHING"""
        .batch(campaign.deviceIds.toSeq.map(deviceId => Seq(campaign.campaignId, deviceId))*)
        .apply()
      Done
    }

  def findByDevice(deviceId: UUID): Future[Seq[CampaignSummary]] =
    db.readOnly { implicit session =>
      sql"""SELECT c.campaign_id, c.name, c.starts_at, c.ends_at
            FROM campaigns c
            JOIN campaign_devices cd ON cd.campaign_id = c.campaign_id
            WHERE cd.device_id = $deviceId
            ORDER BY c.starts_at, c.campaign_id"""
        .map { rs =>
          CampaignSummary(
            rs.uuid("campaign_id"),
            rs.string("name"),
            rs.instant("starts_at"),
            rs.instant("ends_at")
          )
        }
        .list
        .apply()
    }
