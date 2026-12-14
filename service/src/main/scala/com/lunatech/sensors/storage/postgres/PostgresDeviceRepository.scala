package com.lunatech.sensors.storage.postgres

import com.lunatech.sensors.domain.{Device, GeoLocation}
import com.lunatech.sensors.storage.DeviceRepository
import com.lunatech.sensors.storage.postgres.PostgresBinders.*
import org.apache.pekko.Done
import scalikejdbc.*

import java.util.UUID
import scala.concurrent.Future

final class PostgresDeviceRepository(db: PostgresDb) extends DeviceRepository:
  import PostgresDeviceRepository.*

  def find(deviceId: UUID): Future[Option[Device]] =
    db.readOnly { implicit session =>
      sql"""SELECT device_id, name, model, latitude, longitude, altitude_m, tags, attributes,
                   created_at, updated_at
            FROM devices WHERE device_id = $deviceId"""
        .map(toDevice)
        .single
        .apply()
    }

  /** An upsert, like the INSERT of Cassandra. A replace keeps the original `created_at`. */
  def upsert(device: Device): Future[Done] =
    db.localTx { implicit session =>
      val location = device.location
      sql"""INSERT INTO devices (device_id, name, model, latitude, longitude, altitude_m, tags,
                                 attributes, created_at, updated_at)
            VALUES (${device.deviceId}, ${device.name}, ${device.model},
                    ${location.map(_.latitude)}, ${location.map(_.longitude)},
                    ${location.flatMap(_.altitudeM)}, ${textArray(device.tags)}, ${jsonb(
          device.attributes
        )},
                    ${device.createdAt}, ${device.updatedAt})
            ON CONFLICT (device_id) DO UPDATE SET
              name = EXCLUDED.name,
              model = EXCLUDED.model,
              latitude = EXCLUDED.latitude,
              longitude = EXCLUDED.longitude,
              altitude_m = EXCLUDED.altitude_m,
              tags = EXCLUDED.tags,
              attributes = EXCLUDED.attributes,
              updated_at = EXCLUDED.updated_at""".update.apply()
      Done
    }

object PostgresDeviceRepository:

  private def toDevice(rs: WrappedResultSet): Device =
    Device(
      deviceId = rs.uuid("device_id"),
      name = rs.string("name"),
      model = rs.string("model"),
      location = for
        latitude <- rs.doubleOpt("latitude")
        longitude <- rs.doubleOpt("longitude")
      yield GeoLocation(latitude, longitude, rs.doubleOpt("altitude_m")),
      tags = rs.textSet("tags"),
      attributes = rs.jsonbMap("attributes"),
      createdAt = rs.instant("created_at"),
      updatedAt = rs.instant("updated_at")
    )
