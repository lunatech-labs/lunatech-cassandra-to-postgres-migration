package com.lunatech.sensors.storage.postgres

import com.lunatech.sensors.domain.{Device, GeoLocation}
import com.lunatech.sensors.storage.DeviceRepository
import com.lunatech.sensors.storage.postgres.PostgresBinders.*
import org.apache.pekko.Done
import scalikejdbc.*

import java.util.UUID
import scala.concurrent.Future

final class PostgresDeviceRepository(db: PostgresDb) extends DeviceRepository:

  def find(deviceId: UUID): Future[Option[Device]] =
    db.readOnly { implicit session =>
      sql"SELECT device_id, name, latitude, longitude, tags FROM devices WHERE device_id = $deviceId"
        .map { rs =>
          Device(
            deviceId = rs.uuid("device_id"),
            name = rs.string("name"),
            location = for
              latitude <- rs.doubleOpt("latitude")
              longitude <- rs.doubleOpt("longitude")
            yield GeoLocation(latitude, longitude),
            tags = rs.textSet("tags")
          )
        }
        .single
        .apply()
    }

  /** An upsert, like the INSERT of Cassandra. */
  def upsert(device: Device): Future[Done] =
    db.localTx { implicit session =>
      sql"""INSERT INTO devices (device_id, name, latitude, longitude, tags)
            VALUES (${device.deviceId}, ${device.name}, ${device.location.map(_.latitude)},
                    ${device.location.map(_.longitude)}, ${textArray(device.tags)})
            ON CONFLICT (device_id) DO UPDATE SET
              name = EXCLUDED.name,
              latitude = EXCLUDED.latitude,
              longitude = EXCLUDED.longitude,
              tags = EXCLUDED.tags""".update.apply()
      Done
    }
