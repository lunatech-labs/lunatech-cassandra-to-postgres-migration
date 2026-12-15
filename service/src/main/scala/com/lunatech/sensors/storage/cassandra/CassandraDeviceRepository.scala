package com.lunatech.sensors.storage.cassandra

import com.datastax.oss.driver.api.core.`type`.UserDefinedType
import com.datastax.oss.driver.api.core.cql.Row
import com.lunatech.sensors.domain.{Device, GeoLocation}
import com.lunatech.sensors.storage.DeviceRepository
import org.apache.pekko.Done
import org.apache.pekko.stream.connectors.cassandra.scaladsl.CassandraSession

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*

final class CassandraDeviceRepository(session: CassandraSession)(using ExecutionContext)
    extends DeviceRepository:
  import CassandraDeviceRepository.*

  private lazy val insertDevice = session.prepare(
    "INSERT INTO devices (device_id, name, location, tags) VALUES (?, ?, ?, ?)"
  )
  private lazy val selectDevice = session.prepare(
    "SELECT device_id, name, location, tags FROM devices WHERE device_id = ?"
  )

  def find(deviceId: UUID): Future[Option[Device]] =
    selectDevice.flatMap(s => session.selectOne(s.bind(deviceId))).map(_.map(toDevice))

  def upsert(device: Device): Future[Done] =
    insertDevice.flatMap { statement =>
      val locationType =
        statement.getVariableDefinitions.get("location").getType.asInstanceOf[UserDefinedType]
      val location = device.location.map { l =>
        locationType
          .newValue()
          .setDouble("latitude", l.latitude)
          .setDouble("longitude", l.longitude)
      }
      session.executeWrite(
        statement.bind(device.deviceId, device.name, location.orNull, device.tags.asJava)
      )
    }

object CassandraDeviceRepository:

  private[sensors] def toDevice(row: Row): Device =
    Device(
      deviceId = row.getUuid("device_id"),
      name = row.getString("name"),
      location = Option(row.getUdtValue("location"))
        .map(udt => GeoLocation(udt.getDouble("latitude"), udt.getDouble("longitude"))),
      tags = row.getSet("tags", classOf[String]).asScala.toSet
    )
