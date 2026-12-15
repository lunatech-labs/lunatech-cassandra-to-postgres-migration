package com.lunatech.sensors.storage.cassandra

import com.datastax.oss.driver.api.core.`type`.UserDefinedType
import com.datastax.oss.driver.api.core.cql.Row
import com.datastax.oss.driver.api.core.data.UdtValue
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
    "INSERT INTO devices (device_id, name, model, location, tags, attributes, created_at, updated_at) " +
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
  )
  private lazy val selectDevice = session.prepare(
    "SELECT device_id, name, model, location, tags, attributes, created_at, updated_at " +
      "FROM devices WHERE device_id = ?"
  )

  def find(deviceId: UUID): Future[Option[Device]] =
    selectDevice
      .flatMap(statement => session.selectOne(statement.bind(deviceId)))
      .map(_.map(toDevice))

  def upsert(device: Device): Future[Done] =
    insertDevice.flatMap { statement =>
      val locationType =
        statement.getVariableDefinitions.get("location").getType.asInstanceOf[UserDefinedType]
      session.executeWrite(
        statement.bind(
          device.deviceId,
          device.name,
          device.model,
          device.location.map(toUdt(locationType, _)).orNull,
          device.tags.asJava,
          device.attributes.asJava,
          device.createdAt,
          device.updatedAt
        )
      )
    }

object CassandraDeviceRepository:

  private def toUdt(udt: UserDefinedType, location: GeoLocation): UdtValue =
    val value = udt
      .newValue()
      .setDouble("latitude", location.latitude)
      .setDouble("longitude", location.longitude)
    location.altitudeM.fold(value.setToNull("altitude_m"))(value.setDouble("altitude_m", _))

  private[sensors] def toDevice(row: Row): Device =
    Device(
      deviceId = row.getUuid("device_id"),
      name = row.getString("name"),
      model = row.getString("model"),
      location = Option(row.getUdtValue("location")).map { udt =>
        GeoLocation(
          udt.getDouble("latitude"),
          udt.getDouble("longitude"),
          Option.unless(udt.isNull("altitude_m"))(udt.getDouble("altitude_m"))
        )
      },
      tags = row.getSet("tags", classOf[String]).asScala.toSet,
      attributes = row.getMap("attributes", classOf[String], classOf[String]).asScala.toMap,
      createdAt = row.getInstant("created_at"),
      updatedAt = row.getInstant("updated_at")
    )
