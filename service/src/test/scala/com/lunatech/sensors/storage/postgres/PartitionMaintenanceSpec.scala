package com.lunatech.sensors.storage.postgres

import com.lunatech.sensors.testkit.PostgresTestContainer
import com.typesafe.config.ConfigFactory
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.sql.Connection
import java.time.format.DateTimeFormatter
import java.time.{LocalDate, ZoneOffset}
import scala.collection.mutable.ListBuffer
import scala.util.Using

class PartitionMaintenanceSpec extends AnyWordSpec with Matchers with BeforeAndAfterAll:

  private val dataSource = PostgresDatabase.dataSource(
    PostgresTestContainer
      .newDatabase("partition_maintenance")
      .withFallback(ConfigFactory.load())
      .getConfig("postgres")
  )

  // Each reading needs a device (see V3__readings_device_fk.sql).
  private val deviceId = "00000000-0000-4000-8000-000000000001"

  override def beforeAll(): Unit =
    PostgresDatabase.migrate(dataSource)
    execute(
      s"""INSERT INTO devices (device_id, name, model, created_at, updated_at)
         |VALUES ('$deviceId', 'Sensor', 'TH-200', now(), now())""".stripMargin
    )
  override def afterAll(): Unit = dataSource.close()

  private def today = LocalDate.now(ZoneOffset.UTC)

  private def partitionName(day: LocalDate): String =
    s"readings_p${day.format(DateTimeFormatter.BASIC_ISO_DATE)}"

  private def withConnection[A](f: Connection => A): A = Using.resource(dataSource.getConnection)(f)

  private def execute(sql: String): Unit = withConnection(_.createStatement().execute(sql))

  private def strings(sql: String): Seq[String] = withConnection { connection =>
    Using.resource(connection.createStatement().executeQuery(sql)) { rs =>
      val result = ListBuffer.empty[String]
      while rs.next() do result += rs.getString(1)
      result.toList
    }
  }

  private def partitions(): Seq[String] = strings(
    """SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
      |WHERE i.inhparent = 'readings'::regclass ORDER BY 1""".stripMargin
  )

  private def maintain(retention: String, daysAhead: Int): Unit =
    execute(s"SELECT maintain_readings_partitions('$retention', $daysAhead)")

  private def daysFromToday(range: Range): Seq[String] =
    range.map(d => partitionName(today.plusDays(d)))

  "maintain_readings_partitions" should {

    "create one partition for each day from today minus the retention to today plus days ahead" in {
      maintain("3 days", 7)
      partitions() shouldBe daysFromToday(-3 to 7)
    }

    "be idempotent" in {
      maintain("3 days", 7)
      maintain("3 days", 7)
      partitions() shouldBe daysFromToday(-3 to 7)
    }

    "use UTC day boundaries, whatever the time zone of the session" in {
      withConnection { connection =>
        val statement = connection.createStatement()
        statement.execute("SET TimeZone = 'Pacific/Auckland'")
        statement.execute("SELECT maintain_readings_partitions('3 days', 7)")
        val day = today.toString
        val tomorrow = today.plusDays(1).toString
        statement.execute(
          s"""INSERT INTO readings (device_id, recorded_at, metric, value, unit) VALUES
             |  ('$deviceId', '${day}T00:00:00Z', 'first', 1, 'u'),
             |  ('$deviceId', '${day}T23:59:59.999999Z', 'last', 1, 'u'),
             |  ('$deviceId', '${tomorrow}T00:00:00Z', 'next', 1, 'u')""".stripMargin
        )
      }
      strings(
        "SELECT metric || ':' || tableoid::regclass FROM readings ORDER BY recorded_at"
      ) shouldBe Seq(
        s"first:${partitionName(today)}",
        s"last:${partitionName(today)}",
        s"next:${partitionName(today.plusDays(1))}"
      )
    }

    "drop the partitions that are older than the retention" in {
      execute(
        """CREATE TABLE readings_p20200101 PARTITION OF readings
          |FOR VALUES FROM ('2020-01-01 00:00:00Z') TO ('2020-01-02 00:00:00Z')""".stripMargin
      )
      execute(
        s"""INSERT INTO readings (device_id, recorded_at, metric, value, unit)
           |VALUES ('$deviceId', '2020-01-01T12:00:00Z', 'old', 1, 'u')""".stripMargin
      )

      maintain("1 day", 7)

      // The partition of yesterday ends at midnight today, which is after now() - 1 day.
      partitions() shouldBe daysFromToday(-1 to 7)
      strings("SELECT metric FROM readings WHERE metric = 'old'") shouldBe empty
    }
  }
