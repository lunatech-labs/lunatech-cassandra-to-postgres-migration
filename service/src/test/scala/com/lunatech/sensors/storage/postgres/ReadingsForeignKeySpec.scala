package com.lunatech.sensors.storage.postgres

import com.lunatech.sensors.testkit.PostgresTestContainer
import com.typesafe.config.ConfigFactory
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.sql.SQLException
import scala.collection.mutable.ListBuffer
import scala.util.Using

class ReadingsForeignKeySpec extends AnyWordSpec with Matchers with BeforeAndAfterAll:

  private val dataSource = PostgresDatabase.dataSource(
    PostgresTestContainer
      .newDatabase("readings_foreign_key")
      .withFallback(ConfigFactory.load())
      .getConfig("postgres")
  )

  override def beforeAll(): Unit =
    PostgresDatabase.migrate(dataSource)
    PartitionMaintenance(dataSource, java.time.Duration.ofDays(1), daysAhead = 1).run()

  override def afterAll(): Unit = dataSource.close()

  private def strings(sql: String): Seq[String] =
    Using.resource(dataSource.getConnection) { connection =>
      Using.resource(connection.createStatement().executeQuery(sql)) { rs =>
        val result = ListBuffer.empty[String]
        while rs.next() do result += rs.getString(1)
        result.toList
      }
    }

  "The foreign key from readings to devices" should {

    "be validated on the partitioned table and on each partition" in {
      val constraints = strings(
        """SELECT conrelid::regclass || ':' || convalidated FROM pg_constraint
          |WHERE conname = 'readings_device_id_fkey' ORDER BY 1""".stripMargin
      )
      constraints should contain("readings:true")
      constraints.filter(_.startsWith("readings_p")) should not be empty
      all(constraints) should endWith(":true")
    }

    "refuse a reading of an unknown device" in {
      val error = intercept[SQLException] {
        Using.resource(dataSource.getConnection) {
          _.createStatement().execute(
            """INSERT INTO readings (device_id, recorded_at, metric, value, unit)
              |VALUES (gen_random_uuid(), now(), 'temperature', 1, '°C')""".stripMargin
          )
        }
      }
      error.getSQLState shouldBe "23503" // foreign_key_violation
    }
  }
