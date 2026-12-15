package com.lunatech.sensors.cutover

import com.lunatech.sensors.domain.*
import com.lunatech.sensors.storage.cassandra.CassandraRepositories
import com.lunatech.sensors.storage.postgres.*
import com.lunatech.sensors.testkit.{CassandraTestContainer, PostgresTestContainer}
import com.typesafe.config.ConfigFactory
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.stream.connectors.cassandra.CassandraSessionSettings
import org.apache.pekko.stream.connectors.cassandra.scaladsl.CassandraSessionRegistry
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}
import org.scalatest.wordspec.AnyWordSpec
import scalikejdbc.DataSourceConnectionPool

import java.time.temporal.ChronoUnit
import java.time.{Clock, Duration, Instant}
import java.util.UUID

class CutoverSpec extends AnyWordSpec with Matchers with ScalaFutures with BeforeAndAfterAll:

  override given patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(120, Seconds))

  private given system: ActorSystem[Nothing] = ActorSystem(
    Behaviors.empty,
    "cutover-spec",
    ConfigFactory
      .parseString(
        s"""datastax-java-driver.basic.contact-points = ["${CassandraTestContainer.contactPoint}"]"""
      )
      .withFallback(ConfigFactory.load())
  )

  private val retention = Duration.ofDays(90)
  private val session = CassandraSessionRegistry(system).sessionFor(CassandraSessionSettings())
  private val cassandra = CassandraRepositories(session, retention, Clock.systemUTC())

  private val dataSource = PostgresDatabase.dataSource(
    PostgresTestContainer
      .newDatabase("cutover")
      .withFallback(ConfigFactory.load())
      .getConfig("postgres")
  )
  private val db = PostgresDb(DataSourceConnectionPool(dataSource), system.executionContext)
  private val postgres = PostgresRepositories(dataSource, retention, system.executionContext)
  private val copy = Copy(session, db)
  private val verification = Verification(session, db, retention, Clock.systemUTC())

  override def beforeAll(): Unit =
    PostgresDatabase.migrate(dataSource)
    PartitionMaintenance(dataSource, retention, daysAhead = 7).run()

  override def afterAll(): Unit =
    system.terminate()
    dataSource.close()

  private val now = Instant.now().truncatedTo(ChronoUnit.MILLIS)

  private def device() =
    Device(
      UUID.randomUUID(),
      "Sensor",
      "TH-200",
      Some(GeoLocation(1.5, 2.5, None)),
      Set("a"),
      Map("k" -> "v"),
      now,
      now
    )

  private val devices = Seq(device(), device(), device())
  private val campaign = Campaign(
    UUID.randomUUID(),
    "Campaign",
    now.minusSeconds(60),
    now.plusSeconds(3600),
    devices.take(2).map(_.deviceId).toSet,
    now
  )
  private val readings = devices.flatMap { d =>
    Seq(
      Reading(d.deviceId, "temperature", now.minusSeconds(10), 21.5, "°C"),
      Reading(d.deviceId, "humidity", now.minusSeconds(10), 40.0, "%")
    )
  }
  private val window = ReadingsQuery(now.minusSeconds(60), now.plusSeconds(60), 1000)

  "The cutover jobs" should {

    "copy the devices, the campaigns, and the readings from Cassandra to Postgres" in {
      devices.foreach(d => cassandra.devices.upsert(d).futureValue)
      cassandra.campaigns.insert(campaign).futureValue
      devices.foreach(d =>
        cassandra.readings.insert(d.deviceId, readings.filter(_.deviceId == d.deviceId)).futureValue
      )

      val result = copy.run().futureValue
      result.devices.inserted shouldBe result.devices.read
      result.campaigns.inserted shouldBe result.campaigns.read
      result.readings.inserted shouldBe result.readings.read
      result.readings.read should be >= readings.size.toLong

      devices.foreach(d => postgres.devices.find(d.deviceId).futureValue shouldBe Some(d))
      postgres.campaigns.find(campaign.campaignId).futureValue shouldBe Some(campaign)
      postgres.readings.findByDevice(devices.head.deviceId, window).futureValue should have size 2
    }

    "give the campaign readings from a join, without a copy of readings_by_campaign" in {
      postgres.readings
        .findByCampaign(campaign.campaignId, window)
        .futureValue
        .map(_.deviceId)
        .toSet shouldBe
        campaign.deviceIds
    }

    "find the same counts in the two stores after the copy" in {
      val comparisons = verification.run().futureValue
      comparisons.map(_.table).take(3) shouldBe Seq("devices", "campaigns", "campaign devices")
      all(comparisons.map(_.matches)) shouldBe true
    }

    "insert nothing when the copy runs again" in {
      val result = copy.run().futureValue
      result.devices.inserted shouldBe 0
      result.campaigns.inserted shouldBe 0
      result.readings.inserted shouldBe 0
    }

    "find a difference when a store has a row that the other store does not have" in {
      postgres.devices.upsert(device()).futureValue
      val devicesComparison = verification.run().futureValue.find(_.table == "devices").get
      devicesComparison.matches shouldBe false
      devicesComparison.postgres shouldBe devicesComparison.cassandra + 1
    }
  }
