package com.lunatech.sensors.backfill

import com.lunatech.sensors.domain.{Campaign, Device, GeoLocation}
import com.lunatech.sensors.storage.cassandra.CassandraRepositories
import com.lunatech.sensors.storage.postgres.{PostgresDatabase, PostgresDb, PostgresRepositories}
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

class BackfillSpec extends AnyWordSpec with Matchers with ScalaFutures with BeforeAndAfterAll:

  override given patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(60, Seconds))

  private given system: ActorSystem[Nothing] = ActorSystem(
    Behaviors.empty,
    "backfill-spec",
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
      .newDatabase("backfill")
      .withFallback(ConfigFactory.load())
      .getConfig("postgres")
  )
  private val postgres = PostgresRepositories(dataSource, retention, system.executionContext)
  private val backfill =
    Backfill(session, PostgresDb(DataSourceConnectionPool(dataSource), system.executionContext))

  override def beforeAll(): Unit = PostgresDatabase.migrate(dataSource)
  override def afterAll(): Unit =
    system.terminate()
    dataSource.close()

  private val now = Instant.now().truncatedTo(ChronoUnit.MILLIS)

  private def device(name: String = "Sensor") =
    Device(
      UUID.randomUUID(),
      name,
      "TH-200",
      Some(GeoLocation(1.5, 2.5, None)),
      Set("a"),
      Map("k" -> "v"),
      now,
      now
    )

  private val devices = Seq(device(), device(), device())
  private val campaign =
    Campaign(
      UUID.randomUUID(),
      "Campaign",
      now,
      now.plusSeconds(3600),
      devices.take(2).map(_.deviceId).toSet,
      now
    )

  "The backfill" should {

    "copy the devices and the campaigns from Cassandra to Postgres" in {
      devices.foreach(d => cassandra.devices.upsert(d).futureValue)
      cassandra.campaigns.insert(campaign).futureValue

      val result = backfill.run().futureValue
      result.devices.read should be >= 3L
      result.devices.inserted shouldBe result.devices.read
      result.campaigns.inserted shouldBe result.campaigns.read

      devices.foreach(d => postgres.devices.find(d.deviceId).futureValue shouldBe Some(d))
      postgres.campaigns.find(campaign.campaignId).futureValue shouldBe Some(campaign)
      postgres.campaigns.findByDevice(devices.head.deviceId).futureValue.map(_.campaignId) shouldBe
        Seq(campaign.campaignId)
    }

    "insert nothing when it runs again" in {
      val result = backfill.run().futureValue
      result.devices.inserted shouldBe 0
      result.devices.skipped shouldBe result.devices.read
      result.campaigns.inserted shouldBe 0
      result.campaigns.skipped shouldBe result.campaigns.read
    }

    "not overwrite a row that dual-write already wrote to Postgres" in {
      val old = device("Name in the Cassandra snapshot")
      cassandra.devices.upsert(old).futureValue
      val newer = old.copy(name = "Name from dual-write", updatedAt = now.plusSeconds(60))
      postgres.devices.upsert(newer).futureValue

      backfill.run().futureValue.devices.inserted shouldBe 0
      postgres.devices.find(old.deviceId).futureValue shouldBe Some(newer)
    }
  }
