package com.lunatech.sensors.storage

import com.lunatech.sensors.domain.*
import com.lunatech.sensors.testkit.{RepositoryFixture, RepositoryHandle}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.time.temporal.ChronoUnit
import java.time.{Duration, Instant}
import java.util.UUID
import scala.concurrent.Await
import scala.concurrent.duration.*

/** The behaviour that each store must have. The service relies only on this behaviour. */
abstract class RepositoryContractSpec(fixture: RepositoryFixture)
    extends AnyFreeSpec
    with Matchers
    with ScalaFutures
    with Eventually
    with BeforeAndAfterAll:

  override given patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(100, Millis))

  private val retention = Duration.ofHours(1)
  private var handle: RepositoryHandle = scala.compiletime.uninitialized
  private def devices = handle.repositories.devices
  private def campaigns = handle.repositories.campaigns
  private def readings = handle.repositories.readings

  override def beforeAll(): Unit = handle = fixture.start(retention)
  override def afterAll(): Unit = Await.result(handle.stop(), 30.seconds)

  private def now(): Instant = Instant.now().truncatedTo(ChronoUnit.SECONDS)

  private def storedDevice(location: Option[GeoLocation] = Some(GeoLocation(52.37, 4.89))): Device =
    val device = Device(UUID.randomUUID(), "Sensor", location, Set("a", "b"))
    devices.upsert(device).futureValue
    device

  private def reading(deviceId: UUID, recordedAt: Instant, metric: String = "temperature") =
    Reading(deviceId, metric, recordedAt, 21.5)

  s"The ${fixture.name} repositories" - {

    "store and replace a device, with or without a location" in {
      val device = storedDevice()
      devices.find(device.deviceId).futureValue shouldBe Some(device)
      val replaced = device.copy(name = "Renamed", location = None, tags = Set.empty)
      devices.upsert(replaced).futureValue
      devices.find(device.deviceId).futureValue shouldBe Some(replaced)
      devices.find(UUID.randomUUID()).futureValue shouldBe None
    }

    "store a campaign, and ignore a second insert of the same campaign" in {
      val campaign =
        Campaign(
          UUID.randomUUID(),
          "Campaign",
          now(),
          now().plusSeconds(60),
          Set(storedDevice().deviceId)
        )
      campaigns.insert(campaign).futureValue
      campaigns.insert(campaign).futureValue
      campaigns.find(campaign.campaignId).futureValue shouldBe Some(campaign)
      campaigns.find(UUID.randomUUID()).futureValue shouldBe None
    }

    "give the readings of a device in [from, to), newest first, then by metric" in {
      val d = storedDevice().deviceId
      val t = now().minusSeconds(60).plusMillis(123)
      readings
        .insert(
          d,
          Seq(
            reading(d, t),
            reading(d, t, "humidity"),
            reading(d, t.plusSeconds(1)),
            reading(d, t.plusSeconds(2))
          )
        )
        .futureValue
      readings.findByDevice(d, ReadingsQuery(t, t.plusSeconds(2))).futureValue shouldBe
        Seq(reading(d, t.plusSeconds(1)), reading(d, t, "humidity"), reading(d, t))
    }

    "replace a reading with the same key" in {
      val d = storedDevice().deviceId
      val t = now().minusSeconds(10)
      readings.insert(d, Seq(reading(d, t))).futureValue
      readings.insert(d, Seq(reading(d, t).copy(value = 30.0))).futureValue
      readings.findByDevice(d, ReadingsQuery(t, t.plusSeconds(1))).futureValue shouldBe
        Seq(reading(d, t).copy(value = 30.0))
    }

    "give the readings of the member devices of a campaign, newest first, then by device and metric" in {
      val (a, b, outsider) =
        (storedDevice().deviceId, storedDevice().deviceId, storedDevice().deviceId)
      val t = now().minusSeconds(60)
      val campaign = Campaign(UUID.randomUUID(), "Campaign", t, t.plusSeconds(30), Set(a, b))
      campaigns.insert(campaign).futureValue
      Seq(a, b, outsider).foreach { d =>
        readings
          .insert(d, Seq(reading(d, t), reading(d, t.plusSeconds(10), "humidity")))
          .futureValue
      }

      val Seq(first, second) = Seq(a, b).sortBy(_.toString): @unchecked
      readings
        .findByCampaign(campaign.campaignId, ReadingsQuery(t, t.plusSeconds(30)))
        .futureValue shouldBe Seq(
        reading(first, t.plusSeconds(10), "humidity"),
        reading(second, t.plusSeconds(10), "humidity"),
        reading(first, t),
        reading(second, t)
      )
    }

    "not give readings that are older than the retention" in {
      val d = storedDevice().deviceId
      val oldest = Instant.now().minus(retention).plusSeconds(2).truncatedTo(ChronoUnit.MILLIS)
      val query = ReadingsQuery(oldest, now().plusSeconds(1))
      readings.insert(d, Seq(reading(d, oldest))).futureValue
      readings.findByDevice(d, query).futureValue should have size 1
      eventually(timeout(Span(15, Seconds)), interval(Span(500, Millis))) {
        readings.findByDevice(d, query).futureValue shouldBe empty
      }
    }
  }
