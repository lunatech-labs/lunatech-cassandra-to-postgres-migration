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

  private def device(
      id: UUID = UUID.randomUUID(),
      location: Option[GeoLocation] = Some(GeoLocation(52.37, 4.89, Some(12.5)))
  ): Device =
    Device(id, "Sensor", "TH-200", location, Set("a", "b"), Map("k" -> "v"), now(), now())

  private def storedDevice(): Device =
    val d = device()
    devices.upsert(d).futureValue
    d

  private def campaign(deviceIds: Set[UUID], startsAt: Instant, endsAt: Instant): Campaign =
    Campaign(UUID.randomUUID(), "Campaign", startsAt, endsAt, deviceIds, now())

  private def reading(deviceId: UUID, recordedAt: Instant, metric: String = "temperature") =
    Reading(deviceId, metric, recordedAt, 21.5, "°C")

  private def query(from: Instant, to: Instant, limit: Int = 1000) = ReadingsQuery(from, to, limit)

  s"The ${fixture.name} repositories" - {

    "DeviceRepository" - {
      "gives back a stored device" in {
        val d = device()
        devices.upsert(d).futureValue
        devices.find(d.deviceId).futureValue shouldBe Some(d)
      }
      "stores a device without location, tags and attributes" in {
        val d = device(location = None).copy(tags = Set.empty, attributes = Map.empty)
        devices.upsert(d).futureValue
        devices.find(d.deviceId).futureValue shouldBe Some(d)
      }
      "stores a location without altitude" in {
        val d = device(location = Some(GeoLocation(1.5, 2.5, None)))
        devices.upsert(d).futureValue
        devices.find(d.deviceId).futureValue shouldBe Some(d)
      }
      "replaces a device" in {
        val d = device()
        devices.upsert(d).futureValue
        val replaced = d.copy(
          name = "Renamed",
          location = None,
          tags = Set("c"),
          updatedAt = now().plusSeconds(1)
        )
        devices.upsert(replaced).futureValue
        devices.find(d.deviceId).futureValue shouldBe Some(replaced)
      }
      "gives None for an unknown device" in {
        devices.find(UUID.randomUUID()).futureValue shouldBe None
      }
    }

    "CampaignRepository" - {
      "gives back a stored campaign" in {
        val c = campaign(
          Set(storedDevice().deviceId, storedDevice().deviceId),
          now(),
          now().plusSeconds(60)
        )
        campaigns.insert(c).futureValue
        campaigns.find(c.campaignId).futureValue shouldBe Some(c)
      }
      "ignores a second insert of the same campaign" in {
        val c = campaign(Set(storedDevice().deviceId), now(), now().plusSeconds(60))
        campaigns.insert(c).futureValue
        campaigns.insert(c).futureValue
        campaigns.find(c.campaignId).futureValue shouldBe Some(c)
        campaigns.findByDevice(c.deviceIds.head).futureValue should have size 1
      }
      "gives None for an unknown campaign" in {
        campaigns.find(UUID.randomUUID()).futureValue shouldBe None
      }
      "gives the campaigns of a device, ordered by startsAt, then campaignId" in {
        val d = storedDevice().deviceId
        val start = now()
        val stored =
          Seq(start.plusSeconds(10), start, start).map(s => campaign(Set(d), s, s.plusSeconds(60)))
        stored.foreach(c => campaigns.insert(c).futureValue)
        campaigns
          .insert(campaign(Set(storedDevice().deviceId), start, start.plusSeconds(60)))
          .futureValue

        val expected = stored
          .sortBy(c => (c.startsAt, c.campaignId.toString))
          .map(c => CampaignSummary(c.campaignId, c.name, c.startsAt, c.endsAt))
        campaigns.findByDevice(d).futureValue shouldBe expected
      }
    }

    "ReadingRepository" - {
      "gives the readings of a device in [from, to), newest first, then by metric" in {
        val d = storedDevice().deviceId
        val t = now().minusSeconds(60)
        val batch = Seq(
          reading(d, t, "temperature"),
          reading(d, t, "humidity"),
          reading(d, t.plusSeconds(1)),
          reading(d, t.plusSeconds(2))
        )
        readings.insert(d, batch).futureValue

        readings.findByDevice(d, query(t, t.plusSeconds(2))).futureValue shouldBe Seq(
          reading(d, t.plusSeconds(1)),
          reading(d, t, "humidity"),
          reading(d, t, "temperature")
        )
        readings.findByDevice(d, query(t, t.plusSeconds(3), limit = 1)).futureValue shouldBe
          Seq(reading(d, t.plusSeconds(2)))
      }

      "replaces a reading with the same key" in {
        val d = storedDevice().deviceId
        val t = now().minusSeconds(10)
        readings.insert(d, Seq(reading(d, t))).futureValue
        readings.insert(d, Seq(reading(d, t).copy(value = 30.0))).futureValue
        readings.findByDevice(d, query(t, t.plusSeconds(1))).futureValue shouldBe
          Seq(reading(d, t).copy(value = 30.0))
      }

      "keeps millisecond precision" in {
        val d = storedDevice().deviceId
        val t = now().minusSeconds(10).plusMillis(123)
        readings.insert(d, Seq(reading(d, t))).futureValue
        readings
          .findByDevice(d, query(t, t.plusMillis(1)))
          .futureValue
          .map(_.recordedAt) shouldBe Seq(t)
      }

      "gives the readings of the member devices of a campaign, newest first, then by device and metric" in {
        val (a, b, outsider) =
          (storedDevice().deviceId, storedDevice().deviceId, storedDevice().deviceId)
        val t = now().minusSeconds(60)
        val c = campaign(Set(a, b), t, t.plusSeconds(30))
        campaigns.insert(c).futureValue
        Seq(a, b, outsider).foreach { d =>
          readings
            .insert(
              d,
              Seq(
                reading(d, t),
                reading(d, t.plusSeconds(10), "humidity"),
                reading(d, t.plusSeconds(10))
              )
            )
            .futureValue
        }

        val Seq(first, second) = Seq(a, b).sortBy(_.toString): @unchecked
        readings.findByCampaign(c.campaignId, query(c.startsAt, c.endsAt)).futureValue shouldBe Seq(
          reading(first, t.plusSeconds(10), "humidity"),
          reading(first, t.plusSeconds(10)),
          reading(second, t.plusSeconds(10), "humidity"),
          reading(second, t.plusSeconds(10)),
          reading(first, t),
          reading(second, t)
        )
        readings
          .findByCampaign(c.campaignId, query(t, t.plusSeconds(10), limit = 1))
          .futureValue shouldBe
          Seq(reading(first, t))
      }

      "does not give readings that are older than the retention" in {
        val d = storedDevice().deviceId
        val oldest = Instant.now().minus(retention).plusSeconds(2).truncatedTo(ChronoUnit.MILLIS)
        readings.insert(d, Seq(reading(d, oldest))).futureValue
        readings.findByDevice(d, query(oldest, now().plusSeconds(1))).futureValue should have size 1
        eventually(timeout(Span(15, Seconds)), interval(Span(500, Millis))) {
          readings.findByDevice(d, query(oldest, now().plusSeconds(1))).futureValue shouldBe empty
        }
      }
    }
  }
