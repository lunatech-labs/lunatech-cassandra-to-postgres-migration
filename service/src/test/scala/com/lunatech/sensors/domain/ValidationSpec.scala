package com.lunatech.sensors.domain

import org.scalatest.EitherValues
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.time.{Duration, Instant}
import java.util.UUID

class ValidationSpec extends AnyWordSpec with Matchers with EitherValues:

  private val now = Instant.parse("2030-01-01T12:00:00Z")
  private val retention = Duration.ofDays(90)

  private val device = DeviceInput(
    "Sensor",
    "TH-200",
    Some(GeoLocation(52.0, 4.0, None)),
    Set("indoor"),
    Map("k" -> "v")
  )

  private val campaign =
    CampaignInput("Campaign", now, now.plusSeconds(3600), Set(UUID.randomUUID()))

  private def reading(recordedAt: Instant, metric: String = "temperature") =
    ReadingInput(metric, recordedAt, 21.0, "°C")

  "Validation.device" should {
    "accept a valid device" in {
      Validation.device(device).value shouldBe device
    }
    "refuse a blank name or model" in {
      Validation.device(device.copy(name = " ")).left.value should include("name")
      Validation.device(device.copy(model = "")).left.value should include("model")
    }
    "refuse coordinates out of range" in {
      Validation
        .device(device.copy(location = Some(GeoLocation(90.1, 0, None))))
        .isLeft shouldBe true
      Validation
        .device(device.copy(location = Some(GeoLocation(0, -180.1, None))))
        .isLeft shouldBe true
    }
    "refuse blank tags and attribute keys" in {
      Validation.device(device.copy(tags = Set(" "))).isLeft shouldBe true
      Validation.device(device.copy(attributes = Map("" -> "v"))).isLeft shouldBe true
    }
  }

  "Validation.campaign" should {
    "accept a valid campaign" in {
      Validation.campaign(campaign).value shouldBe campaign
    }
    "refuse an end that is not after the start" in {
      Validation.campaign(campaign.copy(endsAt = campaign.startsAt)).left.value should include(
        "endsAt"
      )
    }
    "refuse a campaign without devices" in {
      Validation.campaign(campaign.copy(deviceIds = Set.empty)).isLeft shouldBe true
    }
  }

  "Validation.campaignStart" should {
    "accept a start up to 1 minute in the past" in {
      Validation
        .campaignStart(campaign.copy(startsAt = now.minusSeconds(60)), now)
        .isRight shouldBe true
    }
    "refuse a start more than 1 minute in the past" in {
      Validation
        .campaignStart(campaign.copy(startsAt = now.minusSeconds(61)), now)
        .isLeft shouldBe true
    }
  }

  "Validation.readings" should {
    "accept readings inside the retention and up to 5 minutes in the future" in {
      val batch = Seq(reading(now.minus(retention)), reading(now.plusSeconds(300)))
      Validation.readings(batch, now, retention).value shouldBe batch
    }
    "refuse an empty batch and a batch of more than 500 readings" in {
      Validation.readings(Seq.empty, now, retention).isLeft shouldBe true
      val tooMany = (0 to 500).map(i => reading(now.minusSeconds(i)))
      Validation.readings(tooMany, now, retention).isLeft shouldBe true
    }
    "refuse a reading older than the retention" in {
      Validation
        .readings(Seq(reading(now.minus(retention).minusMillis(1))), now, retention)
        .isLeft shouldBe true
    }
    "refuse a reading more than 5 minutes in the future" in {
      Validation.readings(Seq(reading(now.plusSeconds(301))), now, retention).isLeft shouldBe true
    }
    "refuse two readings with the same key in one batch" in {
      Validation.readings(Seq(reading(now), reading(now)), now, retention).isLeft shouldBe true
      Validation
        .readings(Seq(reading(now), reading(now, "humidity")), now, retention)
        .isRight shouldBe true
    }
    "refuse a value that is not finite" in {
      val nan = reading(now).copy(value = Double.NaN)
      Validation.readings(Seq(nan), now, retention).isLeft shouldBe true
    }
  }

  "Validation.readingsQuery" should {
    "use the last 24 hours and a limit of 1000 by default" in {
      Validation.readingsQuery(None, None, None, now).value shouldBe
        ReadingsQuery(now.minus(Duration.ofHours(24)), now, 1000)
    }
    "use 24 hours before `to` when `from` is missing" in {
      val to = now.minusSeconds(3600)
      Validation.readingsQuery(None, Some(to), None, now).value.from shouldBe to.minus(
        Duration.ofHours(24)
      )
    }
    "refuse an empty range and a limit out of bounds" in {
      Validation.readingsQuery(Some(now), Some(now), None, now).isLeft shouldBe true
      Validation.readingsQuery(None, None, Some(0), now).isLeft shouldBe true
      Validation.readingsQuery(None, None, Some(10001), now).isLeft shouldBe true
      Validation.readingsQuery(None, None, Some(10000), now).isRight shouldBe true
    }
  }
