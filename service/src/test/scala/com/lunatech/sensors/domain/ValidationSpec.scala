package com.lunatech.sensors.domain

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.time.{Duration, Instant}
import java.util.UUID

class ValidationSpec extends AnyWordSpec with Matchers:

  private val now = Instant.parse("2030-01-01T12:00:00Z")
  private val retention = Duration.ofDays(90)
  private def reading(recordedAt: Instant) = ReadingInput("temperature", recordedAt, 21.0)

  "Validation.readings" should {
    "accept readings from the start of the retention to 5 minutes in the future" in {
      val batch = Seq(reading(now.minus(retention)), reading(now.plusSeconds(300)))
      Validation.readings(batch, now, retention) shouldBe Right(batch)
    }
    "refuse a reading just outside this window" in {
      Validation
        .readings(Seq(reading(now.minus(retention).minusMillis(1))), now, retention)
        .isLeft shouldBe true
      Validation.readings(Seq(reading(now.plusSeconds(301))), now, retention).isLeft shouldBe true
    }
  }

  "Validation.campaignStart" should {
    "accept a start up to 1 minute in the past, and refuse an earlier start" in {
      val campaign = CampaignInput("Campaign", now, now.plusSeconds(3600), Set(UUID.randomUUID()))
      Validation
        .campaignStart(campaign.copy(startsAt = now.minusSeconds(60)), now)
        .isRight shouldBe true
      Validation
        .campaignStart(campaign.copy(startsAt = now.minusSeconds(61)), now)
        .isLeft shouldBe true
    }
  }
