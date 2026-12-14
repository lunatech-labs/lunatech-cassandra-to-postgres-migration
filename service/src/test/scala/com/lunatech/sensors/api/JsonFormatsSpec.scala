package com.lunatech.sensors.api

import com.lunatech.sensors.api.JsonFormats.given
import com.lunatech.sensors.domain.*
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import spray.json.*

import java.time.Instant
import java.util.UUID

class JsonFormatsSpec extends AnyWordSpec with Matchers:

  "The Instant format" should {
    "truncate to milliseconds when it reads" in {
      JsString("2030-01-01T12:00:00.123456789Z").convertTo[Instant] shouldBe
        Instant.parse("2030-01-01T12:00:00.123Z")
    }
    "truncate to milliseconds when it writes" in {
      Instant.parse("2030-01-01T12:00:00.123999Z").toJson shouldBe JsString(
        "2030-01-01T12:00:00.123Z"
      )
    }
    "refuse a value that is not an ISO-8601 instant" in {
      a[DeserializationException] should be thrownBy JsString("yesterday").convertTo[Instant]
      a[DeserializationException] should be thrownBy JsNumber(1).convertTo[Instant]
    }
  }

  "The DeviceInput format" should {
    "make tags, attributes and location optional" in {
      """{"name":"Sensor","model":"TH-200"}""".parseJson.convertTo[DeviceInput] shouldBe
        DeviceInput("Sensor", "TH-200", None, Set.empty, Map.empty)
    }
    "read a full body" in {
      val json =
        """{"name":"Sensor","model":"TH-200","location":{"latitude":1.5,"longitude":2.5},
          |"tags":["a"],"attributes":{"k":"v"}}""".stripMargin.parseJson
      json.convertTo[DeviceInput] shouldBe
        DeviceInput(
          "Sensor",
          "TH-200",
          Some(GeoLocation(1.5, 2.5, None)),
          Set("a"),
          Map("k" -> "v")
        )
    }
    "refuse a body without a name" in {
      a[DeserializationException] should be thrownBy """{"model":"TH-200"}""".parseJson
        .convertTo[DeviceInput]
    }
  }

  "The Device format" should {
    "write sets in sorted order and leave out an empty location" in {
      val device = Device(
        UUID.fromString("00000000-0000-4000-8000-000000000001"),
        "Sensor",
        "TH-200",
        None,
        Set("b", "a", "c"),
        Map.empty,
        Instant.parse("2030-01-01T00:00:00Z"),
        Instant.parse("2030-01-01T00:00:00Z")
      )
      val fields = device.toJson.asJsObject.fields
      fields("tags") shouldBe JsArray(JsString("a"), JsString("b"), JsString("c"))
      fields.contains("location") shouldBe false
    }
  }

  "The ReadingsBatch format" should {
    "read a batch of readings" in {
      val json =
        """{"readings":[{"metric":"co2","recordedAt":"2030-01-01T00:00:00Z","value":600,"unit":"ppm"}]}"""
      json.parseJson.convertTo[ReadingsBatch] shouldBe
        ReadingsBatch(Seq(ReadingInput("co2", Instant.parse("2030-01-01T00:00:00Z"), 600, "ppm")))
    }
  }
