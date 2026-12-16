package com.lunatech.sensors.storage

import com.lunatech.sensors.api.Routes
import com.lunatech.sensors.domain.{Device, Reading}
import com.lunatech.sensors.service.{SensorService, ServiceSettings}
import com.lunatech.sensors.testkit.InMemoryRepositories
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, StatusCodes}
import org.apache.pekko.http.scaladsl.testkit.ScalatestRouteTest
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import spray.json.*

import java.time.temporal.ChronoUnit
import java.time.{Clock, Duration, Instant}
import java.util.UUID

class ReadOnlySpec extends AnyWordSpec with Matchers with ScalatestRouteTest:

  private val store = InMemoryRepositories()
  private val now = Instant.now().truncatedTo(ChronoUnit.MILLIS)
  private val device = Device(UUID.randomUUID(), "Sensor", None, Set.empty)
  private val stored = Reading(device.deviceId, "co2", now.minusSeconds(60), 600)
  store.devicesById.update(device.deviceId, device)
  store.readingsByKey.update((device.deviceId, stored.recordedAt, stored.metric), stored)

  private val route = Routes(
    SensorService(
      ReadOnlyRepositories(store.repositories),
      ServiceSettings(Duration.ofDays(90)),
      Clock.systemUTC()
    ),
    StorageSettings(Store.Cassandra, readOnly = true)
  ).route

  private def json(value: JsValue) = HttpEntity(ContentTypes.`application/json`, value.compactPrint)
  private def errorCode = responseAs[String].parseJson.asJsObject.fields("error")

  "In read-only mode, the service" should {

    "give the stored readings" in {
      Get(s"/devices/${device.deviceId}/readings") ~> route ~> check {
        status shouldBe StatusCodes.OK
        responseAs[String] should include(stored.recordedAt.toString)
      }
    }

    "refuse each write with 503 storage_unavailable, and keep the store unchanged" in {
      val deviceBody = JsObject("name" -> JsString("Renamed"), "tags" -> JsArray())
      Put(s"/devices/${device.deviceId}", json(deviceBody)) ~> route ~> check {
        status shouldBe StatusCodes.ServiceUnavailable
        errorCode shouldBe JsString("storage_unavailable")
      }
      val reading = JsObject(
        "metric" -> JsString("co2"),
        "recordedAt" -> JsString(now.toString),
        "value" -> JsNumber(610)
      )
      Post(
        s"/devices/${device.deviceId}/readings",
        json(JsObject("readings" -> JsArray(reading)))
      ) ~> route ~> check {
        status shouldBe StatusCodes.ServiceUnavailable
      }
      val campaign = JsObject(
        "name" -> JsString("Campaign"),
        "startsAt" -> JsString(now.toString),
        "endsAt" -> JsString(now.plusSeconds(3600).toString),
        "deviceIds" -> JsArray(JsString(device.deviceId.toString))
      )
      Put(s"/campaigns/${UUID.randomUUID()}", json(campaign)) ~> route ~> check {
        status shouldBe StatusCodes.ServiceUnavailable
      }

      store.devicesById.values.toSeq shouldBe Seq(device)
      store.readingsByKey.values.toSeq shouldBe Seq(stored)
      store.campaignsById shouldBe empty
    }

    "show the mode in /health" in {
      Get("/health") ~> route ~> check {
        responseAs[String].parseJson.asJsObject.fields("readOnly") shouldBe JsBoolean(true)
      }
    }
  }
