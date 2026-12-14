package com.lunatech.sensors.storage.migration

import com.lunatech.sensors.api.Routes
import com.lunatech.sensors.service.{SensorService, ServiceSettings}
import com.lunatech.sensors.storage.{ReadFrom, Storage, StorageMode, WriteMode}
import com.lunatech.sensors.testkit.InMemoryRepositories
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, StatusCodes}
import org.apache.pekko.http.scaladsl.testkit.ScalatestRouteTest
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import spray.json.*

import java.time.{Clock, Duration, Instant}
import java.util.UUID

class DualWriteSpec extends AnyWordSpec with Matchers with ScalatestRouteTest:

  private val mode = StorageMode(WriteMode.Dual, ReadFrom.Cassandra)

  private final class Fixture:
    val cassandra = InMemoryRepositories()
    val postgres = InMemoryRepositories()
    private val repositories =
      Storage.repositories(mode, cassandra.repositories, postgres.repositories)
    private val service =
      SensorService(repositories, ServiceSettings(Duration.ofDays(90)), Clock.systemUTC())
    val route = Routes(service, mode).route

  private def json(value: JsValue) = HttpEntity(ContentTypes.`application/json`, value.compactPrint)

  private def errorCode = responseAs[String].parseJson.asJsObject.fields("error")

  private val device = json(JsObject("name" -> JsString("Sensor"), "model" -> JsString("TH-200")))

  "Dual-write" should {

    "write to Cassandra, then to Postgres" in {
      val f = Fixture()
      val id = UUID.randomUUID()
      Put(s"/devices/$id", device) ~> f.route ~> check(status shouldBe StatusCodes.OK)
      f.cassandra.devicesById.keySet shouldBe Set(id)
      f.postgres.devicesById.keySet shouldBe Set(id)
    }

    "give 503 when the Postgres write fails, and accept the retry when Postgres is back" in {
      val f = Fixture()
      val id = UUID.randomUUID()
      f.postgres.failWrites.set(true)
      Put(s"/devices/$id", device) ~> f.route ~> check {
        status shouldBe StatusCodes.ServiceUnavailable
        errorCode shouldBe JsString("storage_unavailable")
      }
      f.cassandra.devicesById.keySet shouldBe Set(id)
      f.postgres.devicesById shouldBe empty

      f.postgres.failWrites.set(false)
      Put(s"/devices/$id", device) ~> f.route ~> check(status shouldBe StatusCodes.OK)
      f.postgres.devicesById.keySet shouldBe Set(id)
    }

    "give 503 when the Cassandra write fails, and not write to Postgres" in {
      val f = Fixture()
      f.cassandra.failWrites.set(true)
      Put(s"/devices/${UUID.randomUUID()}", device) ~> f.route ~> check {
        status shouldBe StatusCodes.ServiceUnavailable
      }
      f.postgres.devicesById shouldBe empty
    }

    "complete a failed campaign write when the client retries the same body" in {
      val f = Fixture()
      val deviceId = UUID.randomUUID()
      Put(s"/devices/$deviceId", device) ~> f.route ~> check(status shouldBe StatusCodes.OK)
      val campaignId = UUID.randomUUID()
      val start = Instant.now()
      val campaign = json(
        JsObject(
          "name" -> JsString("Campaign"),
          "startsAt" -> JsString(start.toString),
          "endsAt" -> JsString(start.plusSeconds(3600).toString),
          "deviceIds" -> JsArray(JsString(deviceId.toString))
        )
      )

      f.postgres.failWrites.set(true)
      Put(s"/campaigns/$campaignId", campaign) ~> f.route ~> check {
        status shouldBe StatusCodes.ServiceUnavailable
      }
      f.postgres.failWrites.set(false)
      Put(s"/campaigns/$campaignId", campaign) ~> f.route ~> check(status shouldBe StatusCodes.OK)
      f.postgres.campaignsById.keySet shouldBe Set(campaignId)
    }

    "give 503 when the Postgres write of readings fails, and accept the same batch again" in {
      val f = Fixture()
      val deviceId = UUID.randomUUID()
      Put(s"/devices/$deviceId", device) ~> f.route ~> check(status shouldBe StatusCodes.OK)
      val batch = json(
        JsObject(
          "readings" -> JsArray(
            JsObject(
              "metric" -> JsString("co2"),
              "recordedAt" -> JsString(Instant.now().toString),
              "value" -> JsNumber(600),
              "unit" -> JsString("ppm")
            )
          )
        )
      )

      f.postgres.failWrites.set(true)
      Post(s"/devices/$deviceId/readings", batch) ~> f.route ~> check {
        status shouldBe StatusCodes.ServiceUnavailable
      }
      f.postgres.failWrites.set(false)
      Post(s"/devices/$deviceId/readings", batch) ~> f.route ~> check(
        status shouldBe StatusCodes.Accepted
      )
      f.cassandra.readingsByKey should have size 1
      f.postgres.readingsByKey should have size 1
    }
  }
