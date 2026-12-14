package com.lunatech.sensors.acceptance

import com.lunatech.sensors.RunningApp
import com.lunatech.sensors.testkit.AppFixture
import com.typesafe.config.ConfigFactory
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.*
import org.scalatest.concurrent.Eventually
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}
import org.scalatest.BeforeAndAfterAll
import spray.json.*

import java.time.temporal.ChronoUnit
import java.time.{Duration, Instant}
import java.util.UUID
import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration.*

/** Black-box tests of the HTTP API. The API is the same at every step of the migration, so this
  * suite must pass, unchanged, against each storage that the fixture gives.
  */
abstract class ApiAcceptanceSpec(fixture: AppFixture)
    extends AnyFreeSpec
    with Matchers
    with Eventually
    with BeforeAndAfterAll:

  private given client: ActorSystem = ActorSystem("acceptance-client")
  private var app: RunningApp = scala.compiletime.uninitialized

  override def beforeAll(): Unit = app = fixture.start()

  override def afterAll(): Unit =
    try Await.result(app.stop(), 30.seconds)
    finally Await.result(client.terminate(), 30.seconds)

  // HTTP helpers

  private final case class Response(status: Int, body: JsValue):
    def field(name: String): JsValue = body.asJsObject.fields(name)
    def error: String = field("error").asInstanceOf[JsString].value

  private def call(
      method: HttpMethod,
      path: String,
      body: Option[String] = None,
      target: RunningApp = app
  ): Response =
    val request = HttpRequest(
      method,
      uri = s"http://localhost:${target.port}$path",
      entity = body.fold(HttpEntity.Empty)(HttpEntity(ContentTypes.`application/json`, _))
    )
    given ExecutionContext = client.dispatcher
    val result = Http()
      .singleRequest(request)
      .flatMap(response => response.entity.toStrict(10.seconds).map(e => (response.status, e)))
    val (status, entity) = Await.result(result, 30.seconds)
    val text = entity.data.utf8String
    Response(status.intValue, if text.isEmpty then JsNull else text.parseJson)

  private def get(path: String, target: RunningApp = app): Response =
    call(HttpMethods.GET, path, target = target)
  private def put(path: String, body: JsValue): Response =
    call(HttpMethods.PUT, path, Some(body.compactPrint))
  private def post(path: String, body: JsValue, target: RunningApp = app): Response =
    call(HttpMethods.POST, path, Some(body.compactPrint), target)

  // Test data

  private def now(): Instant = Instant.now().truncatedTo(ChronoUnit.SECONDS)

  private def deviceBody(name: String = "Sensor A"): JsObject = JsObject(
    "name" -> JsString(name),
    "model" -> JsString("TH-200"),
    "location" -> JsObject(
      "latitude" -> JsNumber(52.37),
      "longitude" -> JsNumber(4.89),
      "altitudeM" -> JsNumber(12.5)
    ),
    "tags" -> JsArray(JsString("indoor"), JsString("floor-2")),
    "attributes" -> JsObject("firmware" -> JsString("1.4.2"))
  )

  private def createDevice(): UUID =
    val id = UUID.randomUUID()
    put(s"/devices/$id", deviceBody()).status shouldBe 200
    id

  private def campaignBody(
      startsAt: Instant,
      endsAt: Instant,
      deviceIds: Seq[UUID],
      name: String = "Winter campaign"
  ): JsObject = JsObject(
    "name" -> JsString(name),
    "startsAt" -> JsString(startsAt.toString),
    "endsAt" -> JsString(endsAt.toString),
    "deviceIds" -> JsArray(deviceIds.map(id => JsString(id.toString)).toVector)
  )

  private def reading(metric: String, recordedAt: Instant, value: Double): JsObject = JsObject(
    "metric" -> JsString(metric),
    "recordedAt" -> JsString(recordedAt.toString),
    "value" -> JsNumber(value),
    "unit" -> JsString(if metric == "temperature" then "°C" else "%")
  )

  private def batch(readings: JsObject*): JsObject = JsObject("readings" -> JsArray(readings*))

  /** `(recordedAt, deviceId, metric, value)` for each returned reading, in the returned order. */
  private def readingKeys(response: Response): Seq[(String, String, String, BigDecimal)] =
    response.field("readings") match
      case JsArray(items) =>
        items.map { item =>
          val f = item.asJsObject.fields
          (
            f("recordedAt").asInstanceOf[JsString].value,
            f("deviceId").asInstanceOf[JsString].value,
            f("metric").asInstanceOf[JsString].value,
            f("value").asInstanceOf[JsNumber].value
          )
        }
      case other => fail(s"expected an array of readings, got $other")

  private def instant(value: JsValue): Instant = Instant.parse(value.asInstanceOf[JsString].value)

  private def range(from: Instant, to: Instant): String = s"from=$from&to=$to"

  // Tests

  s"The sensors API with ${fixture.name} storage" - {

    "GET /health gives status ok" in {
      val response = get("/health")
      response.status shouldBe 200
      response.field("status") shouldBe JsString("ok")
    }

    "an unknown path gives 404 not_found" in {
      val response = get("/unknown")
      response.status shouldBe 404
      response.error shouldBe "not_found"
    }

    "PUT /devices/{id}" - {

      "creates a device and GET gives it back" in {
        val id = UUID.randomUUID()
        val created = put(s"/devices/$id", deviceBody())
        created.status shouldBe 200
        created.field("deviceId") shouldBe JsString(id.toString)
        created.field("name") shouldBe JsString("Sensor A")
        created.field("model") shouldBe JsString("TH-200")
        created.field("location") shouldBe JsObject(
          "latitude" -> JsNumber(52.37),
          "longitude" -> JsNumber(4.89),
          "altitudeM" -> JsNumber(12.5)
        )
        // Sets are sorted, so that each store gives the same JSON.
        created.field("tags") shouldBe JsArray(JsString("floor-2"), JsString("indoor"))
        created.field("attributes") shouldBe JsObject("firmware" -> JsString("1.4.2"))

        val fetched = get(s"/devices/$id")
        fetched.status shouldBe 200
        fetched.body shouldBe created.body
      }

      "replaces a device and keeps createdAt" in {
        val id = UUID.randomUUID()
        val first = put(s"/devices/$id", deviceBody())
        val replacement = JsObject(
          "name" -> JsString("Sensor B"),
          "model" -> JsString("AQ-310"),
          "tags" -> JsArray(JsString("outdoor"))
        )
        val second = put(s"/devices/$id", replacement)
        second.status shouldBe 200
        second.field("createdAt") shouldBe first.field("createdAt")
        second.body.asJsObject.fields.get("location") shouldBe None
        second.field("attributes") shouldBe JsObject()

        val fetched = get(s"/devices/$id")
        fetched.field("name") shouldBe JsString("Sensor B")
        fetched.field("tags") shouldBe JsArray(JsString("outdoor"))
        fetched.field("createdAt") shouldBe first.field("createdAt")
        instant(fetched.field("updatedAt"))
          .isBefore(instant(first.field("updatedAt"))) shouldBe false
      }

      "gives 400 validation_failed for an invalid body" in {
        val id = UUID.randomUUID()
        put(s"/devices/$id", deviceBody(name = " ")).error shouldBe "validation_failed"
        val badLatitude = deviceBody().copy(
          fields = deviceBody().fields.updated(
            "location",
            JsObject("latitude" -> JsNumber(91), "longitude" -> JsNumber(0))
          )
        )
        val response = put(s"/devices/$id", badLatitude)
        response.status shouldBe 400
        response.error shouldBe "validation_failed"
        val malformed = call(HttpMethods.PUT, s"/devices/$id", Some("{not json"))
        malformed.status shouldBe 400
        malformed.error shouldBe "validation_failed"
        get(s"/devices/$id").status shouldBe 404
      }
    }

    "GET /devices/{id} gives 404 not_found for an unknown device" in {
      val response = get(s"/devices/${UUID.randomUUID()}")
      response.status shouldBe 404
      response.error shouldBe "not_found"
    }

    "PUT /campaigns/{id}" - {

      "creates a campaign, GET gives it back, and a retry with the same body gives 200" in {
        val devices = Seq(createDevice(), createDevice())
        val id = UUID.randomUUID()
        val body = campaignBody(now(), now().plusSeconds(3600), devices)
        val created = put(s"/campaigns/$id", body)
        created.status shouldBe 200
        created.field("campaignId") shouldBe JsString(id.toString)
        created.field("deviceIds") match
          case JsArray(ids) => ids.toSet shouldBe devices.map(d => JsString(d.toString)).toSet
          case other        => fail(s"expected an array, got $other")

        get(s"/campaigns/$id").body shouldBe created.body
        val retry = put(s"/campaigns/$id", body)
        retry.status shouldBe 200
        retry.body shouldBe created.body
      }

      "gives 409 conflict for the same id with a different body" in {
        val device = createDevice()
        val id = UUID.randomUUID()
        val start = now()
        put(
          s"/campaigns/$id",
          campaignBody(start, start.plusSeconds(3600), Seq(device))
        ).status shouldBe 200
        val response =
          put(s"/campaigns/$id", campaignBody(start, start.plusSeconds(7200), Seq(device)))
        response.status shouldBe 409
        response.error shouldBe "conflict"
      }

      "gives 422 unknown_devices when a device does not exist" in {
        val unknown = UUID.randomUUID()
        val id = UUID.randomUUID()
        val response =
          put(
            s"/campaigns/$id",
            campaignBody(now(), now().plusSeconds(3600), Seq(createDevice(), unknown))
          )
        response.status shouldBe 422
        response.error shouldBe "unknown_devices"
        response.field("message").toString should include(unknown.toString)
        get(s"/campaigns/$id").status shouldBe 404
      }

      "gives 400 validation_failed when endsAt is not after startsAt" in {
        val start = now()
        val response =
          put(s"/campaigns/${UUID.randomUUID()}", campaignBody(start, start, Seq(createDevice())))
        response.status shouldBe 400
        response.error shouldBe "validation_failed"
      }

      "gives 400 validation_failed when startsAt is more than 1 minute in the past" in {
        val start = now().minusSeconds(120)
        val response = put(
          s"/campaigns/${UUID.randomUUID()}",
          campaignBody(start, start.plusSeconds(3600), Seq(createDevice()))
        )
        response.status shouldBe 400
        response.error shouldBe "validation_failed"
      }
    }

    "GET /campaigns/{id} gives 404 not_found for an unknown campaign" in {
      val response = get(s"/campaigns/${UUID.randomUUID()}")
      response.status shouldBe 404
      response.error shouldBe "not_found"
    }

    "GET /devices/{id}/campaigns" - {

      "gives the campaigns of the device, ordered by startsAt, then campaignId" in {
        val device = createDevice()
        val other = createDevice()
        val start = now().plusSeconds(60)
        val ids = Seq.fill(3)(UUID.randomUUID())
        val starts = Seq(start.plusSeconds(60), start, start)
        ids.zip(starts).foreach { (id, startsAt) =>
          put(
            s"/campaigns/$id",
            campaignBody(startsAt, startsAt.plusSeconds(3600), Seq(device))
          ).status shouldBe 200
        }
        put(
          s"/campaigns/${UUID.randomUUID()}",
          campaignBody(start, start.plusSeconds(3600), Seq(other))
        ).status shouldBe 200

        val response = get(s"/devices/$device/campaigns")
        response.status shouldBe 200
        val returned = response.field("campaigns") match
          case JsArray(items) =>
            items.map(_.asJsObject.fields("campaignId").asInstanceOf[JsString].value)
          case other => fail(s"expected an array, got $other")
        val expected =
          ids.zip(starts).sortBy((id, startsAt) => (startsAt, id.toString)).map(_._1.toString)
        returned shouldBe expected
      }

      "gives 404 not_found for an unknown device" in {
        val response = get(s"/devices/${UUID.randomUUID()}/campaigns")
        response.status shouldBe 404
        response.error shouldBe "not_found"
      }
    }

    "POST /devices/{id}/readings" - {

      "gives 202 and GET gives the readings back, newest first, then by metric" in {
        val device = createDevice()
        val t = now().minusSeconds(60)
        val response = post(
          s"/devices/$device/readings",
          batch(
            reading("temperature", t, 21.5),
            reading("humidity", t, 40.0),
            reading("temperature", t.plusSeconds(10), 22.0)
          )
        )
        response.status shouldBe 202

        val fetched = get(s"/devices/$device/readings")
        fetched.status shouldBe 200
        readingKeys(fetched) shouldBe Seq(
          (t.plusSeconds(10).toString, device.toString, "temperature", BigDecimal(22.0)),
          (t.toString, device.toString, "humidity", BigDecimal(40.0)),
          (t.toString, device.toString, "temperature", BigDecimal(21.5))
        )
        fetched.field("readings") match
          case JsArray(items) => items.head.asJsObject.fields("unit") shouldBe JsString("°C")
          case other          => fail(s"expected an array, got $other")
      }

      "does not create duplicates when the same batch arrives again" in {
        val device = createDevice()
        val t = now().minusSeconds(30)
        val body = batch(reading("temperature", t, 21.5), reading("humidity", t, 40.0))
        post(s"/devices/$device/readings", body).status shouldBe 202
        post(s"/devices/$device/readings", body).status shouldBe 202
        readingKeys(get(s"/devices/$device/readings")) should have size 2

        post(
          s"/devices/$device/readings",
          batch(reading("temperature", t, 23.0))
        ).status shouldBe 202
        readingKeys(get(s"/devices/$device/readings")) should contain(
          (t.toString, device.toString, "temperature", BigDecimal(23.0))
        )
      }

      "keeps millisecond precision and truncates the rest" in {
        val device = createDevice()
        val precise =
          Instant.now().minusSeconds(5).truncatedTo(ChronoUnit.SECONDS).plusNanos(123_456_789)
        post(
          s"/devices/$device/readings",
          batch(reading("temperature", precise, 20.0))
        ).status shouldBe 202

        val millis = precise.truncatedTo(ChronoUnit.MILLIS)
        val fetched = get(s"/devices/$device/readings?${range(millis, millis.plusMillis(1))}")
        readingKeys(fetched).map(_._1) shouldBe Seq(millis.toString)
        millis.toString should endWith(".123Z")
      }

      "gives 404 not_found for an unknown device" in {
        val response =
          post(s"/devices/${UUID.randomUUID()}/readings", batch(reading("temperature", now(), 1.0)))
        response.status shouldBe 404
        response.error shouldBe "not_found"
      }

      "gives 400 validation_failed for an invalid batch" in {
        val device = createDevice()
        val tooMany = (0 until 501).map(i => reading("temperature", now().minusMillis(i), 1.0))
        val invalid = Seq(
          batch(),
          batch(tooMany*),
          batch(reading("temperature", now().minus(Duration.ofDays(91)), 1.0)),
          batch(reading("temperature", now().plusSeconds(6 * 60), 1.0)),
          JsObject("readings" -> JsString("not an array"))
        )
        invalid.foreach { body =>
          val response = post(s"/devices/$device/readings", body)
          response.status shouldBe 400
          response.error shouldBe "validation_failed"
        }
        readingKeys(get(s"/devices/$device/readings")) shouldBe empty
      }

      "accepts a batch of 500 readings" in {
        val device = createDevice()
        val readings =
          (0 until 500).map(i => reading("temperature", now().minusMillis(i + 1), i.toDouble))
        post(s"/devices/$device/readings", batch(readings*)).status shouldBe 202
        readingKeys(get(s"/devices/$device/readings")) should have size 500
      }
    }

    "GET /devices/{id}/readings" - {

      "uses an inclusive from, an exclusive to, and a limit" in {
        val device = createDevice()
        val t = now().minusSeconds(120)
        val readings = (0 until 5).map(i => reading("temperature", t.plusSeconds(i), i.toDouble))
        post(s"/devices/$device/readings", batch(readings*)).status shouldBe 202

        val window = get(s"/devices/$device/readings?${range(t.plusSeconds(1), t.plusSeconds(4))}")
        readingKeys(window).map(_._1) shouldBe Seq(3, 2, 1).map(i => t.plusSeconds(i).toString)

        val limited = get(s"/devices/$device/readings?${range(t, t.plusSeconds(5))}&limit=2")
        readingKeys(limited).map(_._1) shouldBe Seq(4, 3).map(i => t.plusSeconds(i).toString)
      }

      "gives the last 24 hours by default" in {
        val device = createDevice()
        val t = now().minusSeconds(60)
        post(
          s"/devices/$device/readings",
          batch(reading("temperature", t, 1.0))
        ).status shouldBe 202
        readingKeys(get(s"/devices/$device/readings")).map(_._1) shouldBe Seq(t.toString)
      }

      "gives 400 validation_failed for invalid parameters" in {
        val device = createDevice()
        val t = now()
        Seq(
          "limit=0",
          "limit=10001",
          "limit=abc",
          "from=yesterday",
          range(t, t),
          range(t, t.minusSeconds(1))
        ).foreach { query =>
          val response = get(s"/devices/$device/readings?$query")
          withClue(query) {
            response.status shouldBe 400
            response.error shouldBe "validation_failed"
          }
        }
        get(s"/devices/$device/readings?limit=10000").status shouldBe 200
      }

      "gives 404 not_found for an unknown device" in {
        val response = get(s"/devices/${UUID.randomUUID()}/readings")
        response.status shouldBe 404
        response.error shouldBe "not_found"
      }
    }

    "GET /campaigns/{id}/readings" - {

      "gives only readings of member devices inside the campaign window" in {
        val (a, b, outsider) = (createDevice(), createDevice(), createDevice())
        val base = now()
        val startsAt = base.plusSeconds(60)
        val endsAt = base.plusSeconds(120)
        val campaign = UUID.randomUUID()
        put(s"/campaigns/$campaign", campaignBody(startsAt, endsAt, Seq(a, b))).status shouldBe 200

        val inside = base.plusSeconds(90)
        Seq(a, b, outsider).foreach { device =>
          post(
            s"/devices/$device/readings",
            batch(
              reading("temperature", base.plusSeconds(30), 1.0),
              reading("temperature", startsAt, 2.0),
              reading("temperature", inside, 3.0),
              reading("humidity", inside, 4.0),
              reading("temperature", endsAt, 5.0)
            )
          ).status shouldBe 202
        }

        val response = get(s"/campaigns/$campaign/readings?to=${base.plusSeconds(240)}")
        response.status shouldBe 200
        val Seq(first, second) = Seq(a, b).map(_.toString).sorted: @unchecked
        readingKeys(response) shouldBe Seq(
          (inside.toString, first, "humidity", BigDecimal(4.0)),
          (inside.toString, first, "temperature", BigDecimal(3.0)),
          (inside.toString, second, "humidity", BigDecimal(4.0)),
          (inside.toString, second, "temperature", BigDecimal(3.0)),
          (startsAt.toString, first, "temperature", BigDecimal(2.0)),
          (startsAt.toString, second, "temperature", BigDecimal(2.0))
        )

        val narrowed = get(s"/campaigns/$campaign/readings?${range(inside, endsAt)}&limit=3")
        readingKeys(narrowed).map(r => (r._2, r._3)) shouldBe Seq(
          (first, "humidity"),
          (first, "temperature"),
          (second, "humidity")
        )
      }

      "gives 404 not_found for an unknown campaign" in {
        val response = get(s"/campaigns/${UUID.randomUUID()}/readings")
        response.status shouldBe 404
        response.error shouldBe "not_found"
      }
    }

    "readings disappear when they are older than the retention" in {
      val shortRetention =
        fixture.start(ConfigFactory.parseString("app.readings.retention = 3 seconds"))
      try
        val device = UUID.randomUUID()
        call(
          HttpMethods.PUT,
          s"/devices/$device",
          Some(deviceBody().compactPrint),
          shortRetention
        ).status shouldBe 200
        val t = Instant.now().truncatedTo(ChronoUnit.MILLIS)
        post(
          s"/devices/$device/readings",
          batch(reading("temperature", t, 1.0)),
          shortRetention
        ).status shouldBe 202
        readingKeys(get(s"/devices/$device/readings", shortRetention)) should have size 1

        eventually(timeout(Span(20, Seconds)), interval(Span(1, Seconds))) {
          readingKeys(get(s"/devices/$device/readings", shortRetention)) shouldBe empty
        }
      finally Await.result(shortRetention.stop(), 30.seconds)
    }

    "gives 503 storage_unavailable when the storage cannot be reached" in {
      val unavailable = fixture.startWithUnavailableStorage()
      try
        val response = get(s"/devices/${UUID.randomUUID()}", unavailable)
        response.status shouldBe 503
        response.error shouldBe "storage_unavailable"
      finally Await.result(unavailable.stop(), 30.seconds)
    }
  }
