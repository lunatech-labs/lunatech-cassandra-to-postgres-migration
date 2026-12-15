package com.lunatech.sensors.acceptance

import com.lunatech.sensors.RunningApp
import com.lunatech.sensors.testkit.AppFixture
import com.typesafe.config.ConfigFactory
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.*
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}
import spray.json.*

import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext}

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
    def error: JsValue = field("error")

  private def call(
      method: HttpMethod,
      path: String,
      body: Option[String],
      target: RunningApp
  ): Response =
    given ExecutionContext = client.dispatcher
    val request = HttpRequest(
      method,
      uri = s"http://localhost:${target.port}$path",
      entity = body.fold(HttpEntity.Empty)(HttpEntity(ContentTypes.`application/json`, _))
    )
    val result = Http()
      .singleRequest(request)
      .flatMap(response => response.entity.toStrict(10.seconds).map(e => (response.status, e)))
    val (status, entity) = Await.result(result, 30.seconds)
    val text = entity.data.utf8String
    Response(status.intValue, if text.isEmpty then JsNull else text.parseJson)

  private def get(path: String, target: RunningApp = app) =
    call(HttpMethods.GET, path, None, target)
  private def put(path: String, body: JsValue, target: RunningApp = app) =
    call(HttpMethods.PUT, path, Some(body.compactPrint), target)
  private def post(path: String, body: JsValue, target: RunningApp = app) =
    call(HttpMethods.POST, path, Some(body.compactPrint), target)

  // Test data

  private def now(): Instant = Instant.now().truncatedTo(ChronoUnit.SECONDS)

  private val deviceBody = JsObject(
    "name" -> JsString("Sensor A"),
    "location" -> JsObject("latitude" -> JsNumber(52.37), "longitude" -> JsNumber(4.89)),
    "tags" -> JsArray(JsString("indoor"), JsString("floor-2"))
  )

  private def createDevice(target: RunningApp = app): UUID =
    val id = UUID.randomUUID()
    put(s"/devices/$id", deviceBody, target).status shouldBe 200
    id

  private def campaignBody(startsAt: Instant, endsAt: Instant, deviceIds: Seq[UUID]) = JsObject(
    "name" -> JsString("Winter campaign"),
    "startsAt" -> JsString(startsAt.toString),
    "endsAt" -> JsString(endsAt.toString),
    "deviceIds" -> JsArray(deviceIds.map(id => JsString(id.toString)).toVector)
  )

  private def reading(metric: String, recordedAt: Instant, value: Double) = JsObject(
    "metric" -> JsString(metric),
    "recordedAt" -> JsString(recordedAt.toString),
    "value" -> JsNumber(value)
  )

  private def batch(readings: JsObject*) = JsObject("readings" -> JsArray(readings*))

  /** `(recordedAt, deviceId, metric, value)` for each returned reading, in the returned order. */
  private def readings(response: Response): Seq[(String, String, String, BigDecimal)] =
    response.status shouldBe 200
    response.field("readings") match
      case JsArray(items) =>
        items.map { item =>
          item.asJsObject.getFields("recordedAt", "deviceId", "metric", "value") match
            case Seq(JsString(at), JsString(device), JsString(metric), JsNumber(value)) =>
              (at, device, metric, value)
            case other => fail(s"unexpected reading $other")
        }
      case other => fail(s"expected an array of readings, got $other")

  // Tests

  s"The sensors API with ${fixture.name} storage" - {

    "GET /health gives status ok" in {
      get("/health").field("status") shouldBe JsString("ok")
    }

    "PUT /devices/{id} stores a device and gives it back, with sorted tags" in {
      val id = UUID.randomUUID()
      val response = put(s"/devices/$id", deviceBody)
      response.status shouldBe 200
      response.field("deviceId") shouldBe JsString(id.toString)
      response.field("tags") shouldBe JsArray(JsString("floor-2"), JsString("indoor"))
      put(s"/devices/$id", deviceBody).status shouldBe 200

      val malformed = call(HttpMethods.PUT, s"/devices/$id", Some("{not json"), app)
      malformed.status shouldBe 400
      malformed.error shouldBe JsString("validation_failed")
    }

    "PUT /campaigns/{id}" - {

      "creates a campaign, and a retry with the same body gives 200" in {
        val body = campaignBody(now(), now().plusSeconds(3600), Seq(createDevice()))
        val id = UUID.randomUUID()
        val created = put(s"/campaigns/$id", body)
        created.status shouldBe 200
        put(s"/campaigns/$id", body).body shouldBe created.body
      }

      "gives 409 conflict for the same id with a different body" in {
        val device = createDevice()
        val id = UUID.randomUUID()
        put(
          s"/campaigns/$id",
          campaignBody(now(), now().plusSeconds(60), Seq(device))
        ).status shouldBe 200
        val response =
          put(s"/campaigns/$id", campaignBody(now(), now().plusSeconds(120), Seq(device)))
        response.status shouldBe 409
        response.error shouldBe JsString("conflict")
      }

      "gives 400 validation_failed for an unknown device, an empty window, or a start in the past" in {
        val device = createDevice()
        Seq(
          campaignBody(now(), now().plusSeconds(60), Seq(UUID.randomUUID())),
          campaignBody(now(), now(), Seq(device)),
          campaignBody(now().minusSeconds(120), now().plusSeconds(60), Seq(device))
        ).foreach { body =>
          val response = put(s"/campaigns/${UUID.randomUUID()}", body)
          response.status shouldBe 400
          response.error shouldBe JsString("validation_failed")
        }
      }
    }

    "POST and GET /devices/{id}/readings" - {

      "store readings and give them back, newest first, then by metric, in [from, to)" in {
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

        readings(get(s"/devices/$device/readings")) shouldBe Seq(
          (t.plusSeconds(10).toString, device.toString, "temperature", BigDecimal(22.0)),
          (t.toString, device.toString, "humidity", BigDecimal(40.0)),
          (t.toString, device.toString, "temperature", BigDecimal(21.5))
        )
        readings(get(s"/devices/$device/readings?from=$t&to=${t.plusSeconds(10)}"))
          .map(_._1) shouldBe
          Seq(t.toString, t.toString)
      }

      "replace a reading that arrives again, so that a retry creates no duplicate" in {
        val device = createDevice()
        val t = now().minusSeconds(30)
        post(
          s"/devices/$device/readings",
          batch(reading("temperature", t, 21.5))
        ).status shouldBe 202
        post(
          s"/devices/$device/readings",
          batch(reading("temperature", t, 23.0))
        ).status shouldBe 202
        readings(get(s"/devices/$device/readings")) shouldBe
          Seq((t.toString, device.toString, "temperature", BigDecimal(23.0)))
      }

      "keep millisecond precision and truncate the rest" in {
        val device = createDevice()
        val precise = now().minusSeconds(5).plusNanos(123_456_789)
        post(
          s"/devices/$device/readings",
          batch(reading("temperature", precise, 20.0))
        ).status shouldBe 202
        readings(get(s"/devices/$device/readings")).map(_._1) shouldBe
          Seq(precise.truncatedTo(ChronoUnit.MILLIS).toString)
      }

      "give 404 not_found for an unknown device" in {
        val unknown = UUID.randomUUID()
        post(
          s"/devices/$unknown/readings",
          batch(reading("temperature", now(), 1.0))
        ).status shouldBe 404
        get(s"/devices/$unknown/readings").error shouldBe JsString("not_found")
      }

      "give 400 validation_failed for an invalid batch or query" in {
        val device = createDevice()
        Seq(
          batch(),
          batch((0 to 500).map(i => reading("temperature", now().minusMillis(i), 1.0))*),
          batch(reading("temperature", now().minusSeconds(91 * 24 * 3600), 1.0)),
          batch(reading("temperature", now().plusSeconds(6 * 60), 1.0))
        ).foreach { body =>
          post(s"/devices/$device/readings", body).error shouldBe JsString("validation_failed")
        }
        Seq("from=yesterday", s"from=${now()}&to=${now()}").foreach { query =>
          get(s"/devices/$device/readings?$query").error shouldBe JsString("validation_failed")
        }
        readings(get(s"/devices/$device/readings")) shouldBe empty
      }
    }

    "GET /campaigns/{id}/readings" - {

      "gives only readings of member devices inside the campaign window" in {
        val (a, b, outsider) = (createDevice(), createDevice(), createDevice())
        val base = now()
        val (startsAt, endsAt) = (base.plusSeconds(60), base.plusSeconds(120))
        val campaign = UUID.randomUUID()
        put(s"/campaigns/$campaign", campaignBody(startsAt, endsAt, Seq(a, b))).status shouldBe 200

        val inside = base.plusSeconds(90)
        Seq(a, b, outsider).foreach { device =>
          post(
            s"/devices/$device/readings",
            batch(
              reading("temperature", base.plusSeconds(30), 1.0),
              reading("temperature", inside, 2.0),
              reading("humidity", inside, 3.0),
              reading("temperature", endsAt, 4.0)
            )
          ).status shouldBe 202
        }

        val Seq(first, second) = Seq(a, b).map(_.toString).sorted: @unchecked
        readings(get(s"/campaigns/$campaign/readings?to=${base.plusSeconds(240)}")) shouldBe Seq(
          (inside.toString, first, "humidity", BigDecimal(3.0)),
          (inside.toString, first, "temperature", BigDecimal(2.0)),
          (inside.toString, second, "humidity", BigDecimal(3.0)),
          (inside.toString, second, "temperature", BigDecimal(2.0))
        )
        get(s"/campaigns/${UUID.randomUUID()}/readings").error shouldBe JsString("not_found")
      }
    }

    "readings disappear when they are older than the retention" in {
      val shortRetention =
        fixture.start(ConfigFactory.parseString("app.readings.retention = 3 seconds"))
      try
        val device = createDevice(shortRetention)
        val t = Instant.now().truncatedTo(ChronoUnit.MILLIS)
        post(
          s"/devices/$device/readings",
          batch(reading("temperature", t, 1.0)),
          shortRetention
        ).status shouldBe 202
        readings(get(s"/devices/$device/readings", shortRetention)) should have size 1
        eventually(timeout(Span(20, Seconds)), interval(Span(1, Seconds))) {
          readings(get(s"/devices/$device/readings", shortRetention)) shouldBe empty
        }
      finally Await.result(shortRetention.stop(), 30.seconds)
    }

    "gives 503 storage_unavailable when the storage cannot be reached" in {
      val unavailable = fixture.startWithUnavailableStorage()
      try
        val response = put(s"/devices/${UUID.randomUUID()}", deviceBody, unavailable)
        response.status shouldBe 503
        response.error shouldBe JsString("storage_unavailable")
      finally Await.result(unavailable.stop(), 30.seconds)
    }
  }
