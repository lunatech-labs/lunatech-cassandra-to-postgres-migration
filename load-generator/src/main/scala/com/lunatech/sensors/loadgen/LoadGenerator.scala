package com.lunatech.sensors.loadgen

import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.*
import org.apache.pekko.pattern.after
import org.apache.pekko.stream.OverflowStrategy
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.slf4j.LoggerFactory
import spray.json.*

import java.nio.charset.StandardCharsets
import java.time.temporal.ChronoUnit
import java.time.{Duration as JDuration, Instant}
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.Random

final case class Options(baseUrl: String, devices: Int, campaigns: Int, rate: Int)

object Options:
  val Defaults: Options = Options("http://localhost:8080", devices = 50, campaigns = 5, rate = 50)

  def parse(args: List[String], options: Options = Defaults): Options = args match
    case "--base-url" :: value :: rest =>
      parse(rest, options.copy(baseUrl = value.stripSuffix("/")))
    case "--devices" :: value :: rest   => parse(rest, options.copy(devices = value.toInt))
    case "--campaigns" :: value :: rest => parse(rest, options.copy(campaigns = value.toInt))
    case "--rate" :: value :: rest      => parse(rest, options.copy(rate = value.toInt))
    case Nil                            => options
    case other                          =>
      throw IllegalArgumentException(
        s"unknown option ${other.head}. Options: --base-url, --devices, --campaigns, --rate"
      )

/** Sends readings to the sensors service at a constant rate.
  *
  * The generator never drops a batch. If the service gives 5xx or the connection fails, it retries
  * the same batch, with the same `recordedAt` values, until the service accepts it.
  */
object LoadGenerator:

  private val log = LoggerFactory.getLogger(getClass)

  private val ReadingsPerRequest = 10
  private val RequestParallelism = 8
  // At 5 requests per second, 10,000 batches are more than 30 minutes of readings.
  private val MaxPendingBatches = 10000
  private val InitialBackoff = 200.millis
  private val MaxBackoff = 30.seconds
  private val ReportInterval = 10.seconds

  private final case class Metric(name: String, unit: String, start: Double, step: Double)
  private val Metrics = Vector(
    Metric("temperature", "°C", 21.0, 0.2),
    Metric("humidity", "%", 45.0, 0.5),
    Metric("co2", "ppm", 600.0, 10.0)
  )

  private val sent = AtomicLong()
  private val pending = AtomicLong()
  private val retried = AtomicLong()
  private val failed = AtomicLong()

  def main(args: Array[String]): Unit =
    val options = Options.parse(args.toList)
    given system: ActorSystem[Nothing] = ActorSystem(Behaviors.empty, "load-generator")
    given ExecutionContext = system.executionContext

    log.info(s"Starting with $options")
    val deviceIds = (0 until options.devices).map(i => uuid(s"device-$i"))
    val run =
      for
        _ <- Future.traverse(deviceIds.zipWithIndex)((id, i) => putDevice(options, id, i))
        _ <- Future.traverse(0 until options.campaigns)(i => ensureCampaign(options, deviceIds, i))
        _ = log.info(s"${options.devices} devices and ${options.campaigns} campaigns are ready")
        _ = system.scheduler.scheduleAtFixedRate(ReportInterval, ReportInterval)(() => report())
        _ <- sendReadings(options, deviceIds)
      yield ()
    try Await.result(run, Duration.Inf)
    finally system.terminate()

  /** Ids are derived from names, so a second run uses the same devices and campaigns. */
  private def uuid(name: String): UUID =
    UUID.nameUUIDFromBytes(name.getBytes(StandardCharsets.UTF_8))

  private def putDevice(options: Options, id: UUID, index: Int)(using
      system: ActorSystem[?]
  ): Future[Unit] =
    given ExecutionContext = system.executionContext
    val body = JsObject(
      "name" -> JsString(s"Sensor $index"),
      "model" -> JsString(if index % 2 == 0 then "TH-200" else "AQ-310"),
      "location" -> JsObject(
        "latitude" -> JsNumber(52.0 + index * 0.01),
        "longitude" -> JsNumber(4.3 + index * 0.01)
      ),
      "tags" -> JsArray(JsString("load-generator")),
      "attributes" -> JsObject("floor" -> JsString((index % 5).toString))
    )
    sendWithRetry(HttpMethods.PUT, s"${options.baseUrl}/devices/$id", body).map(_ => ())

  /** Creates the campaign only if it does not exist, because a campaign cannot change. */
  private def ensureCampaign(options: Options, deviceIds: Seq[UUID], index: Int)(using
      system: ActorSystem[?]
  ): Future[Unit] =
    given ExecutionContext = system.executionContext
    val id = uuid(s"campaign-$index")
    val url = s"${options.baseUrl}/campaigns/$id"
    Http().singleRequest(HttpRequest(uri = url)).flatMap { response =>
      response.discardEntityBytes()
      if response.status == StatusCodes.NotFound then
        // Each device is in two campaigns, so that the campaign fan-out is visible.
        val members = deviceIds.zipWithIndex.collect {
          case (deviceId, i)
              if i % options.campaigns == index || (i + 1) % options.campaigns == index =>
            JsString(deviceId.toString)
        }
        val now = Instant.now().truncatedTo(ChronoUnit.SECONDS)
        val body = JsObject(
          "name" -> JsString(s"Campaign $index"),
          "startsAt" -> JsString(now.toString),
          "endsAt" -> JsString(now.plus(JDuration.ofDays(30)).toString),
          "deviceIds" -> JsArray(members.toVector)
        )
        sendWithRetry(HttpMethods.PUT, url, body).map(_ => ())
      else Future.unit
    }

  private def sendReadings(options: Options, deviceIds: Seq[UUID])(using
      system: ActorSystem[?]
  ): Future[Unit] =
    given ExecutionContext = system.executionContext
    val random = Random()
    val values = Array.tabulate(deviceIds.size, Metrics.size)((_, m) => Metrics(m).start)
    val requestsPerSecond = math.max(1, options.rate / ReadingsPerRequest)

    Source
      .fromIterator(() => Iterator.from(0))
      .throttle(requestsPerSecond, 1.second)
      .map { n =>
        val device = n % deviceIds.size
        val now = Instant.now().truncatedTo(ChronoUnit.MILLIS)
        val readings = (0 until ReadingsPerRequest).map { i =>
          val m = i % Metrics.size
          val metric = Metrics(m)
          // A random walk for each device and metric.
          values(device)(m) += (random.nextDouble() * 2 - 1) * metric.step
          JsObject(
            "metric" -> JsString(metric.name),
            "recordedAt" -> JsString(now.plusMillis(i / Metrics.size).toString),
            "value" -> JsNumber(
              BigDecimal(values(device)(m)).setScale(2, BigDecimal.RoundingMode.HALF_UP)
            ),
            "unit" -> JsString(metric.unit)
          )
        }
        (deviceIds(device), JsObject("readings" -> JsArray(readings.toVector)))
      }
      // While the service refuses writes, the generator continues to make readings at the same
      // rate. It keeps them, like a Kafka topic keeps messages while its consumers stop.
      .map { batch =>
        pending.incrementAndGet()
        batch
      }
      .buffer(MaxPendingBatches, OverflowStrategy.backpressure)
      .mapAsyncUnordered(RequestParallelism) { (deviceId, body) =>
        sendWithRetry(HttpMethods.POST, s"${options.baseUrl}/devices/$deviceId/readings", body)
          .map { ok =>
            pending.decrementAndGet()
            if ok then sent.addAndGet(ReadingsPerRequest) else 0L
          }
      }
      .runWith(Sink.ignore)
      .map(_ => ())

  /** Sends the request until the service accepts it. Gives `false` for a 4xx response. */
  private def sendWithRetry(method: HttpMethod, url: String, body: JsValue)(using
      system: ActorSystem[?]
  ): Future[Boolean] =
    given ExecutionContext = system.executionContext
    val request = HttpRequest(
      method,
      uri = url,
      entity = HttpEntity(ContentTypes.`application/json`, body.compactPrint)
    )

    def attempt(backoff: FiniteDuration): Future[Boolean] =
      Http()
        .singleRequest(request)
        .flatMap { response =>
          response.entity
            .toStrict(10.seconds)
            .map(entity => (response.status, entity.data.utf8String))
        }
        .transformWith {
          case scala.util.Success((status, _)) if status.isSuccess => Future.successful(true)
          case scala.util.Success((status, text)) if status.intValue < 500 =>
            failed.incrementAndGet()
            log.warn(s"$method $url gave $status: $text")
            Future.successful(false)
          case result =>
            retried.incrementAndGet()
            val reason = result.fold(e => e.getMessage, (status, _) => status.toString)
            log.debug(s"$method $url failed ($reason). Retry in $backoff")
            after(backoff)(attempt((backoff * 2).min(MaxBackoff)))
        }

    attempt(InitialBackoff)

  private def report(): Unit =
    log.info(
      s"readings sent: ${sent.get}, pending batches: ${pending.get}, " +
        s"retried requests: ${retried.get}, failed requests: ${failed.get}"
    )
