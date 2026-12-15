package com.lunatech.sensors.api

import com.lunatech.sensors.api.JsonFormats.given
import com.lunatech.sensors.domain.{CampaignInput, DeviceInput, ReadingsQuery, Validation}
import com.lunatech.sensors.service.{SensorService, ServiceError}
import com.lunatech.sensors.storage.{StorageSettings, StorageUnavailableException}
import org.apache.pekko.http.scaladsl.model.*
import org.apache.pekko.http.scaladsl.server.*
import org.apache.pekko.http.scaladsl.server.Directives.*
import org.apache.pekko.http.scaladsl.unmarshalling.Unmarshaller
import org.slf4j.LoggerFactory
import spray.json.*

import java.time.Instant
import java.time.format.DateTimeParseException
import java.time.temporal.ChronoUnit
import scala.concurrent.Future
import scala.util.control.NonFatal

final class Routes(service: SensorService, storage: StorageSettings):

  private val log = LoggerFactory.getLogger(getClass)

  private given Unmarshaller[String, Instant] = Unmarshaller.strict { text =>
    try Instant.parse(text).truncatedTo(ChronoUnit.MILLIS)
    catch case e: DateTimeParseException => throw IllegalArgumentException(e.getMessage, e)
  }

  /** The storage is the only source of failed futures, so a failure gives 503. The client then
    * retries. This is safe because all writes are idempotent.
    */
  private val exceptionHandler = ExceptionHandler {
    case e: StorageUnavailableException =>
      // An expected refusal, for example in read-only mode: there is no fault to investigate.
      extractRequest { request =>
        log.debug(s"${request.method.value} ${request.uri.path}: ${e.getMessage}")
        errorResponse(StatusCodes.ServiceUnavailable, "storage_unavailable", e.getMessage)
      }
    case NonFatal(e) =>
      extractRequest { request =>
        log.error(s"Storage failure on ${request.method.value} ${request.uri.path}", e)
        errorResponse(
          StatusCodes.ServiceUnavailable,
          "storage_unavailable",
          "the storage is not available"
        )
      }
  }

  private val rejectionHandler = RejectionHandler
    .newBuilder()
    .handle { case MalformedRequestContentRejection(message, _) =>
      errorResponse(StatusCodes.BadRequest, "validation_failed", message)
    }
    .handle { case MalformedQueryParamRejection(name, message, _) =>
      errorResponse(
        StatusCodes.BadRequest,
        "validation_failed",
        s"invalid parameter '$name': $message"
      )
    }
    .handleNotFound(errorResponse(StatusCodes.NotFound, "not_found", "the resource does not exist"))
    .result()

  val route: Route =
    handleExceptions(exceptionHandler) {
      handleRejections(rejectionHandler) {
        concat(
          path("health")(get(complete(health()))),
          pathPrefix("devices" / JavaUUID) { deviceId =>
            concat(
              pathEnd {
                put(
                  entity(as[DeviceInput])(input =>
                    respond(service.putDevice(deviceId, input))(identity)
                  )
                )
              },
              path("readings") {
                concat(
                  post {
                    entity(as[ReadingsBatch]) { batch =>
                      onSuccess(service.addReadings(deviceId, batch.readings)) {
                        case Right(count) =>
                          complete(StatusCodes.Accepted, JsObject("accepted" -> JsNumber(count)))
                        case Left(error) => fail(error)
                      }
                    }
                  },
                  get(
                    readingsQuery(q =>
                      respond(service.deviceReadings(deviceId, q))(ReadingsPage(_))
                    )
                  )
                )
              }
            )
          },
          pathPrefix("campaigns" / JavaUUID) { campaignId =>
            concat(
              pathEnd {
                put(
                  entity(as[CampaignInput])(input =>
                    respond(service.putCampaign(campaignId, input))(identity)
                  )
                )
              },
              path("readings") {
                get(
                  readingsQuery(q =>
                    respond(service.campaignReadings(campaignId, q))(ReadingsPage(_))
                  )
                )
              }
            )
          }
        )
      }
    }

  private def health(): JsValue =
    Health("ok", storage.store.toString.toLowerCase, storage.readOnly).toJson

  private def readingsQuery(inner: ReadingsQuery => Route): Route =
    parameters("from".as[Instant].optional, "to".as[Instant].optional) { (from, to) =>
      Validation.readingsQuery(from, to, service.now()) match
        case Right(query)  => inner(query)
        case Left(message) => fail(ServiceError.ValidationFailed(message))
    }

  private def respond[A, B: JsonWriter](
      result: Future[Either[ServiceError, A]]
  )(body: A => B): Route =
    onSuccess(result) {
      case Right(value) => complete(StatusCodes.OK, body(value).toJson)
      case Left(error)  => fail(error)
    }

  private def fail(error: ServiceError): Route = error match
    case ServiceError.ValidationFailed(message) =>
      errorResponse(StatusCodes.BadRequest, "validation_failed", message)
    case ServiceError.NotFound(message) => errorResponse(StatusCodes.NotFound, "not_found", message)
    case ServiceError.Conflict(message) => errorResponse(StatusCodes.Conflict, "conflict", message)

  private def errorResponse(status: StatusCode, code: String, message: String): Route =
    complete(status, ErrorResponse(code, message).toJson)
