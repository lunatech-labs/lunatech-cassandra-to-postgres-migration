package com.lunatech.sensors.api

import com.lunatech.sensors.domain.*
import org.apache.pekko.http.scaladsl.marshallers.sprayjson.SprayJsonSupport
import spray.json.*

import java.time.Instant
import java.time.format.DateTimeParseException
import java.time.temporal.ChronoUnit
import java.util.UUID

final case class ErrorResponse(error: String, message: String)
final case class ReadingsBatch(readings: Seq[ReadingInput])
final case class ReadingsPage(readings: Seq[Reading])
final case class CampaignList(campaigns: Seq[CampaignSummary])
final case class Health(status: String, writeMode: String, readFrom: String)

object JsonFormats extends SprayJsonSupport with DefaultJsonProtocol:

  /** Cassandra stores milliseconds and Postgres stores microseconds. The API keeps milliseconds, so
    * that the two stores give the same values.
    */
  given instantFormat: JsonFormat[Instant] with
    def write(instant: Instant): JsValue = JsString(instant.truncatedTo(ChronoUnit.MILLIS).toString)
    def read(json: JsValue): Instant = json match
      case JsString(text) =>
        try Instant.parse(text).truncatedTo(ChronoUnit.MILLIS)
        catch case e: DateTimeParseException => deserializationError(s"invalid instant '$text'", e)
      case other => deserializationError(s"expected an ISO-8601 instant, got $other")

  given uuidFormat: JsonFormat[UUID] with
    def write(uuid: UUID): JsValue = JsString(uuid.toString)
    def read(json: JsValue): UUID = json match
      case JsString(text) =>
        try UUID.fromString(text)
        catch case e: IllegalArgumentException => deserializationError(s"invalid UUID '$text'", e)
      case other => deserializationError(s"expected a UUID, got $other")

  /** Sets are written in sorted order, so that the JSON does not depend on the store. */
  given stringSetFormat: JsonFormat[Set[String]] with
    def write(values: Set[String]): JsValue = JsArray(values.toVector.sorted.map(JsString(_)))
    def read(json: JsValue): Set[String] = json.convertTo[Vector[String]].toSet

  given uuidSetFormat: JsonFormat[Set[UUID]] with
    def write(values: Set[UUID]): JsValue = JsArray(
      values.toVector.map(_.toString).sorted.map(JsString(_))
    )
    def read(json: JsValue): Set[UUID] = json.convertTo[Vector[UUID]].toSet

  given geoLocationFormat: RootJsonFormat[GeoLocation] = jsonFormat3(GeoLocation.apply)
  given deviceFormat: RootJsonFormat[Device] = jsonFormat8(Device.apply)
  given campaignFormat: RootJsonFormat[Campaign] = jsonFormat6(Campaign.apply)
  given campaignSummaryFormat: RootJsonFormat[CampaignSummary] = jsonFormat4(CampaignSummary.apply)
  given readingFormat: RootJsonFormat[Reading] = jsonFormat5(Reading.apply)

  /** `tags` and `attributes` are optional in the request body. */
  given deviceInputFormat: RootJsonFormat[DeviceInput] with
    def write(input: DeviceInput): JsValue = JsObject(
      "name" -> input.name.toJson,
      "model" -> input.model.toJson,
      "location" -> input.location.toJson,
      "tags" -> input.tags.toJson,
      "attributes" -> input.attributes.toJson
    )
    def read(json: JsValue): DeviceInput =
      val fields = json.asJsObject("expected a JSON object").fields
      def required[A: JsonReader](name: String): A =
        fields.get(name).filterNot(_ == JsNull) match
          case Some(value) => value.convertTo[A]
          case None        => deserializationError(s"missing field '$name'")
      def optional[A: JsonReader](name: String): Option[A] =
        fields.get(name).filterNot(_ == JsNull).map(_.convertTo[A])
      DeviceInput(
        name = required[String]("name"),
        model = required[String]("model"),
        location = optional[GeoLocation]("location"),
        tags = optional[Set[String]]("tags").getOrElse(Set.empty),
        attributes = optional[Map[String, String]]("attributes").getOrElse(Map.empty)
      )

  given campaignInputFormat: RootJsonFormat[CampaignInput] = jsonFormat4(CampaignInput.apply)
  given readingInputFormat: RootJsonFormat[ReadingInput] = jsonFormat4(ReadingInput.apply)
  given readingsBatchFormat: RootJsonFormat[ReadingsBatch] = jsonFormat1(ReadingsBatch.apply)
  given readingsPageFormat: RootJsonFormat[ReadingsPage] = jsonFormat1(ReadingsPage.apply)
  given campaignListFormat: RootJsonFormat[CampaignList] = jsonFormat1(CampaignList.apply)
  given errorResponseFormat: RootJsonFormat[ErrorResponse] = jsonFormat2(ErrorResponse.apply)
  given healthFormat: RootJsonFormat[Health] = jsonFormat3(Health.apply)
