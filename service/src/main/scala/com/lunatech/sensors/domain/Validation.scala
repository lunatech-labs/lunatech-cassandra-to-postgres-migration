package com.lunatech.sensors.domain

import java.time.{Duration, Instant}

/** Business rules on request bodies and query parameters. Each function gives the first error. */
object Validation:

  val MaxReadingsPerBatch = 500
  val DefaultReadingsLimit = 1000
  val MaxReadingsLimit = 10000
  val DefaultReadingsWindow: Duration = Duration.ofHours(24)
  val MaxClockSkew: Duration = Duration.ofMinutes(5)
  val MaxCampaignStartInPast: Duration = Duration.ofMinutes(1)

  def device(input: DeviceInput): Either[String, DeviceInput] =
    for
      _ <- nonBlank("name", input.name)
      _ <- nonBlank("model", input.model)
      _ <- input.location.fold(Right(()))(location)
      _ <- check(input.tags.forall(_.trim.nonEmpty), "tags must not contain blank values")
      _ <- check(input.attributes.keys.forall(_.trim.nonEmpty), "attribute keys must not be blank")
    yield input

  private def location(location: GeoLocation): Either[String, Unit] =
    for
      _ <- check(
        location.latitude >= -90 && location.latitude <= 90,
        "latitude must be between -90 and 90"
      )
      _ <- check(
        location.longitude >= -180 && location.longitude <= 180,
        "longitude must be between -180 and 180"
      )
      _ <- check(location.altitudeM.forall(_.isFinite), "altitudeM must be a finite number")
    yield ()

  /** The rules that apply to every campaign body, also to an idempotent retry. */
  def campaign(input: CampaignInput): Either[String, CampaignInput] =
    for
      _ <- nonBlank("name", input.name)
      _ <- check(input.endsAt.isAfter(input.startsAt), "endsAt must be after startsAt")
      _ <- check(input.deviceIds.nonEmpty, "deviceIds must not be empty")
    yield input

  /** The rule that applies only when the campaign does not exist yet. */
  def campaignStart(input: CampaignInput, now: Instant): Either[String, CampaignInput] =
    check(
      !input.startsAt.isBefore(now.minus(MaxCampaignStartInPast)),
      "startsAt must not be more than 1 minute in the past"
    ).map(_ => input)

  def readings(
      inputs: Seq[ReadingInput],
      now: Instant,
      retention: Duration
  ): Either[String, Seq[ReadingInput]] =
    val oldest = now.minus(retention)
    val newest = now.plus(MaxClockSkew)
    for
      _ <- check(
        inputs.nonEmpty && inputs.size <= MaxReadingsPerBatch,
        s"a batch must contain 1 to $MaxReadingsPerBatch readings"
      )
      _ <- inputs.foldLeft[Either[String, Unit]](Right(())) { (acc, r) =>
        for
          _ <- acc
          _ <- nonBlank("metric", r.metric)
          _ <- nonBlank("unit", r.unit)
          _ <- check(r.value.isFinite, "value must be a finite number")
          _ <- check(
            !r.recordedAt.isBefore(oldest),
            s"recordedAt ${r.recordedAt} is older than the retention of $retention"
          )
          _ <- check(
            !r.recordedAt.isAfter(newest),
            s"recordedAt ${r.recordedAt} is more than 5 minutes in the future"
          )
        yield ()
      }
      _ <- check(
        inputs.map(r => (r.recordedAt, r.metric)).distinct.size == inputs.size,
        "a batch must not contain two readings with the same recordedAt and metric"
      )
    yield inputs

  def readingsQuery(
      from: Option[Instant],
      to: Option[Instant],
      limit: Option[Int],
      now: Instant
  ): Either[String, ReadingsQuery] =
    val end = to.getOrElse(now)
    val start = from.getOrElse(end.minus(DefaultReadingsWindow))
    val max = limit.getOrElse(DefaultReadingsLimit)
    for
      _ <- check(start.isBefore(end), "from must be before to")
      _ <- check(
        max >= 1 && max <= MaxReadingsLimit,
        s"limit must be between 1 and $MaxReadingsLimit"
      )
    yield ReadingsQuery(start, end, max)

  private def nonBlank(field: String, value: String): Either[String, Unit] =
    check(value.trim.nonEmpty, s"$field must not be blank")

  private def check(condition: Boolean, message: => String): Either[String, Unit] =
    Either.cond(condition, (), message)
