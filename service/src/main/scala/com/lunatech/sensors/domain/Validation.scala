package com.lunatech.sensors.domain

import java.time.{Duration, Instant}

/** The rules that the migration depends on. Each function gives the first error. */
object Validation:

  val MaxReadingsPerBatch = 500
  val DefaultReadingsWindow: Duration = Duration.ofHours(24)
  val MaxClockSkew: Duration = Duration.ofMinutes(5)
  val MaxCampaignStartInPast: Duration = Duration.ofMinutes(1)

  /** The rule that applies to each campaign body, also to a retry. */
  def campaign(input: CampaignInput): Either[String, CampaignInput] =
    Either.cond(input.endsAt.isAfter(input.startsAt), input, "endsAt must be after startsAt")

  /** A new campaign must not start in the past. The rule came from the Cassandra fan-out, which
    * copied a reading to a campaign only if the campaign existed. The API keeps the rule, so that
    * its behaviour does not change.
    */
  def campaignStart(input: CampaignInput, now: Instant): Either[String, CampaignInput] =
    Either.cond(
      !input.startsAt.isBefore(now.minus(MaxCampaignStartInPast)),
      input,
      "startsAt must not be more than 1 minute in the past"
    )

  /** A reading must be inside the retention: Postgres has partitions only for this window. */
  def readings(
      inputs: Seq[ReadingInput],
      now: Instant,
      retention: Duration
  ): Either[String, Seq[ReadingInput]] =
    val oldest = now.minus(retention)
    val newest = now.plus(MaxClockSkew)
    if inputs.isEmpty || inputs.size > MaxReadingsPerBatch then
      Left(s"a batch must contain 1 to $MaxReadingsPerBatch readings")
    else
      inputs.find(r => r.recordedAt.isBefore(oldest) || r.recordedAt.isAfter(newest)) match
        case Some(r) =>
          Left(s"recordedAt ${r.recordedAt} is older than the retention or too far in the future")
        case None => Right(inputs)

  /** By default, the last 24 hours. */
  def readingsQuery(
      from: Option[Instant],
      to: Option[Instant],
      now: Instant
  ): Either[String, ReadingsQuery] =
    val end = to.getOrElse(now)
    val start = from.getOrElse(end.minus(DefaultReadingsWindow))
    Either.cond(start.isBefore(end), ReadingsQuery(start, end), "from must be before to")
