package com.lunatech.sensors.cutover

import com.datastax.oss.driver.api.core.cql.SimpleStatement
import com.lunatech.sensors.storage.postgres.PostgresDb
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.stream.connectors.cassandra.scaladsl.{CassandraSession, CassandraSource}
import scalikejdbc.*

import java.time.{Clock, Duration, Instant}
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** The row count of one table in each store. */
final case class Comparison(table: String, cassandra: Long, postgres: Long):
  def matches: Boolean = cassandra == postgres

/** Counts the rows in the two stores after the copy. During the write freeze, Cassandra does not
  * change, so the counts must be equal.
  *
  * Readings expire in Cassandra while the counts run. So the readings count leaves out the readings
  * that are close to the end of the retention.
  */
final class Verification(
    session: CassandraSession,
    db: PostgresDb,
    retention: Duration,
    clock: Clock
)(using system: ActorSystem[?]):

  private given ExecutionContext = system.executionContext

  def run(): Future[Seq[Comparison]] =
    val margin =
      if retention.compareTo(Duration.ofMinutes(2)) < 0 then retention.dividedBy(2)
      else Duration.ofMinutes(1)
    val since = clock.instant().minus(retention).plus(margin)
    for
      deviceIds <- CassandraSource(statement("SELECT device_id FROM devices"))(using session)
        .map(_.getUuid("device_id"))
        .runFold(Vector.empty[UUID])(_ :+ _)
      campaignSizes <- CassandraSource(statement("SELECT device_ids FROM campaigns"))(using session)
        .map(_.getSet("device_ids", classOf[UUID]).size.toLong)
        .runFold(Vector.empty[Long])(_ :+ _)
      cassandraReadings <- countCassandraReadings(deviceIds, since)
      postgres <- db.readOnly { implicit s =>
        def count(sql: SQL[Nothing, NoExtractor]): Long = sql.map(_.long(1)).single.apply().get
        (
          count(sql"SELECT count(*) FROM devices"),
          count(sql"SELECT count(*) FROM campaigns"),
          count(sql"SELECT count(*) FROM campaign_devices"),
          count(sql"SELECT count(*) FROM readings WHERE recorded_at >= $since")
        )
      }
    yield Seq(
      Comparison("devices", deviceIds.size.toLong, postgres._1),
      Comparison("campaigns", campaignSizes.size.toLong, postgres._2),
      Comparison("campaign devices", campaignSizes.sum, postgres._3),
      Comparison(s"readings recorded since $since", cassandraReadings, postgres._4)
    )

  /** One query for each device: Cassandra counts fast inside one partition. */
  private def countCassandraReadings(deviceIds: Seq[UUID], since: Instant): Future[Long] =
    session
      .prepare(
        "SELECT count(*) FROM readings_by_device WHERE device_id = ? AND recorded_at >= ?"
      )
      .flatMap { prepared =>
        Future
          .traverse(deviceIds) { id =>
            session.selectOne(prepared.bind(id, since)).map(_.fold(0L)(_.getLong(0)))
          }
          .map(_.sum)
      }

  private def statement(cql: String) = SimpleStatement.newInstance(cql).setPageSize(500)
