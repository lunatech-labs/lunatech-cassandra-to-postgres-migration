package com.lunatech.sensors.storage.postgres

import scalikejdbc.*

import java.time.{Instant, OffsetDateTime}
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** Runs ScalikeJDBC sessions on the blocking JDBC dispatcher.
  *
  * JDBC calls block their thread until Postgres answers. They must not run on the default
  * dispatcher of Pekko, which runs the HTTP server: a few slow queries would stop all requests.
  * `blocking-jdbc-dispatcher` has as many threads as the connection pool has connections.
  */
final class PostgresDb(pool: ConnectionPool, blockingJdbc: ExecutionContext):

  def readOnly[A](f: DBSession => A): Future[A] =
    Future(DB(pool.borrow()).readOnly(f))(using blockingJdbc)

  def localTx[A](f: DBSession => A): Future[A] =
    Future(DB(pool.borrow()).localTx(f))(using blockingJdbc)

/** Mappings between Scala types and Postgres types.
  *
  * The `sql` interpolation binds most values (`UUID`, `Instant`, `String`, `Double`) by their
  * runtime type. Arrays need an explicit binder.
  */
object PostgresBinders:

  /** Binds a set as a `text[]`. */
  def textArray(values: Set[String]): ParameterBinder =
    ParameterBinder(
      values,
      (statement, index) =>
        statement.setArray(index, statement.getConnection.createArrayOf("text", values.toArray))
    )

  extension (rs: WrappedResultSet)
    def uuid(column: String): UUID = rs.underlying.getObject(column, classOf[UUID])

    def instant(column: String): Instant =
      rs.underlying.getObject(column, classOf[OffsetDateTime]).toInstant

    def textSet(column: String): Set[String] =
      rs.underlying.getArray(column).getArray.asInstanceOf[Array[String]].toSet
