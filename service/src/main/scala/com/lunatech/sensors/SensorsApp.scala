package com.lunatech.sensors

import com.lunatech.sensors.api.Routes
import com.lunatech.sensors.service.{SensorService, ServiceSettings}
import com.lunatech.sensors.storage.cassandra.CassandraRepositories
import com.lunatech.sensors.storage.postgres.{
  PartitionMaintenance,
  PostgresDatabase,
  PostgresRepositories
}
import com.lunatech.sensors.storage.{Storage, StorageMode, WriteMode}
import com.typesafe.config.Config
import org.apache.pekko.Done
import org.apache.pekko.actor.typed.{ActorSystem, DispatcherSelector}
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.stream.connectors.cassandra.CassandraSessionSettings
import org.apache.pekko.stream.connectors.cassandra.scaladsl.CassandraSessionRegistry
import org.slf4j.LoggerFactory

import java.time.Clock
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.DurationConverters.*
import scala.util.control.NonFatal

/** A started service. `stop` unbinds the HTTP port and terminates the actor system. */
final class RunningApp(val system: ActorSystem[Nothing], val binding: Http.ServerBinding):
  def port: Int = binding.localAddress.getPort

  def stop(): Future[Done] =
    given ExecutionContext = system.executionContext
    binding.unbind().flatMap { _ =>
      system.terminate()
      system.whenTerminated
    }

object SensorsApp:

  private val log = LoggerFactory.getLogger(getClass)

  /** Starts the service with a resolved config. Tests use this to start it in-process. */
  def start(config: Config): Future[RunningApp] =
    StorageMode.fromConfig(config.getConfig("storage")) match
      case Left(message) =>
        log.error(message)
        Future.failed(IllegalArgumentException(message))
      case Right(mode) => start(config, mode)

  private def start(config: Config, mode: StorageMode): Future[RunningApp] =
    given system: ActorSystem[Nothing] = ActorSystem(Behaviors.empty, "sensors", config)
    given ExecutionContext = system.executionContext
    val app = config.getConfig("app")
    val postgres = config.getConfig("postgres")

    val retention = app.getDuration("readings.retention")
    val clock = Clock.systemUTC()

    val blockingJdbc =
      system.dispatchers.lookup(DispatcherSelector.fromConfig("blocking-jdbc-dispatcher"))
    val dataSource = PostgresDatabase.dataSource(postgres)
    system.whenTerminated.onComplete(_ => dataSource.close())
    val maintenance = PartitionMaintenance(
      dataSource,
      retention,
      postgres.getInt("partition-maintenance.days-ahead")
    )

    val repositories = Storage.repositories(
      mode,
      cassandra = CassandraRepositories(
        CassandraSessionRegistry(system).sessionFor(CassandraSessionSettings()),
        retention,
        clock
      ),
      postgres = PostgresRepositories(dataSource, retention, blockingJdbc)
    )
    val service = SensorService(repositories, ServiceSettings(retention), clock)
    val routes = Routes(service, mode)
    log.info(s"Storage mode: $mode")
    if mode.writeMode == WriteMode.Postgres then
      log.warn(
        "Cassandra no longer receives writes. From now on, a rollback to Cassandra loses data."
      )

    val started =
      for
        _ <- Future {
          if postgres.getBoolean("migrate-on-start") then PostgresDatabase.migrate(dataSource)
          try maintenance.run()
          catch case NonFatal(e) => log.error("Readings partition maintenance failed", e)
        }(using blockingJdbc)
        _ = maintenance.schedule(
          postgres.getDuration("partition-maintenance.interval").toScala,
          blockingJdbc
        )
        binding <- Http()
          .newServerAt(app.getString("http.host"), app.getInt("http.port"))
          .bind(routes.route)
      yield RunningApp(system, binding)

    started.recoverWith { case NonFatal(e) =>
      system.terminate()
      Future.failed(e)
    }
