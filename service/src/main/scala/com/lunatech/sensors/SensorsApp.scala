package com.lunatech.sensors

import com.lunatech.sensors.api.Routes
import com.lunatech.sensors.service.{SensorService, ServiceSettings}
import com.lunatech.sensors.storage.cassandra.CassandraRepositories
import com.typesafe.config.Config
import org.apache.pekko.Done
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.stream.connectors.cassandra.CassandraSessionSettings
import org.apache.pekko.stream.connectors.cassandra.scaladsl.CassandraSessionRegistry

import java.time.Clock
import scala.concurrent.{ExecutionContext, Future}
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

  /** Starts the service with a resolved config. Tests use this to start it in-process. */
  def start(config: Config): Future[RunningApp] =
    given system: ActorSystem[Nothing] = ActorSystem(Behaviors.empty, "sensors", config)
    given ExecutionContext = system.executionContext
    val app = config.getConfig("app")

    val retention = app.getDuration("readings.retention")
    val clock = Clock.systemUTC()

    val session = CassandraSessionRegistry(system).sessionFor(CassandraSessionSettings())
    val repositories = CassandraRepositories(session, retention, clock)
    val service = SensorService(repositories, ServiceSettings(retention), clock)
    val routes = Routes(service)

    Http()
      .newServerAt(app.getString("http.host"), app.getInt("http.port"))
      .bind(routes.route)
      .map(binding => RunningApp(system, binding))
      .recoverWith { case NonFatal(e) =>
        system.terminate()
        Future.failed(e)
      }
