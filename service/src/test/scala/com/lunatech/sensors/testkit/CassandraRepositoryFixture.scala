package com.lunatech.sensors.testkit

import com.lunatech.sensors.storage.cassandra.CassandraRepositories
import com.typesafe.config.ConfigFactory
import org.apache.pekko.Done
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.stream.connectors.cassandra.CassandraSessionSettings
import org.apache.pekko.stream.connectors.cassandra.scaladsl.CassandraSessionRegistry

import java.time.{Clock, Duration}

object CassandraRepositoryFixture extends RepositoryFixture:

  val name = "Cassandra"

  def start(readingsRetention: Duration): RepositoryHandle =
    val config = ConfigFactory
      .parseString(
        s"""datastax-java-driver.basic.contact-points = ["${CassandraTestContainer.contactPoint}"]"""
      )
      .withFallback(ConfigFactory.load())
    given system: ActorSystem[Nothing] =
      ActorSystem(Behaviors.empty, "cassandra-repositories", config)
    val session = CassandraSessionRegistry(system).sessionFor(CassandraSessionSettings())
    val repositories = CassandraRepositories(session, readingsRetention, Clock.systemUTC())
    RepositoryHandle(
      repositories,
      () =>
        system.terminate()
        system.whenTerminated.map(_ => Done)(using system.executionContext)
    )
