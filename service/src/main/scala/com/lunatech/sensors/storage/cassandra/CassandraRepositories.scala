package com.lunatech.sensors.storage.cassandra

import com.lunatech.sensors.storage.Repositories
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.stream.connectors.cassandra.scaladsl.CassandraSession

import java.time.{Clock, Duration}

object CassandraRepositories:

  def apply(session: CassandraSession, readingsRetention: Duration, clock: Clock)(using
      system: ActorSystem[?]
  ): Repositories =
    given scala.concurrent.ExecutionContext = system.executionContext
    val campaigns = CassandraCampaignRepository(session)
    Repositories(
      devices = CassandraDeviceRepository(session),
      campaigns = campaigns,
      readings = CassandraReadingRepository(session, campaigns, readingsRetention, clock)
    )
