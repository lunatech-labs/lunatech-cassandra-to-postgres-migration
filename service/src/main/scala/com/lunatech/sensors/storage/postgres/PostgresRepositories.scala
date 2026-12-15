package com.lunatech.sensors.storage.postgres

import com.lunatech.sensors.storage.Repositories
import scalikejdbc.DataSourceConnectionPool

import java.time.Duration
import javax.sql.DataSource
import scala.concurrent.ExecutionContext

object PostgresRepositories:

  /** `blockingJdbc` must be the `blocking-jdbc-dispatcher`. See [[PostgresDb]]. */
  def apply(
      dataSource: DataSource,
      readingsRetention: Duration,
      blockingJdbc: ExecutionContext
  ): Repositories =
    val db = PostgresDb(DataSourceConnectionPool(dataSource), blockingJdbc)
    Repositories(
      devices = PostgresDeviceRepository(db),
      campaigns = PostgresCampaignRepository(db),
      readings = PostgresReadingRepository(db, readingsRetention)
    )
