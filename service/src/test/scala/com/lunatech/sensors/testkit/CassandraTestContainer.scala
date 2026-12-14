package com.lunatech.sensors.testkit

import org.testcontainers.cassandra.CassandraContainer
import org.testcontainers.utility.DockerImageName

/** One Cassandra container for the whole test run. It applies the same CQL file as Docker Compose.
  */
object CassandraTestContainer:

  private lazy val container: CassandraContainer =
    val c = CassandraContainer(DockerImageName.parse("cassandra:5.0.9"))
      .withInitScript("schema/001_init.cql")
    c.start()
    c

  def contactPoint: String =
    s"${container.getHost}:${container.getMappedPort(9042)}"
