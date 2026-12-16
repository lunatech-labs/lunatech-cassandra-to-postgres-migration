ThisBuild / scalaVersion := "3.9.0"
ThisBuild / organization := "com.lunatech"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Wunused:all")

// Each module starts its own test containers, so the modules run their tests one at a time.
Global / concurrentRestrictions += Tags.limit(Tags.Test, 1)

val PekkoVersion = "2.0.0"
val PekkoHttpVersion = "2.0.1"
val PekkoConnectorsVersion = "2.0.0"
val LogbackVersion = "1.6.8"
val FlywayVersion = "13.14.0"
val ScalaTestVersion = "3.2.20"
val TestcontainersVersion = "2.0.5"

val forkedTests = Seq(Test / fork := true, Test / parallelExecution := false)

lazy val root = (project in file("."))
  .aggregate(persistence, persistenceCassandra, persistencePostgres, cutover, service, loadGenerator)
  .settings(publish / skip := true)

/** The persistence abstraction: the domain types and the repository traits. */
lazy val persistence = (project in file("persistence"))
  .settings(
    name := "sensors-persistence",
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-actor" % PekkoVersion,
      "org.scalatest" %% "scalatest" % ScalaTestVersion % Test,
      "ch.qos.logback" % "logback-classic" % LogbackVersion % Test
    )
  )

/** The Cassandra implementation of the persistence abstraction, and the CQL schema. */
lazy val persistenceCassandra = Project("persistence-cassandra", file("persistence-cassandra"))
  .dependsOn(persistence % "compile->compile;test->test")
  .settings(
    name := "sensors-persistence-cassandra",
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-actor-typed" % PekkoVersion,
      "org.apache.pekko" %% "pekko-stream" % PekkoVersion,
      "org.apache.pekko" %% "pekko-connectors-cassandra" % PekkoConnectorsVersion,
      "org.testcontainers" % "testcontainers-cassandra" % TestcontainersVersion % Test
    ),
    forkedTests
  )

/** The Postgres implementation of the persistence abstraction, and the Flyway migrations. */
lazy val persistencePostgres = Project("persistence-postgres", file("persistence-postgres"))
  .dependsOn(persistence % "compile->compile;test->test")
  .settings(
    name := "sensors-persistence-postgres",
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-actor-typed" % PekkoVersion,
      "org.postgresql" % "postgresql" % "42.7.15",
      "org.scalikejdbc" %% "scalikejdbc" % "4.3.5",
      "com.zaxxer" % "HikariCP" % "7.1.0",
      "org.flywaydb" % "flyway-core" % FlywayVersion,
      "org.flywaydb" % "flyway-database-postgresql" % FlywayVersion,
      "org.testcontainers" % "testcontainers-postgresql" % TestcontainersVersion % Test
    ),
    forkedTests
  )

/** The one-off jobs of the cutover: they copy the data and compare the stores. */
lazy val cutover = (project in file("cutover"))
  .dependsOn(
    persistenceCassandra % "compile->compile;test->test",
    persistencePostgres % "compile->compile;test->test"
  )
  .settings(
    name := "sensors-cutover",
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-slf4j" % PekkoVersion,
      "ch.qos.logback" % "logback-classic" % LogbackVersion
    ),
    forkedTests,
    run / fork := true
  )

/** The HTTP routes and the business rules. It knows only the persistence abstraction, except in
  * `SensorsApp`, which selects the implementation.
  */
lazy val service = (project in file("service"))
  .dependsOn(
    persistence,
    persistenceCassandra % "compile->compile;test->test",
    persistencePostgres % "compile->compile;test->test"
  )
  .settings(
    name := "sensors-service",
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-actor-typed" % PekkoVersion,
      "org.apache.pekko" %% "pekko-stream" % PekkoVersion,
      "org.apache.pekko" %% "pekko-slf4j" % PekkoVersion,
      "org.apache.pekko" %% "pekko-http" % PekkoHttpVersion,
      "org.apache.pekko" %% "pekko-http-spray-json" % PekkoHttpVersion,
      "ch.qos.logback" % "logback-classic" % LogbackVersion,
      "org.apache.pekko" %% "pekko-http-testkit" % PekkoHttpVersion % Test,
      "org.apache.pekko" %% "pekko-stream-testkit" % PekkoVersion % Test,
      "org.apache.pekko" %% "pekko-actor-testkit-typed" % PekkoVersion % Test
    ),
    forkedTests,
    run / fork := true,
    run / connectInput := true
  )

lazy val loadGenerator = Project("load-generator", file("load-generator"))
  .settings(
    name := "sensors-load-generator",
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-actor-typed" % PekkoVersion,
      "org.apache.pekko" %% "pekko-stream" % PekkoVersion,
      "org.apache.pekko" %% "pekko-slf4j" % PekkoVersion,
      "org.apache.pekko" %% "pekko-http" % PekkoHttpVersion,
      "org.apache.pekko" %% "pekko-http-spray-json" % PekkoHttpVersion,
      "ch.qos.logback" % "logback-classic" % LogbackVersion
    ),
    run / fork := true
  )
