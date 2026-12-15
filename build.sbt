ThisBuild / scalaVersion := "3.9.0"
ThisBuild / organization := "com.lunatech"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Wunused:all")

val PekkoVersion = "2.0.0"
val PekkoHttpVersion = "2.0.1"
val PekkoConnectorsVersion = "2.0.0"
val LogbackVersion = "1.6.8"
val FlywayVersion = "13.14.0"
val ScalaTestVersion = "3.2.20"
val TestcontainersVersion = "2.0.5"

lazy val root = (project in file("."))
  .aggregate(service, loadGenerator)
  .settings(publish / skip := true)

lazy val service = (project in file("service"))
  .settings(
    name := "sensors-service",
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-actor-typed" % PekkoVersion,
      "org.apache.pekko" %% "pekko-stream" % PekkoVersion,
      "org.apache.pekko" %% "pekko-slf4j" % PekkoVersion,
      "org.apache.pekko" %% "pekko-http" % PekkoHttpVersion,
      "org.apache.pekko" %% "pekko-http-spray-json" % PekkoHttpVersion,
      "org.apache.pekko" %% "pekko-connectors-cassandra" % PekkoConnectorsVersion,
      "org.postgresql" % "postgresql" % "42.7.15",
      "org.scalikejdbc" %% "scalikejdbc" % "4.3.5",
      "com.zaxxer" % "HikariCP" % "7.1.0",
      "org.flywaydb" % "flyway-core" % FlywayVersion,
      "org.flywaydb" % "flyway-database-postgresql" % FlywayVersion,
      "ch.qos.logback" % "logback-classic" % LogbackVersion,
      "org.scalatest" %% "scalatest" % ScalaTestVersion % Test,
      "org.apache.pekko" %% "pekko-http-testkit" % PekkoHttpVersion % Test,
      "org.apache.pekko" %% "pekko-stream-testkit" % PekkoVersion % Test,
      "org.apache.pekko" %% "pekko-actor-testkit-typed" % PekkoVersion % Test,
      "org.testcontainers" % "testcontainers-cassandra" % TestcontainersVersion % Test,
      "org.testcontainers" % "testcontainers-postgresql" % TestcontainersVersion % Test
    ),
    // The tests apply the same CQL files as the cassandra-init container.
    Test / unmanagedResourceDirectories += (LocalRootProject / baseDirectory).value / "cassandra",
    Test / fork := true,
    Test / parallelExecution := false,
    // `sbt service/run` starts the service. The cutover jobs have their own main classes.
    Compile / run / mainClass := Some("com.lunatech.sensors.Main"),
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
