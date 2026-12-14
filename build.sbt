ThisBuild / scalaVersion := "3.9.0"
ThisBuild / organization := "com.lunatech"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Wunused:all")

val PekkoVersion = "2.0.0"
val PekkoHttpVersion = "2.0.1"
val PekkoConnectorsVersion = "2.0.0"
val LogbackVersion = "1.6.8"

lazy val root = (project in file("."))
  .aggregate(service)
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
      "ch.qos.logback" % "logback-classic" % LogbackVersion
    ),
    run / fork := true,
    run / connectInput := true
  )
