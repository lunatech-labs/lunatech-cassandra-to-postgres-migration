package com.lunatech.sensors

import com.typesafe.config.ConfigFactory
import org.slf4j.LoggerFactory

import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.control.NonFatal

object Main:

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit =
    try
      val app = Await.result(SensorsApp.start(ConfigFactory.load()), 60.seconds)
      log.info(s"Sensors service listens on port ${app.port}")
      Await.result(app.system.whenTerminated, Duration.Inf)
    catch
      case NonFatal(e) =>
        log.error("The service did not start", e)
        sys.exit(1)
