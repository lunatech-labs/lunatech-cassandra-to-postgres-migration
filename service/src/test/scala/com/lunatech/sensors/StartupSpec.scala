package com.lunatech.sensors

import com.typesafe.config.ConfigFactory
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class StartupSpec extends AnyWordSpec with Matchers with ScalaFutures:

  "The service" should {
    "refuse to start with an invalid storage mode" in {
      val config = ConfigFactory
        .parseString("storage.write-mode = postgres\nstorage.read-from = cassandra")
        .withFallback(ConfigFactory.load())
      val failure = SensorsApp.start(config).failed.futureValue
      failure shouldBe an[IllegalArgumentException]
      failure.getMessage should include("Invalid storage mode")
    }
  }
