package com.lunatech.sensors.storage

import com.typesafe.config.ConfigFactory
import org.scalatest.EitherValues
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class StorageSettingsSpec extends AnyWordSpec with Matchers with EitherValues:

  private def settings(store: String, readOnly: Boolean = false) =
    StorageSettings.fromConfig(ConfigFactory.parseString(s"store = $store\nread-only = $readOnly"))

  "StorageSettings.fromConfig" should {
    "accept each store" in {
      settings("cassandra").value shouldBe StorageSettings(Store.Cassandra, readOnly = false)
      settings("postgres", readOnly = true).value shouldBe StorageSettings(
        Store.Postgres,
        readOnly = true
      )
    }
    "refuse an unknown store" in {
      settings("mysql").left.value should include("Invalid store")
    }
  }
