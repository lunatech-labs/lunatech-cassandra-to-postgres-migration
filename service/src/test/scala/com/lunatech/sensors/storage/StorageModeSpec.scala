package com.lunatech.sensors.storage

import com.typesafe.config.ConfigFactory
import org.scalatest.EitherValues
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class StorageModeSpec extends AnyWordSpec with Matchers with EitherValues:

  private def mode(writeMode: String, readFrom: String) =
    StorageMode.fromConfig(
      ConfigFactory.parseString(s"write-mode = $writeMode\nread-from = $readFrom")
    )

  "StorageMode.fromConfig" should {
    "accept each valid mode" in {
      mode("cassandra", "cassandra").value shouldBe StorageMode(
        WriteMode.Cassandra,
        ReadFrom.Cassandra
      )
      mode("dual", "cassandra").value shouldBe StorageMode(WriteMode.Dual, ReadFrom.Cassandra)
      mode("dual", "postgres").value shouldBe StorageMode(WriteMode.Dual, ReadFrom.Postgres)
      mode("postgres", "postgres").value shouldBe StorageMode(WriteMode.Postgres, ReadFrom.Postgres)
    }
    "refuse a mode that is not in the migration order" in {
      mode("postgres", "cassandra").left.value should include("Invalid storage mode")
      mode("cassandra", "postgres").left.value should include("valid modes")
    }
    "refuse an unknown value" in {
      mode("both", "cassandra").left.value should include("write-mode")
      mode("dual", "mysql").left.value should include("read-from")
    }
  }
