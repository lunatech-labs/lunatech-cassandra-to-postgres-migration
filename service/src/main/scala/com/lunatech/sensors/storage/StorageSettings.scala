package com.lunatech.sensors.storage

import com.typesafe.config.Config

enum Store:
  case Cassandra, Postgres

/** The store of the service, and whether it accepts writes. */
final case class StorageSettings(store: Store, readOnly: Boolean)

object StorageSettings:

  def fromConfig(config: Config): Either[String, StorageSettings] =
    val value = config.getString("store")
    Store.values
      .find(_.toString.toLowerCase == value)
      .toRight(s"Invalid store '$value'. Use cassandra or postgres.")
      .map(store => StorageSettings(store, config.getBoolean("read-only")))
