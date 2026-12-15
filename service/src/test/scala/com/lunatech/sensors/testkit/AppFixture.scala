package com.lunatech.sensors.testkit

import com.lunatech.sensors.RunningApp
import com.typesafe.config.{Config, ConfigFactory}

/** Starts the service in-process on a free port, with one storage set-up.
  *
  * The acceptance suite only knows this trait, so the same suite can run against each storage.
  */
trait AppFixture:

  /** A short description of the storage, for the test report. */
  def name: String

  /** Starts the service. `overrides` has priority over the config of the fixture. */
  def start(overrides: Config = ConfigFactory.empty()): RunningApp

  /** Starts the service with a storage that it cannot reach. */
  def startWithUnavailableStorage(): RunningApp
