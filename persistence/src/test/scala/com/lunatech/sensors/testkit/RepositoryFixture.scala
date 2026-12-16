package com.lunatech.sensors.testkit

import com.lunatech.sensors.storage.Repositories
import org.apache.pekko.Done

import java.time.Duration
import scala.concurrent.Future

/** Repositories of one store, and a way to release their resources. */
final class RepositoryHandle(val repositories: Repositories, val stop: () => Future[Done])

/** Gives the repositories of one store, so that one contract suite can test each store. */
trait RepositoryFixture:
  def name: String
  def start(readingsRetention: Duration): RepositoryHandle
