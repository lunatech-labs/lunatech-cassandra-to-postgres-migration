package com.lunatech.sensors.storage

import com.typesafe.config.Config

enum WriteMode:
  case Cassandra, Dual, Postgres

enum ReadFrom:
  case Cassandra, Postgres

/** Where the service writes and where it reads. The migration moves through the valid modes in
  * order. Each change of mode is a config change and a restart.
  */
final case class StorageMode(writeMode: WriteMode, readFrom: ReadFrom):
  override def toString: String = s"write-mode=${StorageMode.label(writeMode)}, " +
    s"read-from=${StorageMode.label(readFrom)}"

object StorageMode:

  /** The valid modes, in migration order. */
  val Valid: Seq[StorageMode] = Seq(
    StorageMode(WriteMode.Cassandra, ReadFrom.Cassandra),
    StorageMode(WriteMode.Dual, ReadFrom.Cassandra),
    StorageMode(WriteMode.Dual, ReadFrom.Postgres),
    StorageMode(WriteMode.Postgres, ReadFrom.Postgres)
  )

  def fromConfig(config: Config): Either[String, StorageMode] =
    for
      writeMode <- parse(config.getString("write-mode"), "write-mode", WriteMode.values)
      readFrom <- parse(config.getString("read-from"), "read-from", ReadFrom.values)
      mode = StorageMode(writeMode, readFrom)
      _ <- Either.cond(
        Valid.contains(mode),
        (),
        s"Invalid storage mode ($mode). The valid modes, in migration order, are: " +
          Valid.map(m => s"($m)").mkString(", ")
      )
    yield mode

  private def label(value: WriteMode | ReadFrom): String = value.toString.toLowerCase

  private def parse[A <: WriteMode | ReadFrom](
      value: String,
      key: String,
      values: Array[A]
  ): Either[String, A] =
    values
      .find(v => label(v) == value)
      .toRight(s"Invalid $key '$value'. Use one of: ${values.map(label).mkString(", ")}")
