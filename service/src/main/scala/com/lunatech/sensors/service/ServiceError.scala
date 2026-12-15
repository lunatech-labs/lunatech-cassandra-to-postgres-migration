package com.lunatech.sensors.service

/** Expected business errors. A failed `Future` means that the storage is not available. */
enum ServiceError:
  case ValidationFailed(message: String)
  case NotFound(message: String)
  case Conflict(message: String)
