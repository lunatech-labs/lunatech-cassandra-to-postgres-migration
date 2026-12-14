package com.lunatech.sensors.acceptance

import com.lunatech.sensors.testkit.StorageModeAppFixture

class PostgresOnlyApiAcceptanceSpec
    extends ApiAcceptanceSpec(StorageModeAppFixture("postgres", "postgres"))
