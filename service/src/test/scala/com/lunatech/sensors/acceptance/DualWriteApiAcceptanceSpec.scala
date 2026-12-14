package com.lunatech.sensors.acceptance

import com.lunatech.sensors.testkit.StorageModeAppFixture

class DualWriteApiAcceptanceSpec
    extends ApiAcceptanceSpec(StorageModeAppFixture("dual", "cassandra"))
