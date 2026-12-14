package com.lunatech.sensors.acceptance

import com.lunatech.sensors.testkit.StorageModeAppFixture

class SwitchReadsApiAcceptanceSpec
    extends ApiAcceptanceSpec(StorageModeAppFixture("dual", "postgres"))
