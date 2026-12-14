-- Target schema of the migration from Cassandra.
-- One table for each entity, instead of one table for each query.

CREATE TABLE devices (
  device_id   uuid PRIMARY KEY,
  name        text NOT NULL,
  model       text NOT NULL,
  -- The Cassandra UDT geo_location becomes three columns.
  latitude    double precision,
  longitude   double precision,
  altitude_m  double precision,
  tags        text[] NOT NULL DEFAULT '{}',
  attributes  jsonb  NOT NULL DEFAULT '{}',
  created_at  timestamptz NOT NULL,
  updated_at  timestamptz NOT NULL,
  CHECK ((latitude IS NULL) = (longitude IS NULL))
);

CREATE TABLE campaigns (
  campaign_id uuid PRIMARY KEY,
  name        text NOT NULL,
  starts_at   timestamptz NOT NULL,
  ends_at     timestamptz NOT NULL,
  created_at  timestamptz NOT NULL,
  CHECK (ends_at > starts_at)
);

-- Replaces campaigns.device_ids and the query table campaigns_by_device.
CREATE TABLE campaign_devices (
  campaign_id uuid NOT NULL REFERENCES campaigns,
  device_id   uuid NOT NULL REFERENCES devices,
  PRIMARY KEY (campaign_id, device_id)
);
CREATE INDEX campaign_devices_device_id_idx ON campaign_devices (device_id);

-- Replaces readings_by_device and readings_by_campaign.
-- Daily partitions replace the TTL of Cassandra. V2 adds the function that maintains them.
CREATE TABLE readings (
  device_id   uuid NOT NULL,          -- The FK to devices comes in the contract phase.
  recorded_at timestamptz NOT NULL,
  metric      text NOT NULL,
  value       double precision NOT NULL,
  unit        text NOT NULL,
  PRIMARY KEY (device_id, recorded_at, metric)
) PARTITION BY RANGE (recorded_at);
