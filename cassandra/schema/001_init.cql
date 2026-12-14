-- Keyspace for local use: one datacenter, one replica.
CREATE KEYSPACE IF NOT EXISTS sensors
  WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1};

USE sensors;

CREATE TYPE IF NOT EXISTS geo_location (
  latitude double,
  longitude double,
  altitude_m double
);

CREATE TABLE IF NOT EXISTS devices (
  device_id uuid PRIMARY KEY,
  name text,
  model text,
  location frozen<geo_location>,
  tags set<text>,
  attributes map<text, text>,
  created_at timestamp,
  updated_at timestamp
);

CREATE TABLE IF NOT EXISTS campaigns (
  campaign_id uuid PRIMARY KEY,
  name text,
  starts_at timestamp,
  ends_at timestamp,
  device_ids set<uuid>,
  created_at timestamp
);

-- Query table for GET /devices/{id}/campaigns
CREATE TABLE IF NOT EXISTS campaigns_by_device (
  device_id uuid,
  starts_at timestamp,
  campaign_id uuid,
  name text,
  ends_at timestamp,
  PRIMARY KEY ((device_id), starts_at, campaign_id)
);

-- Query table for GET /devices/{id}/readings.
-- No time bucketing: the retention TTL limits the size of each partition.
CREATE TABLE IF NOT EXISTS readings_by_device (
  device_id uuid,
  recorded_at timestamp,
  metric text,
  value double,
  unit text,
  PRIMARY KEY ((device_id), recorded_at, metric)
) WITH CLUSTERING ORDER BY (recorded_at DESC, metric ASC);

-- Query table for GET /campaigns/{id}/readings
CREATE TABLE IF NOT EXISTS readings_by_campaign (
  campaign_id uuid,
  recorded_at timestamp,
  device_id uuid,
  metric text,
  value double,
  unit text,
  PRIMARY KEY ((campaign_id), recorded_at, device_id, metric)
) WITH CLUSTERING ORDER BY (recorded_at DESC, device_id ASC, metric ASC);
