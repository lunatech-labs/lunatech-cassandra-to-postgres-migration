# Sensors service: Cassandra to PostgreSQL migration

This repository shows the migration of a small service from Cassandra to PostgreSQL.
Each step of the migration is a small set of commits with a tag.

> This is the initial state: the service uses only Cassandra.
> The migration guide arrives with the final state (tag `final`).

## What the service does

The service stores data from IoT sensors:

- **Devices**: a sensor with a name, a model, a location, tags, and attributes.
- **Campaigns**: a measurement campaign. It has a time window and a set of devices.
  You cannot change a campaign after you create it.
- **Readings**: one value of one metric (for example `temperature`) from one device at one time.

| Method and path | Result |
|---|---|
| `PUT /devices/{deviceId}` | Creates or replaces a device |
| `GET /devices/{deviceId}` | Gives the device |
| `PUT /campaigns/{campaignId}` | Creates a campaign. A retry with the same body gives 200. |
| `GET /campaigns/{campaignId}` | Gives the campaign |
| `GET /devices/{deviceId}/campaigns` | Gives the campaigns of the device |
| `POST /devices/{deviceId}/readings` | Adds a batch of 1 to 500 readings |
| `GET /devices/{deviceId}/readings?from&to&limit` | Gives the readings of the device |
| `GET /campaigns/{campaignId}/readings?from&to&limit` | Gives the readings of the campaign |
| `GET /health` | Gives `{"status":"ok"}` |

The service keeps readings for 90 days by default.
To change this value, set `READINGS_RETENTION`, for example `READINGS_RETENTION="15 minutes"`.

## Run it

You need JDK 21, sbt, and Docker.

1. Start Cassandra and Postgres. The `cassandra-init` container applies the schema in `cassandra/schema`.

   ```sh
   docker compose up -d
   ```

2. Start the service on port 8080:

   ```sh
   sbt service/run
   ```

   The service starts in the storage mode `(postgres, postgres)`.
   To use a different mode, set `STORAGE_WRITE_MODE` and `STORAGE_READ_FROM`.
   The valid modes, in migration order, are
   `(cassandra, cassandra)`, `(dual, cassandra)`, `(dual, postgres)`, and `(postgres, postgres)`.

   At start-up, the service applies the Postgres migrations in
   `service/src/main/resources/db/migration` with Flyway.
   In production, a separate deploy step migrates the schema before the service starts.

3. In a different terminal, start the load generator:

   ```sh
   sbt "load-generator/run --devices 50 --campaigns 5 --rate 50"
   ```

The load generator creates the devices and the campaigns, then sends readings.
`--rate` is the number of readings per second.
The generator sends 10 readings in each request.
If the service gives 5xx or does not answer, the generator sends the same batch again.
Every 10 seconds, it logs the number of readings that it sent.

## Run the tests

```sh
sbt "scalafmtCheckAll; test"
```

The tests start Cassandra and Postgres with Testcontainers, so Docker must run.
If you use Colima, set these variables before you start sbt:

```sh
export DOCKER_HOST="unix://$HOME/.colima/default/docker.sock"
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```

## Verify the data in the two stores (draft)

Before you switch the reads to Postgres, compare the two stores.
Do these queries when dual-write has run for longer than the readings retention.

The commands use a window of 30 minutes that ends 1 minute ago.
No new reading arrives in this window, so the two counts must be equal.
`DEVICE` is the first device of the load generator.

```sh
DEVICE=20edbf80-2015-3cff-850c-24465473e182
TO=$(docker compose exec -T postgres psql -U sensors -Atc \
  "SELECT to_char(date_trunc('minute', now() AT TIME ZONE 'UTC') - interval '1 minute', 'YYYY-MM-DD HH24:MI:SS+0000')")
FROM=$(docker compose exec -T postgres psql -U sensors -Atc \
  "SELECT to_char(date_trunc('minute', now() AT TIME ZONE 'UTC') - interval '31 minutes', 'YYYY-MM-DD HH24:MI:SS+0000')")
```

| Check | Cassandra (`docker compose exec cassandra cqlsh -e "..."`) | Postgres (`docker compose exec postgres psql -U sensors -c "..."`) |
|---|---|---|
| Devices | `SELECT count(*) FROM sensors.devices` | `SELECT count(*) FROM devices` |
| Campaigns | `SELECT count(*) FROM sensors.campaigns` | `SELECT count(*) FROM campaigns` |
| Readings of one device | `SELECT count(*) FROM sensors.readings_by_device WHERE device_id = $DEVICE AND recorded_at >= '$FROM' AND recorded_at < '$TO'` | `SELECT count(*) FROM readings WHERE device_id = '$DEVICE' AND recorded_at >= '$FROM' AND recorded_at < '$TO'` |
| Sample rows | `SELECT recorded_at, metric, value, unit FROM sensors.readings_by_device WHERE device_id = $DEVICE AND recorded_at >= '$FROM' AND recorded_at < '$TO' LIMIT 5` | `SELECT recorded_at, metric, value, unit FROM readings WHERE device_id = '$DEVICE' AND recorded_at >= '$FROM' AND recorded_at < '$TO' ORDER BY recorded_at DESC, metric LIMIT 5` |

`count(*)` without a partition key reads the full Cassandra table.
This is acceptable for a local test.
In production, use a bulk tool such as DSBulk to count the rows of a large table.

## License

MIT. See [LICENSE](LICENSE).
