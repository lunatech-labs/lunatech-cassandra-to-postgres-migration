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

   The service uses Postgres by default.
   To use Cassandra, set `STORAGE_STORE=cassandra`.
   To refuse each write during the cutover, set `STORAGE_READ_ONLY=true`.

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

## License

MIT. See [LICENSE](LICENSE).
