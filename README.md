# Sensors service: Cassandra to PostgreSQL migration

## What this is

This repository is a reference migration from Cassandra to PostgreSQL.
The service is a small IoT service that stores devices, measurement campaigns, and sensor readings.
The migration is based on a real production migration. The code is anonymized.
The production system used a different cutover. [The production migration](#the-production-migration) tells what the team did and compares it with each step.

Each step of the migration is a small set of commits with a tag.
You can read the diff of each step on GitHub, and you can run each tag on your machine.
The HTTP API is the same at each tag, and one acceptance suite makes sure of this.

## Why migrate

The production team had four reasons to leave Cassandra:

- **The data was relational.** Most of it was metadata about campaigns, orders, and signals, with relations between them.
  Cassandra stored it as one table for each query.
- **The Cassandra cluster was shared with other teams.** Problems that came from the shared cluster had affected the team.
- **The JDK upgrade.** The team wanted to move its services from JDK 17 to JDK 21.
  It expected Cassandra support for JDK 21 to come late.
- **The write rate was low.** One PostgreSQL node, scaled vertically, was enough, and it costs less to operate than a cluster.
  A read replica can add high availability later.

The team also expected faster builds with in-memory database tests, and a chance to remove tables that no service used.
The first expectation was wrong: see [What the team learned](#what-the-team-learned).

The cost was coordination with two other teams: the infrastructure team, which gives the databases, and the analytics team, which reads the data.

## The approach at a glance

The migration uses the expand and contract pattern.
The service keeps its traffic during each step, and each step until step 07 has a rollback.

```mermaid
flowchart LR
    S0["Cassandra only"] --> S1["Seam"]
    S1 --> S2["Expand: schema"]
    S2 --> S3["Expand: repositories"]
    S3 --> S4["Dual-write"]
    S4 --> S5["Backfill"]
    S5 --> S6["Switch reads"]
    S6 --> S7["Postgres-only writes"]
    S7 --> S8["Contract"]
```

| Step | Tag | Diff | What changes | Rollback |
|---|---|---|---|---|
| 00 | `step-00-initial` | [initial state](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/690a16e...step-00-initial) | The service on Cassandra: one table for each query, fan-out writes, a TTL on each row | Not applicable |
| 01 | `step-01-storage-seam` | [00 → 01](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-00-initial...step-01-storage-seam) | Repository traits. The CQL code and the campaign fan-out move into Cassandra repositories. | Yes: a code change only |
| 02 | `step-02-postgres-schema` | [01 → 02](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-01-storage-seam...step-02-postgres-schema) | Postgres and its schema. Flyway and the partition maintenance run at start-up. No traffic. | Yes: Postgres is not used |
| 03 | `step-03-postgres-repositories` | [02 → 03](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-02-postgres-schema...step-03-postgres-repositories) | Postgres repositories. The contract suite passes on the two stores. No traffic. | Yes: Postgres is not used |
| 04 | `step-04-dual-write` | [03 → 04](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-03-postgres-repositories...step-04-dual-write) | Storage modes. Each write goes to Cassandra, then to Postgres. | Yes: `write-mode=cassandra` |
| 05 | `step-05-backfill` | [04 → 05](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-04-dual-write...step-05-backfill) | The backfill copies devices and campaigns. Readings age out instead. | Yes: `write-mode=cassandra` |
| 06 | `step-06-switch-reads` | [05 → 06](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-05-backfill...step-06-switch-reads) | Postgres serves the reads. Cassandra still receives each write. | Yes: `read-from=cassandra` |
| 07 | `step-07-postgres-only` | [06 → 07](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-06-switch-reads...step-07-postgres-only) | The writes to Cassandra stop. This is the point of no return. | No: Cassandra misses data |
| 08 | `step-08-remove-cassandra` | [07 → 08](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-07-postgres-only...step-08-remove-cassandra) | The Cassandra code and the migration code go. A foreign key tightens the schema. | No |

The full change, from the first state to the last state:
[`initial...final`](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/initial...final).

## Run it

You need JDK 21, sbt, and Docker.
These commands are for the final state, which uses only Postgres.

1. Start Postgres:

   ```sh
   docker compose up -d
   ```

2. Start the service on port 8080.
   At start-up, the service applies the Flyway migrations in `service/src/main/resources/db/migration`.

   ```sh
   sbt service/run
   ```

3. In a different terminal, start the load generator:

   ```sh
   sbt "load-generator/run --devices 50 --campaigns 5 --rate 50"
   ```

   The load generator creates the devices and the campaigns, then sends readings.
   `--rate` is the number of readings per second, in requests of 10 readings.
   If the service gives 5xx or does not answer, the generator sends the same batch again.
   Every 10 seconds, it logs the number of readings that it sent.

4. Run the format check and the tests. The tests start Postgres with Testcontainers.

   ```sh
   sbt "scalafmtCheckAll; test"
   ```

If you use Colima, set these variables before you start sbt, so that Testcontainers can find Docker:

```sh
export DOCKER_HOST="unix://$HOME/.colima/default/docker.sock"
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```

### The HTTP API

| Method and path | Result |
|---|---|
| `PUT /devices/{deviceId}` | Creates or replaces a device |
| `GET /devices/{deviceId}` | Gives the device |
| `PUT /campaigns/{campaignId}` | Creates a campaign. A retry with the same body gives 200. A different body gives 409. |
| `GET /campaigns/{campaignId}` | Gives the campaign |
| `GET /devices/{deviceId}/campaigns` | Gives the campaigns of the device |
| `POST /devices/{deviceId}/readings` | Adds a batch of 1 to 500 readings |
| `GET /devices/{deviceId}/readings?from&to&limit` | Gives the readings of the device |
| `GET /campaigns/{campaignId}/readings?from&to&limit` | Gives the readings of the campaign |
| `GET /health` | Gives `{"status":"ok"}` |

The service keeps readings for 90 days by default.
To change this value, set `READINGS_RETENTION`, for example `READINGS_RETENTION="15 minutes"`.

## Walk through the migration on your machine

The tag `step-07-postgres-only` is the last state that has all the storage modes.
Use it to run the full migration.
The load generator runs during all the procedure. Its counters show that no data is lost.

The procedure uses a retention of 15 minutes, so that the readings age out of Cassandra quickly.
Each restart stops the traffic for some seconds.
The load generator sends the failed batches again, so the counter of failed requests stays at 0.

1. Get the tag and start the databases:

   ```sh
   git checkout step-07-postgres-only
   docker compose up -d
   ```

2. In terminal 1, start the service in the mode `(cassandra, cassandra)`:

   ```sh
   export READINGS_RETENTION="15 minutes"
   STORAGE_WRITE_MODE=cassandra STORAGE_READ_FROM=cassandra sbt service/run
   ```

3. In terminal 2, start the load generator. Let it run until the end.

   ```sh
   sbt "load-generator/run --devices 50 --campaigns 5 --rate 50"
   ```

4. In terminal 1, stop the service (Ctrl+C). Start it again in the mode `(dual, cassandra)`:

   ```sh
   STORAGE_WRITE_MODE=dual STORAGE_READ_FROM=cassandra sbt service/run
   ```

   Now each write goes to Cassandra, then to Postgres.
   `GET /health` shows the mode.

5. In terminal 3, copy the devices and the campaigns to Postgres:

   ```sh
   sbt "service/runMain com.lunatech.sensors.backfill.BackfillMain"
   ```

   The backfill logs the number of rows that it read, inserted, and skipped for each table.
   You can run it again: the second run inserts nothing.

6. Wait for more than the retention (15 minutes).
   After this time, the readings in Cassandra all came from dual-write, so the two stores have the same readings.

7. Do the [verification queries](#verification-queries).
   The counts and the sample rows must be the same in the two stores.

8. In terminal 1, stop the service. Start it again in the mode `(dual, postgres)`:

   ```sh
   STORAGE_WRITE_MODE=dual STORAGE_READ_FROM=postgres sbt service/run
   ```

   Postgres now serves the reads. If you find a problem, go back to `read-from=cassandra`.

9. In terminal 1, stop the service. Start it again in the mode `(postgres, postgres)`:

   ```sh
   STORAGE_WRITE_MODE=postgres STORAGE_READ_FROM=postgres sbt service/run
   ```

   The service logs a warning: Cassandra no longer receives writes.
   After this step, a rollback to Cassandra loses data.

10. In terminal 2, read the last counters of the load generator. `failed requests` must be 0.

## Data model mapping

| Cassandra | PostgreSQL | Why |
|---|---|---|
| `frozen<geo_location>` UDT | 3 nullable columns with a CHECK | The shape is fixed, so typed columns can be queried |
| `tags set<text>` | `text[]` | A small set that the service always reads as a whole |
| `attributes map<text,text>` | `jsonb` | The keys are open-ended |
| `campaigns.device_ids` and `campaigns_by_device` | `campaign_devices` join table | A relation, not a copy. The query table goes. |
| `readings_by_device` and `readings_by_campaign` | One `readings` table, and a join through `campaign_devices` | One copy of the data. The queries use the primary key index. |
| TTL on each row | Daily partitions, old ones dropped, and a filter on each read | A bulk delete without tombstones |
| Logged batch | Transaction | Atomic by default |
| Upsert on each write | `INSERT … ON CONFLICT … DO UPDATE` | The same last-write-wins behaviour |
| `timestamp` (milliseconds) | `timestamptz` (microseconds) | The API truncates to milliseconds |

## Design decisions

### The seam comes first

Step 01 changes no behaviour. It puts repository traits between the business rules and the storage.
After this step, the business code does not change again until the end of the migration.
Each later step adds or removes an implementation of the traits.
A contract suite tests the traits, so that the two stores behave the same before any traffic goes to Postgres.

### The campaign fan-out moves into the Cassandra repository

Cassandra cannot join tables.
In the initial state, the service copies each reading to `readings_by_campaign` for each campaign that contains it.
This fan-out is a storage concern, not a business rule.
Step 01 moves it into `CassandraReadingRepository`.
Postgres gets the campaign readings with a join, so its repository has no fan-out.

### Dual-write fails the request when one store fails

In the mode `dual`, the service writes to Cassandra first, then to Postgres, one after the other.
If one of the two writes fails, the service logs the error with the entity id and gives 503.
The client then sends the request again.

This is safe because each write is idempotent:

- A device write is an upsert.
- A reading has a natural key `(deviceId, recordedAt, metric)`, so a second write replaces it.
- A campaign retry with the same body writes the same rows again, in each store.
  So a retry completes a write that failed in Postgres.

The reads, which include the check that a device exists, use the `read-from` store.

There is one side effect before the backfill.
`campaign_devices` has a foreign key to `devices`.
If a new campaign contains a device that is not in Postgres yet, the Postgres write fails, and the service gives 503.
The retry succeeds after the backfill.
Run the backfill immediately after you start dual-write.

### The backfill uses ON CONFLICT DO NOTHING

Start dual-write on each instance first. Then run the backfill.
In this order, a row that is already in Postgres came from dual-write.
This row is at least as recent as the row that the backfill read from Cassandra.
So the backfill must not overwrite it, and it uses `ON CONFLICT DO NOTHING`.

If a dual-write happens after the backfill copied a row, the dual-write overwrites the copy.
In each case, the newest version wins.
The backfill is also safe to run again.

### The readings age out, the backfill does not copy them

Readings are the largest table, and they have a retention.
The backfill does not copy them.
When dual-write has run for longer than the retention, Cassandra has no reading that Postgres does not have.
Then the two stores have the same window of readings.

### A TTL on each row compared with partition drops

Cassandra applies the retention with a TTL on each row.
The TTL follows the age of the reading: `retention − (now − recordedAt)`.
So a reading expires at the same time, whatever its write time.

Postgres has daily partitions in UTC.
The function `maintain_readings_partitions` creates the partitions 7 days ahead and drops a partition when all of its readings are older than the retention.
A dropped partition removes the data at once, without tombstones and without vacuum.
Because the drops remove whole days, each Postgres query also filters on `recorded_at >= now() - retention`.
With this filter, the results are the same as with the TTL of Cassandra.

### Timestamps have millisecond precision

A Cassandra `timestamp` stores milliseconds.
A Postgres `timestamptz` stores microseconds.
The API truncates each `Instant` to milliseconds, so that the two stores give the same values.

### The foreign key waits for the contract phase

During the migration, a reading can arrive in Postgres before its device.
This happens between the start of dual-write and the end of the backfill.
So the foreign key from `readings` to `devices` would break the expand phase.

In step 08, Cassandra is gone, and each device is in Postgres.
`V3__readings_device_fk.sql` adds the foreign key as `NOT VALID`, which takes only a short lock.
Then `VALIDATE CONSTRAINT` checks the existing rows without a block on the writes.
PostgreSQL 18 and later support `NOT VALID` foreign keys on partitioned tables.

## Verification queries

Do these queries when dual-write has run for longer than the readings retention.
They compare a window of 10 minutes that ends 1 minute ago.
No new reading arrives in this window, so the two counts must be equal.
The window must be inside the retention: with a retention of 15 minutes, the window starts 11 minutes ago.

`DEVICE` is the first device of the load generator.
Set the variables in your shell:

```sh
DEVICE=20edbf80-2015-3cff-850c-24465473e182
TO=$(docker compose exec -T postgres psql -U sensors -Atc \
  "SELECT to_char(date_trunc('minute', now() AT TIME ZONE 'UTC') - interval '1 minute', 'YYYY-MM-DD HH24:MI:SS+0000')")
FROM=$(docker compose exec -T postgres psql -U sensors -Atc \
  "SELECT to_char(date_trunc('minute', now() AT TIME ZONE 'UTC') - interval '11 minutes', 'YYYY-MM-DD HH24:MI:SS+0000')")
```

Then do each pair of queries.
Use `docker compose exec cassandra cqlsh -e "<query>"` for Cassandra, and `docker compose exec postgres psql -U sensors -c "<query>"` for Postgres.

| Check | Cassandra | Postgres |
|---|---|---|
| Devices | `SELECT count(*) FROM sensors.devices` | `SELECT count(*) FROM devices` |
| Campaigns | `SELECT count(*) FROM sensors.campaigns` | `SELECT count(*) FROM campaigns` |
| Readings of one device | `SELECT count(*) FROM sensors.readings_by_device WHERE device_id = $DEVICE AND recorded_at >= '$FROM' AND recorded_at < '$TO'` | `SELECT count(*) FROM readings WHERE device_id = '$DEVICE' AND recorded_at >= '$FROM' AND recorded_at < '$TO'` |
| Sample rows | `SELECT recorded_at, metric, value, unit FROM sensors.readings_by_device WHERE device_id = $DEVICE AND recorded_at >= '$FROM' AND recorded_at < '$TO' LIMIT 5` | `SELECT recorded_at, metric, value, unit FROM readings WHERE device_id = '$DEVICE' AND recorded_at >= '$FROM' AND recorded_at < '$TO' ORDER BY recorded_at DESC, metric LIMIT 5` |

`count(*)` without a partition key reads the full Cassandra table.
This is acceptable on your machine.
In production, use a bulk tool such as DSBulk to count the rows of a large table.

## The production migration

This repository is an example. The production system was different, and its cutover was different.
This section tells what the team did, and compares it with each step of this repository.

### The production system

- Streaming services in Scala read messages from Kafka.
  Writer jobs stored metadata about campaigns, orders, and signals in Cassandra.
- A preprocessor service read this metadata and wrote derived metadata.
- An HTTP API gave the metadata to other teams.
- Only metadata tables moved: nine Cassandra tables.
  Two of them became one Postgres table. A map column became a new table of its own.

### The cutover, one environment at a time

The team did this procedure on each environment, from integration to production:

1. Stop the Cassandra writer jobs. The new messages wait in Kafka.
2. Start the preprocessor with write access to Postgres.
3. Count the rows of each table in Cassandra. These counts are the reference.
4. Copy the data with a one-off job: a notebook on the existing Spark analytics cluster reads Cassandra and writes to Postgres.
   Cassandra does not change during the copy, because no job writes to it.
5. Count the rows in Postgres and compare them with the reference.
6. Start the Postgres writer jobs with a new consumer group that starts from the earliest offset.
   The jobs replay the topics. The writes are idempotent, so the replay is safe.
7. When the consumer lag is 0 and the counts agree, deploy the API with the Postgres stores.

The copy did not include derived data. The preprocessor computed it again.
After all the environments, the team removed the Cassandra writer jobs and the Cassandra code.

### Each step compared with production

| Step | This repository | Production |
|---|---|---|
| 01 Seam | Repository traits in the service | A shared persistence library became the single source of truth for the schemas and the stores. Each store had a Cassandra and a Postgres implementation. The services moved behind it. |
| 02 Schema | Flyway at start-up | Flyway migrations in the persistence library, applied by a deployment of its own on each environment |
| 03 Repositories | ScalikeJDBC | Slick stores in the persistence library |
| 04 Dual-write | The service writes to the two stores | No dual-write code. New writer jobs for Postgres read the same Kafka topics with their own consumer group. |
| 05 Backfill | A copy during dual-write, with `ON CONFLICT DO NOTHING` | The writers stop, a notebook copies the data once, then the Postgres writers replay the topics from the earliest offset |
| 06 Switch reads | A configuration change | The API deployed with the Postgres stores, one environment at a time |
| 07 Postgres-only writes | A configuration change | The Cassandra writer jobs removed from the deployments |
| 08 Contract | Cassandra code removed, a foreign key added | Cassandra code and tests removed from four repositories, in about five weeks |

Why does this repository use dual-write?
A REST service has no log that it can replay, and dual-write is the nearest equivalent.
If your writers read a log such as Kafka, use the production approach:

- There is no dual-write code to write, test, and remove.
- The copy reads a store that does not change.
- The consumer lag and the row counts tell you when the two stores agree.

### What the team learned

1. **Test against a real PostgreSQL.**
   The tests first used H2. H2 changes unquoted names to upper case, and PostgreSQL changes them to lower case.
   Slick quotes each name, so the queries did not find the tables. H2 also did not support the PostgreSQL syntax for triggers.
   The team changed all the names to lower case and moved the tests to an embedded PostgreSQL.
   For this reason, this repository uses Testcontainers from step 02.
2. **Plan the joins when you split data.**
   In Cassandra, a map column kept the values of a signal in the signal row.
   In Postgres, these values got a table of their own. The store layer had no joins,
   so the API did one more query for each signal (N+1 queries).
3. **Make sure that each new table has a writer.**
   The new table that came from the map column had a schema and a store, but no job wrote to it.
   The team found this late, during the data migration.
4. **Check the configuration of each environment.**
   On one environment, the schema deployment had no database URL.
   It restarted in a loop for about two weeks before the team saw it.
5. **Ask for the infrastructure early.**
   Another team gave the databases: first on dev, then on all environments about two and a half months later.
   The dev environment was removed during the migration, which blocked work until the integration database was ready.
6. **Migrate the riskiest consumer early.**
   The API was the last service to move, and it became the critical path.
   It also needed a new endpoint, because the Postgres primary key of an order needed one more column.
7. **Do not copy what you can compute again.**
   The preprocessor computed the derived data again, so the copy had fewer tables to move.

## What is simplified compared with production

- **One instance.** Each change of mode is a restart, which stops the traffic for some seconds.
  The retries of the load generator hide this.
  In production, a rolling deploy changes the mode, one instance at a time.
  The backfill must wait until each instance runs in dual write mode.
- **Flyway at start-up.** The service migrates the schema when it starts.
  In production, a separate deploy step migrates the schema before the new version starts.
- **No metrics.** The logs are the only signal. A production migration also compares error rates and latencies.
- **No paging tokens.** A readings query gives at most 10,000 rows.
- **No time bucketing.** The Cassandra partitions of readings grow without limit until the TTL removes the rows.
  Production tables often add a time bucket to the partition key. This example leaves it out, so that the Cassandra model stays simple.
- **No authentication.**
- **UUID order.** For ids of the same UUID version, Cassandra and Postgres sort in the same order.
  Cassandra sorts by version first, so ids of mixed versions can come in a different order.

## License

MIT. See [LICENSE](LICENSE).
