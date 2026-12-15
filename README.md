# Sensors service: Cassandra to PostgreSQL migration

## What this is

This repository is a reference migration from Cassandra to PostgreSQL.
The service is a small IoT service that stores devices, measurement campaigns, and sensor readings.
The migration is based on a real production migration. The code is anonymized.
The production team stopped the writes, copied the data once, and then moved to Postgres. This repository does the same.
[The production migration](#the-production-migration) tells what the team did and compares it with each step.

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

The story has three parts:

1. **Decouple.** The service writes CQL directly. Step 01 moves this code behind a persistence abstraction: a module with the repository traits, and one module for each store.
2. **Add Postgres behind the abstraction.** Steps 02 and 03 add a second implementation, `persistence-postgres`. The service does not change.
3. **Switch and remove.** Steps 04 to 06 copy the data during a short write freeze and select the Postgres implementation. Step 07 removes the Cassandra implementation.

The reads continue during each step.
The writes stop only during the cutover: the service refuses them with 503, and the clients send them again after the cutover.

```mermaid
flowchart LR
    S0["Cassandra only"] --> S1["Seam"]
    S1 --> S2["Expand: schema"]
    S2 --> S3["Expand: repositories"]
    S3 --> S4["Write freeze"]
    S4 --> S5["Copy and verify"]
    S5 --> S6["Cutover"]
    S6 --> S7["Contract"]
```

Each step has two links.
**The change** opens only the commits of production code, so that you can see the story without the tests and the build noise.
**Full diff** opens all the changes of the step.

| Step | Tag | The change | Full diff | What changes | Rollback |
|---|---|---|---|---|---|
| 00 | `step-00-initial` | [service](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/957f30162e4e6209ebed8e2edfe58520d8462ae0) | [00](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/690a16e...step-00-initial) | The service on Cassandra: CQL in the business code, one table for each query, fan-out writes, a TTL on each row | Not applicable |
| 01 | `step-01-storage-seam` | [persistence modules](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/9592760462acc0cd06e7b5099bf1cc15414cd19e) | [00 → 01](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-00-initial...step-01-storage-seam) | The CQL code moves out of the service into `persistence-cassandra`, behind the traits of `persistence` | Yes: a code change only |
| 02 | `step-02-postgres-schema` | [schema](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/08355a90638cdabf264cdf0101b6f73fe13742a3) · [partitions](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/aaf1bf33d3d340633b024957bfd65a3947eb6305) · [start-up](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/20b6828b648d2c348bcbff9766d140724f9df48a) | [01 → 02](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-01-storage-seam...step-02-postgres-schema) | `persistence-postgres` with the schema. Flyway and the partition maintenance run at start-up. No traffic. | Yes: Postgres is not used |
| 03 | `step-03-postgres-repositories` | [repositories](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/92159599f8104a0009579d535f5cc06ca761bd8e) | [02 → 03](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-02-postgres-schema...step-03-postgres-repositories) | The Postgres implementation of the traits. The contract suite passes on the two stores. No traffic. | Yes: Postgres is not used |
| 04 | `step-04-write-freeze` | [read-only mode](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/0196a5ab8cd82e60ebcca452e369f0740b440e64) · [load generator](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/e3a7c0fa33adaa2869a3b302ad402fccfca91e21) | [03 → 04](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-03-postgres-repositories...step-04-write-freeze) | A read-only mode: the service refuses each write with 503. The load generator keeps its batches. | Yes: `read-only=false` |
| 05 | `step-05-copy` | [cutover module](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/b1df2b5661898b0e42005f5148f405f41a631efd) | [04 → 05](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-04-write-freeze...step-05-copy) | The `cutover` module copies the data to Postgres once, and compares the row counts | Yes: Postgres is not used |
| 06 | `step-06-cutover` | [store setting](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/821a61a3839e0f2dc3d982af924b5d1217905d19) · [Postgres by default](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/a8a7dfa7455fb857c61aba0586959d9432fc2d52) | [05 → 06](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-05-copy...step-06-cutover) | A setting selects the implementation. Postgres becomes the default. | Before the first write to Postgres: `store=cassandra` |
| 07 | `step-07-remove-cassandra` | [cutover modes](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/3ebd8f0e3c0a5072ed4f7a7039cd73e300813b8a) · [Cassandra](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/cb681f0d52df4ffeb13f27fd628317252930f5a5) · [foreign key](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/commit/e1848c1c0fe547b1d7023cf110c478dc7578871c) | [06 → 07](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-06-cutover...step-07-remove-cassandra) | `persistence-cassandra` and `cutover` go. A foreign key tightens the schema. | No |

The full change, from the first state to the last state:
[`initial...final`](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/initial...final).

## The story in pictures

Each picture shows the modules after the step. The green boxes are new or changed in the step.

```mermaid
flowchart LR
    subgraph s0 ["00: tightly coupled"]
        direction LR
        A0["service<br/>routes, rules, CQL"] --> C0[(Cassandra)]
    end
    subgraph s1 ["01: the persistence abstraction"]
        direction LR
        A1["service<br/>routes, rules"] --> P1["persistence<br/>traits"]
        PC1["persistence-cassandra<br/>CQL, fan-out, TTL"] -. implements .-> P1
        PC1 --> C1[(Cassandra)]
    end
    s0 ~~~ s1
    classDef new fill:#d4f4dd,stroke:#2b8a3e
    class P1,PC1,A1 new
```

```mermaid
flowchart LR
    subgraph s2 ["02 and 03: a second implementation"]
        direction LR
        A2["service"] --> P2["persistence<br/>traits"]
        PC2["persistence-cassandra"] -. implements .-> P2
        PP2["persistence-postgres<br/>schema, repositories"] -. implements .-> P2
        PC2 --> C2[(Cassandra)]
        PP2 --> G2[(Postgres)]
    end
    classDef new fill:#d4f4dd,stroke:#2b8a3e
    class PP2,G2 new
```

```mermaid
flowchart LR
    subgraph s4 ["04 to 06: the cutover"]
        direction LR
        A4["service<br/>read-only, store setting"] --> P4["persistence<br/>traits"]
        PC4["persistence-cassandra"] -. implements .-> P4
        PP4["persistence-postgres"] -. implements .-> P4
        X4["cutover<br/>copy, verify"] --> PC4
        X4 --> PP4
        PC4 --> C4[(Cassandra)]
        PP4 --> G4[(Postgres)]
    end
    classDef new fill:#d4f4dd,stroke:#2b8a3e
    class A4,X4 new
```

```mermaid
flowchart LR
    subgraph s7 ["07: Postgres only"]
        direction LR
        A7["service<br/>routes, rules"] --> P7["persistence<br/>traits"]
        PP7["persistence-postgres<br/>schema, repositories, FK"] -. implements .-> P7
        PP7 --> G7[(Postgres)]
    end
    classDef new fill:#d4f4dd,stroke:#2b8a3e
    class PP7 new
```

In each picture, only `SensorsApp`, the start-up code of the service, knows the implementations.
The routes and the business rules know only the traits of `persistence`.

## Run it

You need JDK 21, sbt, and Docker.
These commands are for the final state, which uses only Postgres.

1. Start Postgres:

   ```sh
   docker compose up -d
   ```

2. Start the service on port 8080.
   At start-up, the service applies the Flyway migrations in `persistence-postgres/src/main/resources/db/migration`.

   ```sh
   sbt service/run
   ```

3. In a different terminal, start the load generator:

   ```sh
   sbt "load-generator/run --devices 50 --campaigns 5 --rate 50"
   ```

   The load generator creates the devices and the campaigns, then sends readings.
   `--rate` is the number of readings per second, in requests of 10 readings.
   If the service gives 5xx or does not answer, the generator keeps the batch and sends it again later.
   It continues to make new readings at the same rate, and keeps them until the service accepts them.
   Every 10 seconds, it logs the number of readings that it sent and the number of batches that wait.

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
| `PUT /campaigns/{campaignId}` | Creates a campaign. A retry with the same body gives 200. A different body gives 409. |
| `POST /devices/{deviceId}/readings` | Adds a batch of 1 to 500 readings |
| `GET /devices/{deviceId}/readings?from&to` | Gives the readings of the device |
| `GET /campaigns/{campaignId}/readings?from&to` | Gives the readings of the campaign |
| `GET /health` | Gives `{"status":"ok"}` |

The service keeps readings for 90 days by default.
To change this value, set `READINGS_RETENTION`, for example `READINGS_RETENTION="15 minutes"`.

## Walk through the cutover on your machine

The tag `step-06-cutover` is the last state that has the two stores.
Use it to run the full cutover.
The load generator runs during all the procedure. Its counters show that no data is lost.

1. Get the tag and start the databases:

   ```sh
   git checkout step-06-cutover
   docker compose up -d
   ```

2. In terminal 1, start the service on Cassandra:

   ```sh
   STORAGE_STORE=cassandra sbt service/run
   ```

3. In terminal 2, start the load generator. Let it run until the end.

   ```sh
   sbt "load-generator/run --devices 50 --campaigns 5 --rate 50"
   ```

4. In terminal 1, stop the service (Ctrl+C). Start it again in read-only mode:

   ```sh
   STORAGE_STORE=cassandra STORAGE_READ_ONLY=true sbt service/run
   ```

   The write freeze starts. `GET /health` shows `"readOnly":true`.
   The reads continue, and each write gives 503.
   In terminal 2, the number of pending batches grows: the generator keeps the new readings.

5. In terminal 3, copy the data to Postgres:

   ```sh
   sbt "cutover/runMain com.lunatech.sensors.cutover.CopyMain"
   ```

   The job logs the number of rows that it read, inserted, and skipped for each table.
   If it fails, run it again: it inserts only the rows that are missing.

6. In terminal 3, compare the two stores:

   ```sh
   sbt "cutover/runMain com.lunatech.sensors.cutover.VerifyMain"
   ```

   The job logs the row counts of each table in the two stores.
   It exits with code 1 if a count is different. In this case, do not continue: find the cause first.

7. In terminal 1, stop the service. Start it again on Postgres:

   ```sh
   STORAGE_STORE=postgres sbt service/run
   ```

   The write freeze ends. The service logs a warning: after the first write to Postgres, a rollback to Cassandra loses data.
   In terminal 2, the pending batches go to the service, and their number goes back to 0.

8. In terminal 2, read the last counters of the load generator. `failed requests` must be 0.
   The readings of a device have no gap during the freeze:
   the generator made them during the freeze and sent them after the cutover.

## Data model mapping

| Cassandra | PostgreSQL | Why |
|---|---|---|
| `frozen<geo_location>` UDT | 2 nullable columns with a CHECK | The shape is fixed, so typed columns can be queried |
| `tags set<text>` | `text[]` | A small set that the service always reads as a whole |
| `campaigns.device_ids` and `campaigns_by_device` | `campaign_devices` join table | A relation, not a copy. The query table goes. |
| `readings_by_device` and `readings_by_campaign` | One `readings` table, and a join through `campaign_devices` | One copy of the data. The queries use the primary key index. |
| TTL on each row | Daily partitions, old ones dropped, and a filter on each read | A bulk delete without tombstones |
| Logged batch | Transaction | Atomic by default |
| Upsert on each write | `INSERT … ON CONFLICT … DO UPDATE` | The same last-write-wins behaviour |
| `timestamp` (milliseconds) | `timestamptz` (microseconds) | The API truncates to milliseconds |

The service has no `map` column. A `map<text, text>` with open-ended keys would become a `jsonb` column.

## Design decisions

### The seam comes first

Step 01 changes no behaviour. It puts a persistence abstraction between the business rules and the storage.
The abstraction is a module of its own: `persistence` holds the domain types and the repository traits.
Each store is one more module that implements the traits, with its schema and its config.
After this step, the business code does not change again until the end of the migration.
Each later step adds or removes an implementation.
A contract suite in `persistence` tests the traits, so that the two implementations behave the same before any traffic goes to Postgres.

### The campaign fan-out moves into the Cassandra repository

Cassandra cannot join tables.
In the initial state, the service copies each reading to `readings_by_campaign` for each campaign that contains it.
This fan-out is a storage concern, not a business rule.
Step 01 moves it into `CassandraReadingRepository`.
Postgres gets the campaign readings with a join, so its repository has no fan-out.

### A write freeze, not dual-write

Dual-write keeps the two stores in sync during the migration, but it has a cost.
The service needs code that writes to two stores, handles a failure in one of them, and stops later.
A backfill must then copy the old data while the new writes continue, so that the newest version wins.

A write freeze is simpler:

- There is no dual-write code to write, test, and remove.
- The copy reads a store that does not change, so one plain copy is enough.
- The row counts of the two stores must be equal, so the verification is exact.

The cost is a short period without writes.
This is acceptable when the clients can wait and send their writes again.
In production, Kafka kept the messages. In this repository, the clients keep them.

### The service stays up in read-only mode

During the freeze, the service does not stop. It serves the reads from Cassandra and refuses each write with 503 `storage_unavailable`.
A client sees the same error as when a store is down, so it already knows what to do: retry later.
The writes are idempotent, so a retry is safe.

### The copy skips what Postgres can compute

The copy reads the tables that own the data: `devices`, `campaigns`, and `readings_by_device`.
It does not copy the query tables `campaigns_by_device` and `readings_by_campaign`.
Postgres gets the same results with a join through `campaign_devices`.

The copy uses `ON CONFLICT DO NOTHING`, so that a second run after a failure inserts only the rows that are missing.
Cassandra does not return expired rows, so the copy keeps the retention of the readings.

### The verification compares row counts

`VerifyMain` counts the devices, the campaigns, the campaign memberships, and the readings in the two stores.
Cassandra does not change during the freeze, so the counts must be equal.
Readings continue to expire while the counts run.
So the readings count leaves out the last minute of the retention, where a reading can expire between the two counts.

### The rollback ends with the first write to Postgres

Until the service writes to Postgres, Cassandra has all the data.
A rollback is then a restart with `STORAGE_STORE=cassandra`.
After the first write, Postgres has data that Cassandra does not have.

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

The expand schema has no foreign key from `readings` to `devices`.
Without it, the copy inserts the readings in bulk, without a check for each row.

In step 07, Cassandra is gone, and each device is in Postgres.
`V3__readings_device_fk.sql` adds the foreign key as `NOT VALID`, which takes only a short lock.
Then `VALIDATE CONSTRAINT` checks the existing rows without a block on the writes.
PostgreSQL 18 and later support `NOT VALID` foreign keys on partitioned tables.

## Verification queries

`VerifyMain` does the comparison for you.
To look at the data yourself during the freeze, use `docker compose exec cassandra cqlsh -e "<query>"` for Cassandra, and `docker compose exec postgres psql -U sensors -c "<query>"` for Postgres.
`DEVICE` is the first device of the load generator: `20edbf80-2015-3cff-850c-24465473e182`.

| Check | Cassandra | Postgres |
|---|---|---|
| Devices | `SELECT count(*) FROM sensors.devices` | `SELECT count(*) FROM devices` |
| Campaigns | `SELECT count(*) FROM sensors.campaigns` | `SELECT count(*) FROM campaigns` |
| Readings of one device | `SELECT count(*) FROM sensors.readings_by_device WHERE device_id = $DEVICE` | `SELECT count(*) FROM readings WHERE device_id = '$DEVICE' AND recorded_at >= now() - interval '<retention>'` |
| Sample rows | `SELECT recorded_at, metric, value, unit FROM sensors.readings_by_device WHERE device_id = $DEVICE LIMIT 5` | `SELECT recorded_at, metric, value, unit FROM readings WHERE device_id = '$DEVICE' ORDER BY recorded_at DESC, metric LIMIT 5` |

`count(*)` without a partition key reads the full Cassandra table.
This is acceptable on your machine.
In production, use a bulk tool such as DSBulk to count the rows of a large table.

## The production migration

This repository is an example. The production system was different, but its cutover followed the same steps.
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
| 01 Seam | A `persistence` module with the repository traits, and one module for each store | A shared persistence library became the single source of truth for the schemas and the stores. Each store had a Cassandra and a Postgres implementation. The services moved behind it. |
| 02 Schema | Flyway at start-up | Flyway migrations in the persistence library, applied by a deployment of its own on each environment |
| 03 Repositories | ScalikeJDBC, in `persistence-postgres` | Slick stores in the persistence library |
| 04 Write freeze | The service refuses each write with 503, and the clients keep their writes | The Cassandra writer jobs stopped, and the new messages waited in Kafka |
| 05 Copy and verify | `CopyMain` copies the data once, and `VerifyMain` compares the row counts | A notebook on the Spark cluster copied the data once, and the team compared the row counts |
| 06 Cutover | A restart with `store=postgres`. The clients send the writes that they kept. | The Postgres writer jobs replayed the topics from the earliest offset. Then the API deployed with the Postgres stores, one environment at a time. |
| 07 Contract | Cassandra code removed, a foreign key added | Cassandra code and tests removed from four repositories, in about five weeks |

Where does this repository differ?
A REST service has no log that it can replay.
In this repository, the clients keep their writes during the freeze and send them again after the cutover.
A Kafka topic is safer: it keeps the messages on disk, and a new consumer group can replay all of them.
If your writers read a log such as Kafka, use the production approach:

- The writers stop, and the log keeps the new messages.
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

- **A small API.** The service has only the endpoints and the fields that a migration decision needs.
  Each other line of code would make the step diffs harder to read.
- **One instance.** Each change of mode is a restart, which stops the traffic for some seconds.
  The retries of the load generator hide this.
  In production, a rolling deploy changes the mode, one instance at a time.
  The copy must wait until each instance runs in read-only mode.
- **The clients keep the writes in memory.** If the load generator stops during the freeze, its pending batches are lost.
  A Kafka topic keeps them on disk.
- **Flyway at start-up.** The service migrates the schema when it starts.
  In production, a separate deploy step migrates the schema before the new version starts.
- **No metrics.** The logs are the only signal. A production migration also compares error rates and latencies.
- **No paging tokens.** A readings query gives at most 1,000 rows.
- **No time bucketing.** The Cassandra partitions of readings grow without limit until the TTL removes the rows.
  Production tables often add a time bucket to the partition key. This example leaves it out, so that the Cassandra model stays simple.
- **No authentication.**
- **UUID order.** For ids of the same UUID version, Cassandra and Postgres sort in the same order.
  Cassandra sorts by version first, so ids of mixed versions can come in a different order.

## License

MIT. See [LICENSE](LICENSE).
