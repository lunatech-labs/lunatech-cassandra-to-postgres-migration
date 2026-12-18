# Cassandra to PostgreSQL migration

## What?

This repository is a reference service highlighting a migration from Cassandra to PostgreSQL based on a real production migration at a client company.

The service is a small IoT service that stores devices, measurement campaigns, and sensor readings.

Each step of the migration is a small set of commits with a tag. You can read the diff of each step on GitHub, and you can run each tag on your machine.

This repository holds the code that will be used as examples for a future blog post about the migration.

## Why Migrate?

We had a few reasons to leave Cassandra for Postgres:

- **The data was relational.**: we were fighting against Cassandra non-relational approach.
- **The JDK upgrade (from 17 to 21).**: we were unsure if Cassandra would get JDK 21 support fast enough for us to upgrade our services.
- **The write rate was low.**: meaning we were not using Cassandra killer-feature.

Note: the JDK upgrade point was relevant when we started drafting the migration plan (circa 2024).

We also had an issue with sharing Cassandra with other teams, as some were creating tables and accessing data without going through our API.
Not strictly a Cassandra problem but a reason nonetheless to start anew with Postgres.

The main thing we wanted out of this migration was to get more control on how the data is stored.

## Approach

The migration was split in four parts:

1. Decouple the Service from Cassandra by introducing an abstraction,
2. Add Postgres behind the same abstraction,
3. Switch from one implementation to the other, and
4. Remove Cassandra to avoid maintenance efforts

Note: on point 3, we introduced a configuration flag to easily switch between the two implementation when deploying.

In the following table, the list of steps are detailed with a link to the diff view.

|Step|Tag                            |Full diff                                                                                                                                           |
|----|-------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------|
|00  |`step-00-initial`              |[00](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/690a16e...step-00-initial)                                   |
|01  |`step-01-storage-seam`         |[00 → 01](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-00-initial...step-01-storage-seam)                 |
|02  |`step-02-postgres-schema`      |[01 → 02](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-01-storage-seam...step-02-postgres-schema)         |
|03  |`step-03-postgres-repositories`|[02 → 03](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-02-postgres-schema...step-03-postgres-repositories)|
|04  |`step-04-write-freeze`         |[03 → 04](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-03-postgres-repositories...step-04-write-freeze)   |
|05  |`step-05-copy`                 |[04 → 05](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-04-write-freeze...step-05-copy)                    |
|06  |`step-06-cutover`              |[05 → 06](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/step-05-copy...step-06-cutover)                         |
|07  |`step-07-remove-cassandra`     |Ø                                                                                                                                                   |

The full change, from the first state to the last state:
[`initial...final`](https://github.com/lunatech-labs/lunatech-cassandra-to-postgres-migration/compare/initial...final).

## Diagrams

Each diagram shows the modules after the step.

Note: the green boxes are new or changed in the step.

### Initial step (step-00):

```mermaid
flowchart LR
    subgraph s0 ["00: tightly coupled"]
        direction LR
        A0["service<br/>routes, rules, CQL"] --> C0[(Cassandra)]
    end
```

### Persistence abstraction (step-01)

```mermaid
flowchart LR
    subgraph s1 ["01: the persistence abstraction"]
        direction LR
        A0["service<br/>routes, rules"] --> P1(["persistence<br/>(traits)"])
	P1 --> PC1["persistence-cassandra<br/>(implementation)"]
        PC1 --> C1[(Cassandra)]
    end
    classDef new fill:#d4f4dd,stroke:#2b8a3e
    class P1,PC1 new
```

### Postgresql abstraction (step-02 & step-03)

```mermaid
flowchart LR
    subgraph s2 ["02 and 03: a second implementation"]
        direction LR
        A0["service<br/>routes, rules"] --> P1(["persistence<br/>(traits)"])
        P1 --> PC1["persistence-cassandra<br/>(implementation)"]
        P1 --> PP1["persistence-postgres<br/>(implementation)"]
        PC1 --> C1[(Cassandra)]
        PP1 --> S1[(Postgres)]
    end
    classDef new fill:#d4f4dd,stroke:#2b8a3e
    class PP1,S1 new
```

### Switching to Postgres and removing Cassandra (step-04, step-05, step-06, and step-07)

```mermaid
flowchart LR
    subgraph s7 ["07: Postgres only"]
        direction LR
        A0["service<br/>routes, rules"] --> P1(["persistence<br/>(traits)"])
        P1 --> PP1["persistence-postgres<br/>(implementation)"]
        PP1 --> S7[(Postgres)]
    end
```

## Usage

You need:

- JDK 21,
- sbt, and
- Docker.

Note: the following commands only cover the final state. For the commands covering the intermediate steps (i.e., with Cassandra), please refer to their respective README's.

1. Start Postgres:

   ```sh
   docker compose up -d
   ```

2. Start the service on port 8080.

   Note: the service applies the Flyway migrations during start-up.

   ```sh
   sbt service/run
   ```

3. In a different terminal, start the load generator:

   ```sh
   sbt "load-generator/run --devices 50 --campaigns 5 --rate 50"
   ```

4. Run the format check and the tests. The tests start Postgres with Testcontainers.

   ```sh
   sbt "scalafmtCheckAll; test"
   ```

If you use Colima, set these variables before you start sbt, so that Testcontainers can find Docker:

```sh
export DOCKER_HOST="unix://$HOME/.colima/default/docker.sock"
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```

### Load generator

The load generator creates the devices and the campaigns, then sends readings at the defined rate.

If the service gives 5xx or does not answer, the generator keeps the batch and sends it again later.

The load generator continues to sends new readings, keeping them until the service responds positively.

Every 10 seconds, the load generator logs the number of readings that it sent and the number of batches that wait.

### HTTP API

|Method and path                               |Result                                                                               |
|----------------------------------------------|-------------------------------------------------------------------------------------|
|`PUT /devices/{deviceId}`                     |Creates or replaces a device                                                         |
|`PUT /campaigns/{campaignId}`                 |Creates a campaign. A retry with the same body gives 200. A different body gives 409.|
|`POST /devices/{deviceId}/readings`           |Adds a batch of 1 to 500 readings                                                    |
|`GET /devices/{deviceId}/readings?from&to`    |Gives the readings of the device                                                     |
|`GET /campaigns/{campaignId}/readings?from&to`|Gives the readings of the campaign                                                   |
|`GET /health`                                 |Gives `{"status":"ok"}`                                                              |

## Data model mapping

### Cassandra: one table for each query

```mermaid
erDiagram
    direction TB
    devices {
        uuid device_id PK
        text name
        geo_location location "frozen UDT: latitude, longitude"
        set tags "set of text"
    }
    campaigns {
        uuid campaign_id PK
        text name
        timestamp starts_at
        timestamp ends_at
        set device_ids "set of uuid: a copy of the relation"
    }
    campaigns_by_device {
        uuid device_id PK "partition key"
        timestamp starts_at PK "clustering"
        uuid campaign_id PK "clustering"
        timestamp ends_at
    }
    readings_by_campaign {
        uuid campaign_id PK "partition key"
        timestamp recorded_at PK "clustering, DESC"
        uuid device_id PK "clustering"
        text metric PK "clustering"
        double value "TTL on each row"
    }
    readings_by_device {
        uuid device_id PK "partition key"
        timestamp recorded_at PK "clustering, DESC"
        text metric PK "clustering"
        double value "TTL on each row"
    }
    campaigns ||..o{ campaigns_by_device : "copied by the service"
    campaigns ||..o{ readings_by_campaign : "fan-out copy"
    devices ||..o{ campaigns_by_device : "copied by the service"
    devices ||..o{ readings_by_device : "written by the service"

    classDef blue fill:#DCEBFA,stroke:#A9CCEE
    class campaigns blue

    classDef green fill:#DDF3E4,stroke:#A8DBB9
    class devices green

    classDef peach fill:#FDE8D7,stroke:#F7C39B
    class readings_by_device peach

    classDef lavender fill:#E9E1F8,stroke:#C6B3EC
    class campaigns_by_device, readings_by_campaign lavender
```

### Postgres: one table for each entity

```mermaid
erDiagram
    direction TB
    devices {
        uuid device_id PK
        text name
        double_precision latitude "nullable, CHECK: both or none"
        double_precision longitude "nullable"
        text[] tags
    }
    campaigns {
        uuid campaign_id PK
        text name
        timestamptz starts_at
        timestamptz ends_at "CHECK: after starts_at"
    }
    campaign_devices {
        uuid campaign_id PK, FK
        uuid device_id PK, FK "indexed"
    }
    readings {
        uuid device_id PK, FK "FK added in step 07"
        timestamptz recorded_at PK "daily partitions"
        text metric PK
        double_precision value
    }
    devices ||--o{ campaign_devices : "is member of"
    devices ||--o{ readings : "records"
    campaigns ||--o{ campaign_devices : "has"

    classDef blue fill:#DCEBFA,stroke:#A9CCEE
    class campaigns blue

    classDef green fill:#DDF3E4,stroke:#A8DBB9
    class devices green

    classDef peach fill:#FDE8D7,stroke:#F7C39B
    class readings peach

    classDef lavender fill:#E9E1F8,stroke:#C6B3EC
    class campaign_devices lavender
```

### Mapping

|Cassandra                                       |PostgreSQL                                                   |
|------------------------------------------------|-------------------------------------------------------------|
|`frozen<geo_location>` UDT                      |2 nullable columns with a CHECK                              |
|`tags set<text>`                                |`text[]`                                                     |
|`campaigns.device_ids` and `campaigns_by_device`|`campaign_devices` join table                                |
|`readings_by_device` and `readings_by_campaign` |One `readings` table and a join through `campaign_devices`   |
|TTL on each row                                 |Daily partitions with a filter, old ones dropped.            |
|Logged batch                                    |Transaction                                                  |
|Upsert on each write                            |`INSERT … ON CONFLICT … DO UPDATE`                           |
|`timestamp` (milliseconds)                      |`timestamptz` (microseconds)                                 |

## Disclaimer: AI Usage

The code in this repository was fully generated using Claude Opus 5.5, thus the underlying domain, implementation, and data are completely anonymised from the client's.
The diagrams were generated by Claude and modified by @PeuTit.
The markdown tables were generated by Claude and modified by @PeuTit.
The text in the README was hand-written by @PeuTit.

## License

MIT. See [LICENSE](LICENSE).
