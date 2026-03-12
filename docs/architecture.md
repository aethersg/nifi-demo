# Architecture

## Goal

The demo shows a production-style pattern rather than a toy flow:

- ingest a real public stream,
- normalize payloads before storage,
- separate runtime configuration from flow definition,
- document enough context for a junior engineer to operate it safely.

## Why this source

The selected source is TDengine's public MQTT weather feed:

- no account or API key is required,
- it is a true stream rather than a polled HTTP feed,
- messages are already JSON,
- the payload shape is simple enough for a first NiFi demo but still realistic.

Reference:

- [TDengine public MQTT examples](https://docs.tdengine.com/cloud/mqtt/)

## System diagram

```mermaid
flowchart TB
    subgraph Internet
        SRC["Public MQTT broker<br/>mqtt.tdengine.com:1883<br/>topic: weather"]
    end

    subgraph DemoStack["Local demo stack"]
        NIFI["Apache NiFi 2.8.0"]
        PG["PostgreSQL 16"]
        BRIDGE["Pipeline metrics bridge"]
        OTEL["OpenTelemetry Collector"]
        PROM["Prometheus"]
        GRAFANA["Grafana"]
    end

    SRC -->|MQTT subscribe| NIFI
    NIFI -->|JDBC insert| PG
    NIFI -->|authenticated Prometheus scrape| BRIDGE
    PG -->|freshness SQL| BRIDGE
    BRIDGE -->|Prometheus scrape| OTEL
    OTEL -->|Prometheus exporter| PROM
    PROM -->|dashboards| GRAFANA
```

## NiFi flow diagram

```mermaid
flowchart LR
    A["Consume Public MQTT Weather Feed<br/>ConsumeMQTT"] -->|Message| B["Normalize Weather Payload<br/>QueryRecord"]
    B -->|normalized| C["Insert Weather Rows<br/>PutDatabaseRecord"]
```

## Processing design

### 1. `ConsumeMQTT`

Responsibility:

- subscribe to the public broker,
- receive each MQTT message as one FlowFile,
- keep the source integration native to NiFi.

Why not poll HTTP:

- the requirement is to show a stream,
- MQTT demonstrates event-driven ingestion better than a scheduled pull.

### 2. `QueryRecord`

Responsibility:

- rename source fields into SQL-safe snake_case,
- keep the database schema understandable for downstream teams,
- preserve a clear one-to-one mapping from source to table columns.

This is where source-specific shaping lives. If the upstream payload changes, this is the main place to update first.

### 3. `PutDatabaseRecord`

Responsibility:

- insert normalized records into PostgreSQL,
- keep the sink logic generic and controller-service driven,
- avoid hand-built SQL strings in the flow.

## Data model

The PostgreSQL landing table is intentionally relational, not a raw JSON blob table.

Benefits:

- easy SQL querying for demos,
- easier BI and reporting,
- junior engineers can inspect data without understanding JSONB operators first.
- the original event timestamp can be preserved exactly as received from the source.

The timestamp design is split deliberately:

- `weather_measurements.ts` stores the source timestamp string exactly as received.
- `weather_measurements_typed.event_ts` exposes the typed `TIMESTAMPTZ` projection for downstream SQL.

### Source-to-database mapping

| Source field | Database column | Type |
| --- | --- | --- |
| `ts` | `ts` | `TEXT` |
| `Station_ID` | `station_id` | `TEXT` |
| `Site_ID` | `site_id` | `TEXT` |
| `Fleet` | `fleet` | `TEXT` |
| `Location` | `location` | `TEXT` |
| `POA_Irradiance_Wm2` | `poa_irradiance_wm2` | `DOUBLE PRECISION` |
| `GHI_Wm2` | `ghi_wm2` | `DOUBLE PRECISION` |
| `DNI_Wm2` | `dni_wm2` | `DOUBLE PRECISION` |
| `Ambient_Temperature_C` | `ambient_temperature_c` | `DOUBLE PRECISION` |
| `Module_Temperature_C` | `module_temperature_c` | `DOUBLE PRECISION` |
| `Wind_Speed_mps` | `wind_speed_mps` | `DOUBLE PRECISION` |
| `Wind_Direction_deg` | `wind_direction_deg` | `DOUBLE PRECISION` |
| `Humidity_%` | `humidity_pct` | `DOUBLE PRECISION` |
| constant | `source_topic` | `TEXT` |
| database default | `ingested_at` | `TIMESTAMPTZ` |

### Typed SQL view

`weather_measurements_typed` casts the raw `ts` column into `event_ts TIMESTAMPTZ`.

This gives a simple two-layer pattern:

- landing table for reliable ingestion,
- typed view for analytics and reporting.

## Why the architecture is split this way

- Runtime config belongs in Docker and environment variables.
- Flow construction belongs in the NiFi REST bootstrap.
- Schema ownership belongs in SQL migrations.
- Monitoring fan-in belongs in the OTel collector.
- Dashboard ownership belongs in Grafana provisioning.

That split makes ownership clearer:

- platform engineer: container/runtime,
- integration engineer: NiFi flow,
- data engineer or analyst: SQL schema and queries.
- observability engineer: collector and dashboard layer.
