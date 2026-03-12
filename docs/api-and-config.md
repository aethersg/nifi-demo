# API And Config

This demo intentionally shows two configuration layers.

## Layer 1: runtime configuration

Runtime configuration is handled through [docker-compose.yml](../docker-compose.yml).

Main examples:

- NiFi single-user credentials
- NiFi HTTPS bind host and port
- NiFi JVM sizing
- PostgreSQL database name, user, and password
- Grafana admin credentials
- JDBC driver baked into the NiFi image
- OTel Collector scrape/export config
- Postgres role password and schema reconciliation on every Postgres startup

This is infrastructure configuration. It answers: "How does NiFi run?"

## Layer 2: flow provisioning through the NiFi API

Flow provisioning is handled by [scripts/bootstrap_nifi_demo.py](../scripts/bootstrap_nifi_demo.py).

This is application configuration. It answers: "What should NiFi do?"

The script does the following:

1. Authenticates to `POST /nifi-api/access/token`.
2. Finds the root process group.
3. Creates or reuses a parameter context.
4. Creates the demo process group.
5. Creates controller services:
   - `JsonTreeReader`
   - `JsonRecordSetWriter`
   - `DBCPConnectionPool`
6. Enables and waits for the controller services.
7. Creates processors:
   - `ConsumeMQTT`
   - `QueryRecord`
   - `PutDatabaseRecord`
8. Creates the processor connections.
9. Starts the process group.

## Sequence diagram

```mermaid
sequenceDiagram
    participant O as Operator
    participant B as Bootstrap Script
    participant N as NiFi API
    participant P as PostgreSQL

    O->>B: run make bootstrap
    B->>N: request access token
    B->>N: create parameter context
    B->>N: create process group
    B->>N: create controller services
    B->>N: enable controller services
    B->>N: create processors and connections
    B->>N: start process group
    N->>P: connect through JDBC
```

## Parameters used by the flow

The parameter context keeps environment-like values out of the processor definitions:

- `demo.mqtt.broker.uri`
- `demo.mqtt.topic`
- `demo.db.jdbc.url`
- `demo.db.table`

This is the main place to change the demo if:

- the stream topic changes,
- the broker changes,
- the sink database moves,
- the table name changes.

Database credentials are handled differently:

- `POSTGRES_USER`
- `POSTGRES_PASSWORD`

These are injected directly into the NiFi `DBCPConnectionPool` from container runtime environment, which is more reliable than carrying the sensitive database password through the demo parameter context.

The database schema is also enforced at container startup:

- [entrypoint.sh](../infra/postgres/entrypoint.sh) waits for Postgres to be ready
- resets the application role password to the configured runtime value
- reapplies [01-weather-schema.sql](../db/init/01-weather-schema.sql)

That means `weather_measurements` and `weather_measurements_typed` are recreated if missing after a restart, even when the database volume already exists.

## Monitoring configuration

NiFi `2.8.0` exposes a native Prometheus endpoint at `/nifi-api/flow/metrics/prometheus`, but it requires NiFi authentication.

For that reason, the monitoring stack uses a small bridge service instead of `PrometheusReportingTask`:

1. The bridge authenticates to NiFi with the same single-user credentials.
2. The bridge fetches the native Prometheus payload from NiFi.
3. The bridge appends PostgreSQL landing-table freshness metrics.
4. The OTel Collector scrapes the bridge.
5. Prometheus scrapes the OTel Collector exporter.
6. Grafana reads from Prometheus.

This keeps the latest NiFi line while avoiding token-management logic inside Prometheus.

## Operator commands

Start the stack:

```bash
make up
```

Bootstrap the flow:

```bash
make bootstrap
```

If you want a separate demo process group without deleting the old one:

```bash
docker exec nifi sh -lc 'NIFI_DEMO_PROCESS_GROUP_NAME="Weather MQTT Ingest Demo v2" python3 /opt/nifi/demo-scripts/bootstrap_nifi_demo.py'
```

## Important implementation note

The bootstrap is designed for a clean or mostly clean process group. It does not attempt a full "reconcile desired state" operation like Terraform would. If the flow definition changes materially, the safest reset path is:

```bash
make reset
make up
make bootstrap
```
