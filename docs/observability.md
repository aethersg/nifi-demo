# Observability

## Goal

The monitoring layer answers three operator questions:

1. Is NiFi exposing pipeline metrics successfully?
2. Are queues or processor work totals behaving abnormally?
3. Is data still landing in PostgreSQL recently enough to trust the demo?

## Why there is a bridge

Apache NiFi `2.8.0` does not expose `PrometheusReportingTask` in the running image.

It does expose a native Prometheus endpoint:

- `GET /nifi-api/flow/metrics/prometheus`

However, that endpoint requires a NiFi access token. Prometheus is not a good place to manage rotating NiFi tokens, so the stack includes a very small bridge service:

- it authenticates to NiFi,
- it sends the NiFi-approved `Host` header while talking to the Docker service name,
- scrapes the native NiFi Prometheus payload,
- appends PostgreSQL freshness metrics,
- republishes a plain `/metrics` endpoint for the collector.

## Monitoring diagram

```mermaid
flowchart LR
    NIFI["NiFi 2.8.0<br/>/nifi-api/flow/metrics/prometheus"] -->|Bearer token| BRIDGE["Pipeline metrics bridge"]
    PG["PostgreSQL<br/>weather_measurements"] -->|SQL freshness queries| BRIDGE
    BRIDGE -->|scrape| OTEL["OpenTelemetry Collector"]
    OTEL -->|prometheus exporter| PROM["Prometheus"]
    PROM -->|datasource| GRAF["Grafana"]
```

## What is monitored

From NiFi native metrics:

- processor item totals,
- processor byte totals,
- connection queue depth,
- task duration totals,
- JVM and repository health metrics,
- bulletin metrics when present.

From the bridge:

- `nifi_demo_bridge_nifi_up`
- `nifi_demo_bridge_postgres_up`
- `nifi_demo_bridge_nifi_cache_age_seconds`
- `nifi_demo_weather_measurements_row_count`
- `nifi_demo_weather_measurements_ingest_age_seconds`
- `nifi_demo_weather_measurements_event_age_seconds`

## Alerting

Grafana provisions one queue-growth alert rule:

- title: `Queue backlog growing quickly`
- scope: every NiFi connection series
- condition: queue depth grows by more than `25` items in `5` minutes and the queue still holds more than `25` items
- hold time: `2m`

This is designed to catch sudden backlogs without firing on one-scrape spikes that self-clear.

The repo provisions the rule itself. Notification delivery is intentionally left unbound so teams can attach the contact point that matches their environment.

## Dashboard design

The shipped Grafana dashboard emphasizes operator triage first:

- bridge health,
- sink freshness,
- landing-table row count,
- queue depth by connection,
- items processed by processor,
- bytes written by processor,
- task duration growth.

That is deliberate. Junior engineers usually need to answer "is the demo moving?" before they need deep JVM analysis.

## Operator checks

Open the dashboard:

- URL: [http://localhost:3000](http://localhost:3000)
- username: `admin` by default
- password: `GrafanaDemo123456!` by default

Healthy signs:

- `NiFi Metrics Bridge` shows `Up`
- `Postgres Query Health` shows `Up`
- `DB Ingest Age` stays low
- `Rows In Landing Table` increases over time
- queue depth stays near zero

Alerting signs:

- no active `Queue backlog growing quickly` alerts under the `NiFi Demo` folder during normal operation

## Troubleshooting

### Grafana has no data

Check in order:

1. `docker compose ps`
2. `make logs-monitoring`
3. `http://localhost:9090/targets`
4. `http://localhost:3000`

### Bridge is up but NiFi metric health is down

Most likely causes:

- NiFi credentials changed in `.env`
- NiFi is still starting
- NiFi HTTPS is reachable but token issuance failed

### PostgreSQL health is down in the bridge

Most likely causes:

- the `nifi` role password drifted from `.env`
- the landing table is missing
- PostgreSQL started but the schema reconciliation wrapper failed
