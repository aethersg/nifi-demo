# NiFi Demo: Public Stream to Database

This repository bootstraps a junior-friendly Apache NiFi demo that shows three things end to end:

1. NiFi ingesting a live public data stream.
2. NiFi being configured through runtime configuration and the NiFi REST API.
3. Streamed JSON being normalized into a relational PostgreSQL table with a documented schema.
4. An OpenTelemetry-based monitoring stack observing the NiFi pipeline and sink freshness.

The live source is the public TDengine MQTT weather telemetry feed on `tcp://mqtt.tdengine.com:1883`, topic `weather`.

## What the demo contains

- `docker-compose.yml`: NiFi + PostgreSQL runtime.
- `monitoring/pipeline-metrics-bridge/bridge.py`: token-aware bridge that re-exposes NiFi 2.8 Prometheus metrics and appends database freshness metrics.
- `monitoring/otel-collector/config.yaml`: OpenTelemetry Collector scrape and export pipeline.
- `monitoring/grafana/dashboards/nifi-pipeline-overview.json`: prebuilt Grafana dashboard for the pipeline.
- `monitoring/grafana/provisioning/alerting/queue-growth-rules.yml`: Grafana-managed queue-growth alerts for NiFi connections.
- `infra/nifi/Dockerfile`: custom NiFi image with the PostgreSQL JDBC driver.
- `db/init/01-weather-schema.sql`: database schema for the weather feed.
- `scripts/bootstrap_nifi_demo.py`: REST API bootstrap for the NiFi process group, controller services, processors, and connections.
- `docs/architecture.md`: architecture and diagrams.
- `docs/api-and-config.md`: how configuration and API provisioning work.
- `docs/observability.md`: monitoring architecture, diagrams, and dashboard notes.
- `docs/handoff-runbook.md`: operator runbook for junior engineers.

## Quick start

```bash
cp .env.example .env
make up
make bootstrap
```

Then open [https://localhost:8443/nifi/](https://localhost:8443/nifi/) and log in with the credentials from `.env`.

Monitoring URLs:

- NiFi UI: [https://localhost:8443/nifi/](https://localhost:8443/nifi/)
- Grafana: [http://localhost:3000](http://localhost:3000)
- Prometheus: [http://localhost:9090](http://localhost:9090)
- OTLP gRPC: `localhost:4317`
- OTLP HTTP: `localhost:4318`

Grafana credentials default to `admin` / `GrafanaDemo123456!` unless overridden in `.env`.

To inspect the database:

```bash
docker exec -it nifi-demo-postgres psql -U nifi -d nifi_demo
```

Example query:

```sql
SELECT ts, site_id, ambient_temperature_c, humidity_pct
FROM weather_measurements
ORDER BY ingested_at DESC
LIMIT 10;
```

Typed view example:

```sql
SELECT event_ts, site_id, ambient_temperature_c, humidity_pct
FROM weather_measurements_typed
ORDER BY ingest_id DESC
LIMIT 10;
```

## Expected flow

```mermaid
flowchart LR
    A["TDengine public MQTT broker<br/>topic: weather"] --> B["NiFi ConsumeMQTT"]
    B --> C["NiFi QueryRecord<br/>normalize field names"]
    C --> D["NiFi PutDatabaseRecord"]
    D --> E["PostgreSQL weather_measurements"]
    B -. pipeline metrics .-> F["NiFi native Prometheus endpoint"]
    F --> G["Pipeline metrics bridge<br/>NiFi auth + DB freshness"]
    G --> H["OpenTelemetry Collector"]
    H --> I["Prometheus"]
    I --> J["Grafana dashboard"]
```

## Operating notes

- `make bootstrap` runs the REST bootstrap from inside the NiFi container. That avoids host TLS and Python differences.
- Database credentials are injected directly into the NiFi `DBCPConnectionPool` from container environment variables.
- The landing table stores the source event timestamp as raw text in `ts`; use `weather_measurements_typed` for a typed `TIMESTAMPTZ` view.
- The Postgres startup wrapper reapplies the role password and schema on every container start, not only first initialization.
- NiFi `2.8.0` does not ship `PrometheusReportingTask`, but it does expose `/nifi-api/flow/metrics/prometheus`. The bridge container handles NiFi token auth, uses the approved NiFi host header, and republishes those metrics for the OTel collector.
- Grafana provisions a queue-growth alert for every NiFi connection series. It fires when queue depth grows by more than `25` FlowFiles within `5` minutes and stays above `25` items for `2` minutes.
- If you change the bootstrap script or schema and want a clean rerun, use `make reset` and then start again.
- The bootstrap is additive. It creates the process group if it does not exist. It is not intended to refactor an already customized flow.

## Alerting

The default alert is intentionally simple and operator-facing:

- rule name: `Queue backlog growing quickly`
- scope: every NiFi `Connection`
- signal: queue depth delta over `5m`
- threshold: growth `> 25` and current queue `> 25`
- hold time: `2m`

The alert rule is Grafana-managed and appears under the `NiFi Demo` folder in the Alerting UI.

The repo provisions the alert rule itself, not an outbound notification target.

If you want notifications outside the Grafana UI, add a contact point in Grafana and attach it to the default notification policy.

## Further reading

- [Architecture](docs/architecture.md)
- [API and Config](docs/api-and-config.md)
- [Observability](docs/observability.md)
- [Handoff Runbook](docs/handoff-runbook.md)
