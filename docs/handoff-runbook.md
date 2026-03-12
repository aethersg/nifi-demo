# Handoff Runbook

## Audience

This document is for junior engineers who need to start, verify, and troubleshoot the demo without reverse-engineering the repository.

## Standard operating procedure

### Start from scratch

```bash
cp .env.example .env
make up
make bootstrap
```

### Open the UI

- URL: [https://localhost:8443/nifi/](https://localhost:8443/nifi/)
- username: from `.env`
- password: from `.env`

Monitoring:

- Grafana: [http://localhost:3000](http://localhost:3000)
- Prometheus: [http://localhost:9090](http://localhost:9090)
- Grafana username: from `.env` or default `admin`
- Grafana password: from `.env` or default `GrafanaDemo123456!`

### Verify the flow is running

Look for a process group named `Weather MQTT Ingest Demo`.

Expected processor states:

- `Consume Public MQTT Weather Feed`: `RUNNING`
- `Normalize Weather Payload`: `RUNNING`
- `Insert Weather Rows`: `RUNNING`

Expected behavior:

- bytes and FlowFile counters should steadily increase,
- no queued FlowFiles should build up between processors under normal conditions.

## Verify monitoring

In Grafana, open `NiFi Pipeline Overview`.

Expected behavior:

- `NiFi Metrics Bridge`: `Up`
- `Postgres Query Health`: `Up`
- `Rows In Landing Table`: increasing
- `DB Ingest Age`: low and stable
- `Queue Depth By Connection`: usually near zero
- no active `Queue backlog growing quickly` alerts during normal operation

## Verify the database

Connect:

```bash
docker exec -it nifi-demo-postgres psql -U nifi -d nifi_demo
```

Useful queries:

```sql
SELECT COUNT(*) FROM weather_measurements;
```

```sql
SELECT ts, site_id, ambient_temperature_c, humidity_pct
FROM weather_measurements
ORDER BY ingested_at DESC
LIMIT 10;
```

```sql
SELECT event_ts, site_id, ambient_temperature_c, humidity_pct
FROM weather_measurements_typed
ORDER BY ingest_id DESC
LIMIT 10;
```

```sql
SELECT site_id, COUNT(*) AS rows_ingested
FROM weather_measurements
GROUP BY site_id
ORDER BY rows_ingested DESC
LIMIT 10;
```

## Troubleshooting

### Problem: `make bootstrap` succeeds but processors are not running

Check:

- controller services are enabled,
- the process group is valid,
- the broker URI and topic are unchanged,
- the database is healthy.

Most common fix:

```bash
make reset
make up
make bootstrap
```

### Problem: NiFi starts but UI is unreachable

Check:

- Docker is running,
- port `8443` is free,
- the NiFi container is healthy with `make ps`.

### Problem: database rows are not increasing

Check in order:

1. `ConsumeMQTT` is receiving messages.
2. `Normalize Weather Payload` has no validation errors.
3. `Insert Weather Rows` has no failure bulletins.
4. PostgreSQL is healthy.

Note:

The database schema is reconciled on every Postgres container start. If `weather_measurements` or `weather_measurements_typed` is missing after a restart, that indicates the Postgres startup wrapper did not run correctly and the first place to inspect is the `postgres` container logs.

### Problem: Grafana dashboard is empty

Check in order:

1. `make logs-monitoring`
2. Prometheus target status at [http://localhost:9090/targets](http://localhost:9090/targets)
3. bridge health at `http://localhost:9109/healthz` from inside Docker networking
4. whether NiFi credentials in `.env` still match the running NiFi instance

### Problem: queue-growth alert is firing

Check in order:

1. the connection named in the alert labels
2. whether `ConsumeMQTT` is outpacing `Normalize Weather Payload`
3. whether `Normalize Weather Payload` is outpacing `Insert Weather Rows`
4. whether the database sink is slow or failing

Normal fix pattern:

- inspect NiFi bulletins first
- verify Postgres health
- check whether the alert cleared after backlog drained

### Problem: credentials changed

If `.env` changes after the stack already exists, restart from clean state:

```bash
make reset
make up
make bootstrap
```

## Ownership guidance

If a junior engineer needs to modify the demo, use this order:

1. Change `.env` or `docker-compose.yml` for runtime behavior.
2. Change `db/init/01-weather-schema.sql` for table design.
3. Change `scripts/bootstrap_nifi_demo.py` for NiFi flow logic.
4. Update the docs after every structural change.
