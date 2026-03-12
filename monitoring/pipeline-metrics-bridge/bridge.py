#!/usr/bin/env python3

"""Bridge authenticated NiFi metrics into a plain Prometheus scrape target.

NiFi 2.8 exposes native Prometheus metrics, but the endpoint is behind NiFi
authentication and Host header validation. The bridge keeps Prometheus and the
OTel Collector simple by absorbing those NiFi-specific requirements here.
"""

import json
import logging
import os
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg


LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s %(message)s",
)
LOGGER = logging.getLogger("pipeline-metrics-bridge")

BRIDGE_PORT = int(os.environ.get("BRIDGE_PORT", "9109"))
NIFI_BASE_URL = os.environ.get("NIFI_BASE_URL", "https://nifi:8443").rstrip("/")
NIFI_USERNAME = os.environ.get("NIFI_USERNAME", "admin")
NIFI_PASSWORD = os.environ.get("NIFI_PASSWORD", "NiFiDemo123456!")
NIFI_VERIFY_TLS = os.environ.get("NIFI_VERIFY_TLS", "false").lower() == "true"
NIFI_METRICS_PATH = os.environ.get("NIFI_METRICS_PATH", "/nifi-api/flow/metrics/prometheus")
# The bridge talks to NiFi over the Docker service name, but NiFi still expects
# requests to present an allowed external Host header.
NIFI_HOST_HEADER = os.environ.get("NIFI_HOST_HEADER", "localhost:8443")
NIFI_METRICS_CACHE_TTL_SECONDS = int(os.environ.get("NIFI_METRICS_CACHE_TTL_SECONDS", "5"))
NIFI_TIMEOUT_SECONDS = int(os.environ.get("NIFI_TIMEOUT_SECONDS", "10"))

POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "nifi_demo")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "nifi")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "nifi_demo_password")

POSTGRES_DSN = (
    f"host={POSTGRES_HOST} port={POSTGRES_PORT} dbname={POSTGRES_DB} "
    f"user={POSTGRES_USER} password={POSTGRES_PASSWORD} connect_timeout=5"
)


def build_ssl_context():
    if NIFI_VERIFY_TLS:
        return ssl.create_default_context()
    return ssl._create_unverified_context()


SSL_CONTEXT = build_ssl_context()


def escape_label_value(value):
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace("\n", "\\n")
        .replace('"', '\\"')
    )


def format_metric_line(name, value, labels=None):
    if labels:
        label_text = ",".join(f'{key}="{escape_label_value(val)}"' for key, val in sorted(labels.items()))
        return f"{name}{{{label_text}}} {value}"
    return f"{name} {value}"


class PipelineMetricsBridge:
    def __init__(self):
        # Scrapes can overlap because Prometheus and health checks are concurrent.
        # The lock prevents duplicate token refreshes and duplicate upstream hits.
        self._lock = threading.Lock()
        self._token = None
        self._nifi_cache = ""
        self._nifi_cache_timestamp = 0.0
        self._last_nifi_success = 0.0
        self._last_postgres_success = 0.0
        self._last_error = ""

    def _request_headers(self, include_auth=False):
        headers = {}
        if NIFI_HOST_HEADER:
            headers["Host"] = NIFI_HOST_HEADER
        if include_auth and self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        return headers

    def _authenticate(self):
        data = urllib.parse.urlencode(
            {"username": NIFI_USERNAME, "password": NIFI_PASSWORD}
        ).encode("utf-8")
        request = urllib.request.Request(
            f"{NIFI_BASE_URL}/nifi-api/access/token",
            data=data,
            headers={
                **self._request_headers(),
                "Content-Type": "application/x-www-form-urlencoded",
            },
            method="POST",
        )
        with urllib.request.urlopen(
            request, context=SSL_CONTEXT, timeout=NIFI_TIMEOUT_SECONDS
        ) as response:
            token = response.read().decode("utf-8").strip()
            if not token:
                raise RuntimeError("NiFi returned an empty access token")
            self._token = token

    def _fetch_nifi_metrics(self):
        now = time.time()
        if self._nifi_cache and now - self._nifi_cache_timestamp < NIFI_METRICS_CACHE_TTL_SECONDS:
            return True, self._nifi_cache, False

        with self._lock:
            now = time.time()
            if self._nifi_cache and now - self._nifi_cache_timestamp < NIFI_METRICS_CACHE_TTL_SECONDS:
                return True, self._nifi_cache, False

            if not self._token:
                self._authenticate()

            for attempt in range(2):
                # NiFi tokens can expire independently of the bridge process.
                # One forced re-auth keeps the bridge resilient without hiding
                # persistent auth failures.
                request = urllib.request.Request(
                    f"{NIFI_BASE_URL}{NIFI_METRICS_PATH}",
                    headers=self._request_headers(include_auth=True),
                    method="GET",
                )
                try:
                    with urllib.request.urlopen(
                        request, context=SSL_CONTEXT, timeout=NIFI_TIMEOUT_SECONDS
                    ) as response:
                        body = response.read().decode("utf-8", errors="replace")
                        self._nifi_cache = body
                        self._nifi_cache_timestamp = time.time()
                        self._last_nifi_success = self._nifi_cache_timestamp
                        return True, body, True
                except urllib.error.HTTPError as exc:
                    if exc.code == 401 and attempt == 0:
                        self._authenticate()
                        continue
                    details = exc.read().decode("utf-8", errors="replace")
                    raise RuntimeError(
                        f"Unable to fetch NiFi metrics: HTTP {exc.code}: {details}"
                    ) from exc

        raise RuntimeError("Unable to fetch NiFi metrics after refreshing token")

    def _query_postgres_metrics(self):
        row_count = 0
        ingest_age_seconds = 0.0
        event_age_seconds = 0.0

        # We expose both landing-table freshness and source-event freshness so
        # operators can separate "NiFi is writing" from "the upstream stream is
        # still current."
        query = """
            SELECT
                COUNT(*)::BIGINT AS row_count,
                EXTRACT(EPOCH FROM (NOW() - COALESCE(MAX(ingested_at), NOW())))::DOUBLE PRECISION AS ingest_age_seconds
            FROM weather_measurements
        """
        event_age_query = """
            SELECT
                EXTRACT(EPOCH FROM (NOW() - COALESCE(MAX(event_ts), NOW())))::DOUBLE PRECISION AS event_age_seconds
            FROM weather_measurements_typed
        """

        with psycopg.connect(POSTGRES_DSN) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query)
                row_count, ingest_age_seconds = cursor.fetchone()
                cursor.execute(event_age_query)
                (event_age_seconds,) = cursor.fetchone()

        self._last_postgres_success = time.time()
        return {
            "row_count": row_count or 0,
            "ingest_age_seconds": float(ingest_age_seconds or 0.0),
            "event_age_seconds": float(event_age_seconds or 0.0),
        }

    def _custom_metrics(self, nifi_up, postgres_up, postgres_metrics, started_at, nifi_was_refreshed):
        lines = [
            "# HELP nifi_demo_bridge_nifi_up Whether the bridge successfully refreshed NiFi metrics during this scrape.",
            "# TYPE nifi_demo_bridge_nifi_up gauge",
            format_metric_line("nifi_demo_bridge_nifi_up", int(nifi_up)),
            "# HELP nifi_demo_bridge_postgres_up Whether the bridge successfully queried PostgreSQL during this scrape.",
            "# TYPE nifi_demo_bridge_postgres_up gauge",
            format_metric_line("nifi_demo_bridge_postgres_up", int(postgres_up)),
            "# HELP nifi_demo_bridge_nifi_cache_age_seconds Age of the cached NiFi metrics payload in seconds.",
            "# TYPE nifi_demo_bridge_nifi_cache_age_seconds gauge",
            format_metric_line(
                "nifi_demo_bridge_nifi_cache_age_seconds",
                round(max(time.time() - self._nifi_cache_timestamp, 0.0), 3),
            ),
            "# HELP nifi_demo_bridge_nifi_metrics_refreshed Whether the bridge pulled a fresh NiFi metrics payload instead of serving the cache.",
            "# TYPE nifi_demo_bridge_nifi_metrics_refreshed gauge",
            format_metric_line("nifi_demo_bridge_nifi_metrics_refreshed", int(nifi_was_refreshed)),
            "# HELP nifi_demo_bridge_last_nifi_success_timestamp_seconds Unix timestamp of the last successful NiFi metrics fetch.",
            "# TYPE nifi_demo_bridge_last_nifi_success_timestamp_seconds gauge",
            format_metric_line("nifi_demo_bridge_last_nifi_success_timestamp_seconds", round(self._last_nifi_success, 3)),
            "# HELP nifi_demo_bridge_last_postgres_success_timestamp_seconds Unix timestamp of the last successful PostgreSQL query.",
            "# TYPE nifi_demo_bridge_last_postgres_success_timestamp_seconds gauge",
            format_metric_line(
                "nifi_demo_bridge_last_postgres_success_timestamp_seconds",
                round(self._last_postgres_success, 3),
            ),
            "# HELP nifi_demo_bridge_scrape_duration_seconds End-to-end bridge scrape duration in seconds.",
            "# TYPE nifi_demo_bridge_scrape_duration_seconds gauge",
            format_metric_line("nifi_demo_bridge_scrape_duration_seconds", round(time.time() - started_at, 6)),
            "# HELP nifi_demo_weather_measurements_row_count Row count in the weather_measurements landing table.",
            "# TYPE nifi_demo_weather_measurements_row_count gauge",
            format_metric_line(
                "nifi_demo_weather_measurements_row_count",
                postgres_metrics["row_count"],
                {"table": "weather_measurements"},
            ),
            "# HELP nifi_demo_weather_measurements_ingest_age_seconds Seconds since the newest row was ingested into weather_measurements.",
            "# TYPE nifi_demo_weather_measurements_ingest_age_seconds gauge",
            format_metric_line(
                "nifi_demo_weather_measurements_ingest_age_seconds",
                round(postgres_metrics["ingest_age_seconds"], 3),
                {"table": "weather_measurements"},
            ),
            "# HELP nifi_demo_weather_measurements_event_age_seconds Seconds since the newest source event time in weather_measurements_typed.",
            "# TYPE nifi_demo_weather_measurements_event_age_seconds gauge",
            format_metric_line(
                "nifi_demo_weather_measurements_event_age_seconds",
                round(postgres_metrics["event_age_seconds"], 3),
                {"table": "weather_measurements_typed"},
            ),
        ]

        if self._last_error:
            lines.extend(
                [
                    "# HELP nifi_demo_bridge_last_error_info Last bridge error as an info-style metric.",
                    "# TYPE nifi_demo_bridge_last_error_info gauge",
                    format_metric_line(
                        "nifi_demo_bridge_last_error_info",
                        1,
                        {"message": self._last_error[:200]},
                    ),
                ]
            )

        return "\n".join(lines) + "\n"

    def health(self):
        return {
            "nifi_up": bool(self._last_nifi_success),
            "postgres_up": bool(self._last_postgres_success),
            "last_nifi_success": self._last_nifi_success,
            "last_postgres_success": self._last_postgres_success,
            "nifi_metrics_cache_age_seconds": max(time.time() - self._nifi_cache_timestamp, 0.0)
            if self._nifi_cache_timestamp
            else None,
            "last_error": self._last_error or None,
        }

    def metrics(self):
        started_at = time.time()
        nifi_up = False
        postgres_up = False
        nifi_was_refreshed = False
        nifi_payload = ""
        postgres_metrics = {
            "row_count": 0,
            "ingest_age_seconds": 0.0,
            "event_age_seconds": 0.0,
        }

        try:
            nifi_up, nifi_payload, nifi_was_refreshed = self._fetch_nifi_metrics()
            self._last_error = ""
        except Exception as exc:  # noqa: BLE001
            LOGGER.warning("NiFi metrics fetch failed: %s", exc)
            self._last_error = str(exc)
            nifi_payload = self._nifi_cache

        try:
            postgres_metrics = self._query_postgres_metrics()
            postgres_up = True
            if not self._last_error:
                self._last_error = ""
        except Exception as exc:  # noqa: BLE001
            LOGGER.warning("PostgreSQL metrics query failed: %s", exc)
            self._last_error = str(exc)

        custom_payload = self._custom_metrics(
            nifi_up=nifi_up,
            postgres_up=postgres_up,
            postgres_metrics=postgres_metrics,
            started_at=started_at,
            nifi_was_refreshed=nifi_was_refreshed,
        )
        # Keep the upstream NiFi exposition untouched and append demo-specific
        # health metrics after it so Prometheus sees a single scrape target.
        if nifi_payload and not nifi_payload.endswith("\n"):
            nifi_payload += "\n"
        return f"{nifi_payload}{custom_payload}"


BRIDGE = PipelineMetricsBridge()


class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802
        if self.path == "/healthz":
            payload = json.dumps(BRIDGE.health()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if self.path not in ("/", "/metrics"):
            self.send_response(404)
            self.end_headers()
            return

        payload = BRIDGE.metrics().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        try:
            self.wfile.write(payload)
        except BrokenPipeError:
            LOGGER.warning("Client disconnected before metrics response completed")

    def log_message(self, format_string, *args):  # noqa: A003
        LOGGER.info("%s - %s", self.address_string(), format_string % args)


def main():
    server = ThreadingHTTPServer(("0.0.0.0", BRIDGE_PORT), MetricsHandler)
    LOGGER.info("Pipeline metrics bridge listening on port %s", BRIDGE_PORT)
    server.serve_forever()


if __name__ == "__main__":
    main()
