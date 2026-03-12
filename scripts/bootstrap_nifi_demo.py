#!/usr/bin/env python3

"""Provision the demo NiFi flow through the NiFi REST API.

The script keeps infrastructure concerns in Docker Compose and uses the NiFi
API only for flow definition. That split makes it easier for junior engineers
to tell whether a change belongs to runtime, flow, or schema ownership.
"""

import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


BASE_URL = os.environ.get("NIFI_BASE_URL", "https://localhost:8443")
API_BASE = f"{BASE_URL}/nifi-api"
USERNAME = os.environ.get("NIFI_USERNAME", "admin")
PASSWORD = os.environ.get("NIFI_PASSWORD", "NiFiDemo123456!")
VERIFY_TLS = os.environ.get("NIFI_VERIFY_TLS", "false").lower() == "true"
NIFI_VERSION = os.environ.get("NIFI_VERSION", "2.8.0")
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "nifi_demo")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "nifi")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "nifi_demo_password")

DEMO_PROCESS_GROUP_NAME = os.environ.get("NIFI_DEMO_PROCESS_GROUP_NAME", "Weather MQTT Ingest Demo")
DEMO_PARAMETER_CONTEXT_NAME = os.environ.get("NIFI_DEMO_PARAMETER_CONTEXT_NAME", "weather-mqtt-demo")

PARAMETERS = [
    # Parameter context values are for operationally safe values that a junior
    # engineer may need to change without rebuilding the flow.
    {
        "parameter": {
            "name": "demo.mqtt.broker.uri",
            "value": "tcp://mqtt.tdengine.com:1883",
            "description": "Public TDengine MQTT broker URI",
            "sensitive": False,
        }
    },
    {
        "parameter": {
            "name": "demo.mqtt.topic",
            "value": "weather",
            "description": "MQTT topic containing weather telemetry",
            "sensitive": False,
        }
    },
    {
        "parameter": {
            "name": "demo.db.jdbc.url",
            "value": f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}",
            "description": "PostgreSQL JDBC URL inside Docker Compose",
            "sensitive": False,
        }
    },
    {
        "parameter": {
            "name": "demo.db.table",
            "value": "weather_measurements",
            "description": "Target table for structured weather telemetry",
            "sensitive": False,
        }
    },
]

NORMALIZATION_SQL = """
SELECT
  "ts" AS "ts",
  "Station_ID" AS "station_id",
  "Site_ID" AS "site_id",
  "Fleet" AS "fleet",
  "Location" AS "location",
  "POA_Irradiance_Wm2" AS "poa_irradiance_wm2",
  "GHI_Wm2" AS "ghi_wm2",
  "DNI_Wm2" AS "dni_wm2",
  "Ambient_Temperature_C" AS "ambient_temperature_c",
  "Module_Temperature_C" AS "module_temperature_c",
  "Wind_Speed_mps" AS "wind_speed_mps",
  "Wind_Direction_deg" AS "wind_direction_deg",
  "Humidity_%" AS "humidity_pct",
  'weather' AS "source_topic"
FROM FLOWFILE
""".strip()

CONTROLLER_SERVICE_BUNDLES = {
    "org.apache.nifi.json.JsonTreeReader": {
        "group": "org.apache.nifi",
        "artifact": "nifi-record-serialization-services-nar",
        "version": NIFI_VERSION,
    },
    "org.apache.nifi.json.JsonRecordSetWriter": {
        "group": "org.apache.nifi",
        "artifact": "nifi-record-serialization-services-nar",
        "version": NIFI_VERSION,
    },
    "org.apache.nifi.dbcp.DBCPConnectionPool": {
        "group": "org.apache.nifi",
        "artifact": "nifi-dbcp-service-nar",
        "version": NIFI_VERSION,
    },
}


def build_ssl_context():
    if VERIFY_TLS:
        return ssl.create_default_context()
    return ssl._create_unverified_context()


SSL_CONTEXT = build_ssl_context()


class NiFiApi:
    def __init__(self, api_base, username, password):
        self.api_base = api_base.rstrip("/")
        self.username = username
        self.password = password
        self.token = None

    def request(self, method, path, body=None, headers=None, content_type="application/json", expected=(200, 201, 202)):
        url = f"{self.api_base}{path}"
        request_headers = headers.copy() if headers else {}
        data = None
        if self.token:
            request_headers["Authorization"] = f"Bearer {self.token}"
        if body is not None:
            if content_type == "application/json":
                data = json.dumps(body).encode("utf-8")
            else:
                data = body.encode("utf-8")
            request_headers["Content-Type"] = content_type
        request = urllib.request.Request(url, data=data, headers=request_headers, method=method)
        try:
            with urllib.request.urlopen(request, context=SSL_CONTEXT) as response:
                payload = response.read().decode("utf-8")
                if response.status not in expected:
                    raise RuntimeError(f"{method} {path} returned unexpected status {response.status}: {payload}")
                if not payload:
                    return None
                if "application/json" in response.headers.get("Content-Type", ""):
                    return json.loads(payload)
                return payload
        except urllib.error.HTTPError as exc:
            details = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"{method} {path} failed with HTTP {exc.code}: {details}") from exc

    def wait_for_login(self, timeout_seconds=420):
        deadline = time.time() + timeout_seconds
        encoded = urllib.parse.urlencode({"username": self.username, "password": self.password}).encode("utf-8")
        headers = {"Content-Type": "application/x-www-form-urlencoded"}

        while time.time() < deadline:
            request = urllib.request.Request(
                f"{self.api_base}/access/token",
                data=encoded,
                headers=headers,
                method="POST",
            )
            try:
                with urllib.request.urlopen(request, context=SSL_CONTEXT) as response:
                    self.token = response.read().decode("utf-8").strip()
                    if not self.token:
                        raise RuntimeError("NiFi returned an empty token")
                    return
            except urllib.error.HTTPError as exc:
                if exc.code in (401, 403, 409, 503):
                    time.sleep(5)
                    continue
                details = exc.read().decode("utf-8", errors="replace")
                raise RuntimeError(f"Unable to authenticate to NiFi: HTTP {exc.code}: {details}") from exc
            except urllib.error.URLError:
                time.sleep(5)

        raise RuntimeError("Timed out waiting for NiFi to become ready")

    def get_root_process_group_id(self):
        result = self.request("GET", "/flow/process-groups/root")
        return result["processGroupFlow"]["id"]

    def find_process_group(self, parent_group_id, name):
        result = self.request("GET", f"/flow/process-groups/{parent_group_id}")
        for process_group in result["processGroupFlow"]["flow"].get("processGroups", []):
            if process_group["component"]["name"] == name:
                return process_group
        return None

    def create_process_group(self, parent_group_id, name, position):
        body = {
            "revision": {"version": 0},
            "component": {
                "name": name,
                "position": position,
            },
        }
        return self.request("POST", f"/process-groups/{parent_group_id}/process-groups", body=body)

    def get_process_group_flow(self, process_group_id):
        return self.request("GET", f"/flow/process-groups/{process_group_id}")

    def list_parameter_contexts(self):
        result = self.request("GET", "/flow/parameter-contexts")
        return result.get("parameterContexts", [])

    def create_parameter_context(self, name, description, parameters):
        body = {
            "revision": {"version": 0},
            "component": {
                "name": name,
                "description": description,
                "parameters": parameters,
            },
        }
        return self.request("POST", "/parameter-contexts", body=body)

    def get_parameter_context(self, parameter_context_id):
        return self.request("GET", f"/parameter-contexts/{parameter_context_id}")

    def submit_parameter_context_update(self, parameter_context_entity):
        return self.request(
            "POST",
            f"/parameter-contexts/{parameter_context_entity['id']}/update-requests",
            body=parameter_context_entity,
        )

    def get_parameter_context_update_request(self, parameter_context_id, request_id):
        return self.request("GET", f"/parameter-contexts/{parameter_context_id}/update-requests/{request_id}")

    def delete_parameter_context_update_request(self, parameter_context_id, request_id):
        return self.request("DELETE", f"/parameter-contexts/{parameter_context_id}/update-requests/{request_id}", expected=(200, 202))

    def update_process_group_parameter_context(self, process_group_entity, parameter_context_id):
        component = process_group_entity["component"]
        body = {
            "revision": process_group_entity["revision"],
            "component": {
                "id": component["id"],
                "name": component["name"],
                "comments": component.get("comments", ""),
                "position": component.get("position", {"x": 0.0, "y": 0.0}),
                "parameterContext": {"id": parameter_context_id},
            },
        }
        return self.request("PUT", f"/process-groups/{component['id']}", body=body)

    def list_component_types(self, component_type):
        return self.request("GET", f"/flow/{component_type}-types")

    def find_bundle(self, listing, java_type):
        for item in listing.get("processorTypes", []) + listing.get("controllerServiceTypes", []):
            if item["type"] == java_type:
                return item["bundle"]
        raise RuntimeError(f"Could not find bundle metadata for {java_type}")

    def create_controller_service(self, process_group_id, name, java_type, position, properties):
        bundle = CONTROLLER_SERVICE_BUNDLES[java_type]
        body = {
            "revision": {"version": 0},
            "component": {
                "name": name,
                "type": java_type,
                "bundle": bundle,
                "position": position,
                "properties": properties,
            },
        }
        return self.request("POST", f"/process-groups/{process_group_id}/controller-services", body=body)

    def create_processor(self, process_group_id, name, java_type, position, properties, scheduling_period="5 sec"):
        bundle = self.find_bundle(self.list_component_types("processor"), java_type)
        body = {
            "revision": {"version": 0},
            "component": {
                "name": name,
                "type": java_type,
                "bundle": bundle,
                "position": position,
                "config": {
                    "schedulingPeriod": scheduling_period,
                    "properties": properties,
                    "autoTerminatedRelationships": [],
                },
            },
        }
        return self.request("POST", f"/process-groups/{process_group_id}/processors", body=body)

    def update_processor(self, processor_entity, properties=None, auto_terminated_relationships=None):
        config = processor_entity["component"]["config"]
        if properties:
            config["properties"].update(properties)
        if auto_terminated_relationships is not None:
            config["autoTerminatedRelationships"] = auto_terminated_relationships
        body = {
            "revision": processor_entity["revision"],
            "component": processor_entity["component"],
        }
        return self.request("PUT", f"/processors/{processor_entity['component']['id']}", body=body)

    def get_controller_service(self, service_id):
        return self.request("GET", f"/controller-services/{service_id}")

    def enable_controller_service(self, service_entity):
        body = {
            "revision": service_entity["revision"],
            "state": "ENABLED",
            "disconnectedNodeAcknowledged": False,
        }
        return self.request("PUT", f"/controller-services/{service_entity['component']['id']}/run-status", body=body)

    def create_connection(self, process_group_id, source_id, source_group_id, destination_id, destination_group_id, relationships):
        body = {
            "revision": {"version": 0},
            "component": {
                "source": {
                    "id": source_id,
                    "groupId": source_group_id,
                    "type": "PROCESSOR",
                },
                "destination": {
                    "id": destination_id,
                    "groupId": destination_group_id,
                    "type": "PROCESSOR",
                },
                "selectedRelationships": relationships,
            },
        }
        return self.request("POST", f"/process-groups/{process_group_id}/connections", body=body)

    def schedule_process_group(self, process_group_id, state):
        body = {
            "id": process_group_id,
            "state": state,
            "disconnectedNodeAcknowledged": False,
        }
        return self.request("PUT", f"/flow/process-groups/{process_group_id}", body=body)

    def wait_for_controller_service(self, service_id, desired_state="ENABLED", timeout_seconds=120):
        deadline = time.time() + timeout_seconds
        while time.time() < deadline:
            service = self.get_controller_service(service_id)
            state = service["component"].get("state")
            if state == desired_state:
                return service
            validation_errors = service["component"].get("validationErrors", [])
            if validation_errors and state != "ENABLING":
                raise RuntimeError(
                    f"Controller service {service['component']['name']} is invalid: {'; '.join(validation_errors)}"
                )
            time.sleep(2)
        raise RuntimeError(f"Timed out waiting for controller service {service_id} to reach {desired_state}")

    def wait_for_parameter_context_update(self, parameter_context_id, request_id, timeout_seconds=180):
        deadline = time.time() + timeout_seconds
        while time.time() < deadline:
            request_entity = self.get_parameter_context_update_request(parameter_context_id, request_id)
            request_status = request_entity["request"]
            if request_status.get("complete"):
                if request_status.get("failureReason"):
                    raise RuntimeError(
                        f"Parameter context update failed for {parameter_context_id}: {request_status['failureReason']}"
                    )
                self.delete_parameter_context_update_request(parameter_context_id, request_id)
                return request_entity
            time.sleep(1)
        raise RuntimeError(f"Timed out waiting for parameter context update {request_id}")


def ensure_parameter_context(nifi):
    for context in nifi.list_parameter_contexts():
        if context["component"]["name"] == DEMO_PARAMETER_CONTEXT_NAME:
            # Reusing the existing context keeps reruns idempotent while still
            # letting the repo remain the source of truth for parameter values.
            parameter_context = nifi.get_parameter_context(context["component"]["id"])
            parameter_context["component"]["description"] = "Parameters for the public MQTT to Postgres weather demo"
            parameter_context["component"]["parameters"] = PARAMETERS
            update_request = nifi.submit_parameter_context_update(parameter_context)
            nifi.wait_for_parameter_context_update(
                context["component"]["id"],
                update_request["request"]["requestId"],
            )
            return nifi.get_parameter_context(context["component"]["id"])
    created = nifi.create_parameter_context(
        DEMO_PARAMETER_CONTEXT_NAME,
        "Parameters for the public MQTT to Postgres weather demo",
        PARAMETERS,
    )
    created_detail = nifi.get_parameter_context(created["component"]["id"])
    update_request = nifi.submit_parameter_context_update(created_detail)
    nifi.wait_for_parameter_context_update(created["component"]["id"], update_request["request"]["requestId"])
    return nifi.get_parameter_context(created["component"]["id"])


def ensure_process_group(nifi, root_group_id):
    existing = nifi.find_process_group(root_group_id, DEMO_PROCESS_GROUP_NAME)
    if existing:
        return existing, False
    created = nifi.create_process_group(
        root_group_id,
        DEMO_PROCESS_GROUP_NAME,
        {"x": 400.0, "y": 200.0},
    )
    return created, True


def process_group_needs_flow(nifi, process_group_id):
    flow = nifi.get_process_group_flow(process_group_id)["processGroupFlow"]["flow"]
    return not flow.get("processors") and not flow.get("controllerServices")


def create_flow(nifi, process_group_id):
    json_reader = nifi.create_controller_service(
        process_group_id,
        "JSON Reader",
        "org.apache.nifi.json.JsonTreeReader",
        {"x": 0.0, "y": 0.0},
        {
            "Schema Access Strategy": "infer-schema",
        },
    )
    json_writer = nifi.create_controller_service(
        process_group_id,
        "JSON Writer",
        "org.apache.nifi.json.JsonRecordSetWriter",
        {"x": 0.0, "y": 120.0},
        {
            "Schema Access Strategy": "inherit-record-schema",
            "Pretty Print JSON": "false",
        },
    )
    dbcp_service = nifi.create_controller_service(
        process_group_id,
        "Postgres Pool",
        "org.apache.nifi.dbcp.DBCPConnectionPool",
        {"x": 0.0, "y": 240.0},
        {
            "Database Connection URL": "#{demo.db.jdbc.url}",
            "Database Driver Class Name": "org.postgresql.Driver",
            "Database Driver Location(s)": "/opt/nifi/nifi-current/lib/postgresql.jar",
            # The DB password is injected directly from container env because
            # NiFi masks sensitive values on reads. Treating it as a parameter
            # made reconciliation brittle and previously led to masked values
            # being written back into the controller service.
            "Database User": POSTGRES_USER,
            "Password": POSTGRES_PASSWORD,
            "Password Source": "PASSWORD",
        },
    )

    nifi.enable_controller_service(json_reader)
    nifi.enable_controller_service(json_writer)
    nifi.enable_controller_service(dbcp_service)

    json_reader = nifi.wait_for_controller_service(json_reader["component"]["id"])
    json_writer = nifi.wait_for_controller_service(json_writer["component"]["id"])
    dbcp_service = nifi.wait_for_controller_service(dbcp_service["component"]["id"])

    consume_mqtt = nifi.create_processor(
        process_group_id,
        "Consume Public MQTT Weather Feed",
        "org.apache.nifi.processors.mqtt.ConsumeMQTT",
        {"x": 300.0, "y": 100.0},
        {
            "Broker URI": "#{demo.mqtt.broker.uri}",
            "Topic Filter": "#{demo.mqtt.topic}",
            "Quality of Service": "0",
            "Client ID": "nifi-weather-demo",
            "Max Queue Size": "1000",
        },
        scheduling_period="1 sec",
    )
    query_record = nifi.create_processor(
        process_group_id,
        "Normalize Weather Payload",
        "org.apache.nifi.processors.standard.QueryRecord",
        {"x": 700.0, "y": 100.0},
        {
            "Record Reader": json_reader["component"]["id"],
            "Record Writer": json_writer["component"]["id"],
            "normalized": NORMALIZATION_SQL,
            # The demo is meant to show only rows that survive normalization.
            # Empty outputs would distract from queue and sink behaviour.
            "Include Zero Record FlowFiles": "false",
        },
        scheduling_period="0 sec",
    )
    put_database_record = nifi.create_processor(
        process_group_id,
        "Insert Weather Rows",
        "org.apache.nifi.processors.standard.PutDatabaseRecord",
        {"x": 1100.0, "y": 100.0},
        {
            "Record Reader": json_reader["component"]["id"],
            "Table Name": "#{demo.db.table}",
            "Statement Type": "INSERT",
            "Database Connection Pooling Service": dbcp_service["component"]["id"],
        },
        scheduling_period="0 sec",
    )

    # Auto-terminating the non-happy-path relationships keeps the demo visually
    # simple. Operators can still see failures through bulletins and counters
    # without extra dead-end queues cluttering the process group.
    consume_mqtt = nifi.update_processor(consume_mqtt, auto_terminated_relationships=["parse.failure"])
    query_record = nifi.update_processor(query_record, auto_terminated_relationships=["failure", "original"])
    put_database_record = nifi.update_processor(put_database_record, auto_terminated_relationships=["success", "failure", "retry"])

    nifi.create_connection(
        process_group_id,
        consume_mqtt["component"]["id"],
        process_group_id,
        query_record["component"]["id"],
        process_group_id,
        ["Message"],
    )
    nifi.create_connection(
        process_group_id,
        query_record["component"]["id"],
        process_group_id,
        put_database_record["component"]["id"],
        process_group_id,
        ["normalized"],
    )


def main():
    nifi = NiFiApi(API_BASE, USERNAME, PASSWORD)
    nifi.wait_for_login()

    parameter_context = ensure_parameter_context(nifi)
    root_group_id = nifi.get_root_process_group_id()
    process_group, created = ensure_process_group(nifi, root_group_id)
    process_group = nifi.update_process_group_parameter_context(process_group, parameter_context["component"]["id"])

    if created or process_group_needs_flow(nifi, process_group["component"]["id"]):
        create_flow(nifi, process_group["component"]["id"])

    nifi.schedule_process_group(process_group["component"]["id"], "RUNNING")

    print(f"NiFi demo process group ready: {process_group['component']['id']}")
    print(f"NiFi UI: {BASE_URL}/nifi/")
    print("Source topic: weather on tcp://mqtt.tdengine.com:1883")
    print("Target table: weather_measurements")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"bootstrap failed: {exc}", file=sys.stderr)
        sys.exit(1)
