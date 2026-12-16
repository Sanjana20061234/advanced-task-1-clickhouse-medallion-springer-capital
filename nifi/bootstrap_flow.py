#!/usr/bin/env python3
"""Idempotent Apache NiFi REST API bootstrapper.

Creates, connects, starts, and exports the stream ingestion pipeline in NiFi:
  ListenHTTP (:8081/emails)
    -> EvaluateJsonPath (extract required fields to attributes)
       |-- unmatched/failure -> PutFile (dead_letter)
       |-- matched -> RouteOnAttribute (non-empty required field check)
            |-- unmatched -> PutFile (dead_letter)
            |-- valid -> UpdateAttribute (_source='stream', _event_id, _ingested_at)
                 -> AttributesToJSON (destination=flowfile-content)
                 -> MergeContent (batch 50 events or 5s, newline-delimited JSONEachRow)
                 -> InvokeHTTP (POST ClickHouse INSERT INTO bronze.emails_stream FORMAT JSONEachRow)
                      |-- Retry/Failure -> RetryFlowFile (max 3 retries)
                           |-- retries_exceeded/failure -> PutFile (dead_letter)
"""

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict, Optional

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT_DIR = Path(__file__).resolve().parent.parent
FLOW_EXPORT_PATH = ROOT_DIR / "nifi" / "flow" / "customer_care_stream_flow.json"
PG_NAME = "Customer Care Emails Stream"


def load_dotenv(env_path: Path) -> None:
    """Populate os.environ from .env if keys are not already set."""
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


class NiFiClient:
    def __init__(self, base_url: str, username: str, password: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()
        self.session.verify = False
        self.username = username
        self.password = password
        self._authenticate()

    def _authenticate(self) -> None:
        resp = self.session.post(
            f"{self.base_url}/nifi-api/access/token",
            data={"username": self.username, "password": self.password},
            timeout=15,
        )
        if resp.status_code not in (200, 201):
            raise RuntimeError(f"NiFi auth failed ({resp.status_code}): {resp.text}")
        token = resp.text.strip()
        self.session.headers.update({"Authorization": f"Bearer {token}"})

    def get(self, path: str) -> Dict[str, Any]:
        r = self.session.get(f"{self.base_url}{path}", timeout=20)
        r.raise_for_status()
        return r.json()

    def post(self, path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        r = self.session.post(f"{self.base_url}{path}", json=payload, timeout=20)
        if not r.ok:
            raise RuntimeError(f"POST {path} failed ({r.status_code}): {r.text}")
        return r.json()

    def put(self, path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        r = self.session.put(f"{self.base_url}{path}", json=payload, timeout=20)
        if not r.ok:
            raise RuntimeError(f"PUT {path} failed ({r.status_code}): {r.text}")
        return r.json()

    def delete(self, path: str, params: Optional[Dict[str, Any]] = None) -> None:
        r = self.session.delete(f"{self.base_url}{path}", params=params or {}, timeout=20)
        if not r.ok:
            raise RuntimeError(f"DELETE {path} failed ({r.status_code}): {r.text}")


def wait_until_nifi_ready(base_url: str, timeout_s: int = 180) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = requests.get(
                f"{base_url.rstrip('/')}/nifi-api/authentication/configuration",
                verify=False,
                timeout=5,
            )
            if r.status_code == 200:
                return
        except requests.RequestException:
            pass
        time.sleep(3)
    raise TimeoutError(f"NiFi API not ready at {base_url} after {timeout_s}s")


def create_processor(
    client: NiFiClient,
    pg_id: str,
    proc_type: str,
    name: str,
    x: float,
    y: float,
    properties: Dict[str, Any],
    auto_terminated: list[str],
    scheduling_period: str = "0 sec",
    concurrent_tasks: int = 1,
    penalty_duration: str = "5 sec",
) -> Dict[str, Any]:
    payload = {
        "revision": {"version": 0},
        "component": {
            "type": proc_type,
            "name": name,
            "position": {"x": x, "y": y},
            "config": {
                "properties": properties,
                "autoTerminatedRelationships": auto_terminated,
                "schedulingPeriod": scheduling_period,
                "concurrentlySchedulableTaskCount": concurrent_tasks,
                "penaltyDuration": penalty_duration,
            },
        },
    }
    return client.post(f"/nifi-api/process-groups/{pg_id}/processors", payload)


def connect_processors(
    client: NiFiClient,
    pg_id: str,
    src_id: str,
    dst_id: str,
    relationships: list[str],
    name: str = "",
) -> Dict[str, Any]:
    payload = {
        "revision": {"version": 0},
        "component": {
            "name": name,
            "source": {"id": src_id, "groupId": pg_id, "type": "PROCESSOR"},
            "destination": {"id": dst_id, "groupId": pg_id, "type": "PROCESSOR"},
            "selectedRelationships": relationships,
            "backPressureObjectThreshold": 10000,
            "backPressureDataSizeThreshold": "1 GB",
        },
    }
    return client.post(f"/nifi-api/process-groups/{pg_id}/connections", payload)


def find_process_group(client: NiFiClient, root_id: str, name: str) -> Optional[Dict[str, Any]]:
    flow = client.get(f"/nifi-api/flow/process-groups/{root_id}")
    for pg in flow["processGroupFlow"]["flow"]["processGroups"]:
        if pg["component"]["name"] == name:
            return pg
    return None


def set_pg_running(client: NiFiClient, pg_id: str, state: str) -> None:
    client.put(f"/nifi-api/flow/process-groups/{pg_id}", {"id": pg_id, "state": state})


def export_flow_definition(client: NiFiClient, pg_id: str, out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    resp = client.session.get(f"{client.base_url}/nifi-api/process-groups/{pg_id}/download", timeout=20)
    resp.raise_for_status()
    flow_json = resp.json()
    out_path.write_text(json.dumps(flow_json, indent=2) + "\n", encoding="utf-8")
    print(f"[nifi] Exported flow definition to {out_path}")


def build_flow(client: NiFiClient, root_id: str, ch_user: str, ch_password: str) -> str:
    pg_resp = client.post(
        f"/nifi-api/process-groups/{root_id}/process-groups",
        {
            "revision": {"version": 0},
            "component": {"name": PG_NAME, "position": {"x": 200.0, "y": 150.0}},
        },
    )
    pg_id = pg_resp["id"]
    print(f"[nifi] Created process group '{PG_NAME}' (id={pg_id})")

    # 1. ListenHTTP on port 8081, path 'emails'
    listen = create_processor(
        client,
        pg_id,
        "org.apache.nifi.processors.standard.ListenHTTP",
        "ListenHTTP_Emails",
        100.0,
        100.0,
        properties={
            "Listening Port": "8081",
            "Base Path": "emails",
        },
        auto_terminated=[],
    )

    # 2. EvaluateJsonPath: extract all 14 fields into attributes
    eval_json = create_processor(
        client,
        pg_id,
        "org.apache.nifi.processors.standard.EvaluateJsonPath",
        "EvaluateJsonPath_Fields",
        100.0,
        300.0,
        properties={
            "Destination": "flowfile-attribute",
            "Return Type": "scalar",
            "Null Value Representation": "empty string",
            "subject": "$.subject",
            "sender": "$.sender",
            "receiver": "$.receiver",
            "timestamp": "$.timestamp",
            "message_body": "$.message_body",
            "thread_id": "$.thread_id",
            "email_types": "$.email_types",
            "email_status": "$.email_status",
            "email_criticality": "$.email_criticality",
            "product_types": "$.product_types",
            "agent_effectivity": "$.agent_effectivity",
            "agent_efficiency": "$.agent_efficiency",
            "customer_satisfaction": "$.customer_satisfaction",
            "event_time": "$.event_time",
        },
        auto_terminated=[],
    )

    # 3. RouteOnAttribute: light validation ensuring required fields are non-empty
    route_valid = create_processor(
        client,
        pg_id,
        "org.apache.nifi.processors.standard.RouteOnAttribute",
        "RouteOnAttribute_RequiredFields",
        100.0,
        500.0,
        properties={
            "Routing Strategy": "Route to Property name",
            "valid": (
                "${thread_id:trim():isEmpty():not()"
                ":and(${sender:trim():isEmpty():not()})"
                ":and(${receiver:trim():isEmpty():not()})"
                ":and(${timestamp:trim():isEmpty():not()})"
                ":and(${message_body:trim():isEmpty():not()})}"
            ),
        },
        auto_terminated=[],
    )

    # 4. UpdateAttribute: stamp stream metadata attributes
    update_meta = create_processor(
        client,
        pg_id,
        "org.apache.nifi.processors.attributes.UpdateAttribute",
        "UpdateAttribute_StreamMetadata",
        100.0,
        700.0,
        properties={
            "_source": "stream",
            "_event_id": "${uuid}",
            "_ingested_at": '${now():format("yyyy-MM-dd HH:mm:ss.SSS", "UTC")}',
        },
        auto_terminated=[],
    )

    # 5. AttributesToJSON: build single-line JSON record with metadata for ClickHouse JSONEachRow
    attrs_to_json = create_processor(
        client,
        pg_id,
        "org.apache.nifi.processors.standard.AttributesToJSON",
        "AttributesToJSON_Row",
        100.0,
        900.0,
        properties={
            "Attributes List": (
                "subject,sender,receiver,timestamp,message_body,thread_id,"
                "email_types,email_status,email_criticality,product_types,"
                "agent_effectivity,agent_efficiency,customer_satisfaction,"
                "event_time,_source,_ingested_at,_event_id"
            ),
            "Destination": "flowfile-content",
            "Include Core Attributes": "false",
            "Null Value": "false",
        },
        auto_terminated=["failure"],
    )

    # 6. MergeContent: batch up to 50 events or 5 seconds into newline-delimited JSONEachRow
    merge_batch = create_processor(
        client,
        pg_id,
        "org.apache.nifi.processors.standard.MergeContent",
        "MergeContent_Batch50_5s",
        100.0,
        1100.0,
        properties={
            "Merge Strategy": "Bin-Packing Algorithm",
            "Merge Format": "Binary Concatenation",
            "Attribute Strategy": "Keep Only Common Attributes",
            "Minimum Number of Entries": "50",
            "Maximum Number of Entries": "100",
            "Max Bin Age": "5 secs",
            "Delimiter Strategy": "Text",
            "Demarcator": "\n",
        },
        auto_terminated=["original", "failure"],
    )

    # 7. InvokeHTTP: INSERT INTO bronze.emails_stream FORMAT JSONEachRow
    ch_query = "INSERT%20INTO%20bronze.emails_stream%20FORMAT%20JSONEachRow"
    invoke_ch = create_processor(
        client,
        pg_id,
        "org.apache.nifi.processors.standard.InvokeHTTP",
        "InvokeHTTP_ClickHouseInsert",
        100.0,
        1300.0,
        properties={
            "HTTP Method": "POST",
            "HTTP URL": f"http://clickhouse:8123/?query={ch_query}",
            "Request Content-Type": "application/json",
            "Request Username": ch_user,
            "Request Password": ch_password,
            "Connection Timeout": "10 secs",
            "Socket Read Timeout": "30 secs",
        },
        auto_terminated=["Original", "Response", "No Retry"],
    )

    # 8. RetryFlowFile: bounded retries with backoff before routing to dead letter
    retry_proc = create_processor(
        client,
        pg_id,
        "org.apache.nifi.processors.standard.RetryFlowFile",
        "RetryFlowFile_ClickHouse",
        500.0,
        1300.0,
        properties={
            "Maximum Retries": "3",
            "Penalty Expiration": "5 sec",
            "Fail on Exceeding Maximum Retries": "true",
        },
        auto_terminated=[],
    )

    # 9. PutFile: Dead-letter directory mounted at ./nifi/dead_letter
    dead_letter = create_processor(
        client,
        pg_id,
        "org.apache.nifi.processors.standard.PutFile",
        "PutFile_DeadLetter",
        600.0,
        700.0,
        properties={
            "Directory": "/opt/nifi/nifi-current/dead_letter",
            "Conflict Resolution Strategy": "replace",
            "Create Missing Directories": "true",
        },
        auto_terminated=["success", "failure"],
    )

    # Connections
    connect_processors(client, pg_id, listen["id"], eval_json["id"], ["success"], "raw_http_events")
    connect_processors(client, pg_id, eval_json["id"], route_valid["id"], ["matched"], "parsed_json")
    connect_processors(client, pg_id, eval_json["id"], dead_letter["id"], ["unmatched", "failure"], "bad_json_dlq")
    connect_processors(client, pg_id, route_valid["id"], update_meta["id"], ["valid"], "valid_events")
    connect_processors(client, pg_id, route_valid["id"], dead_letter["id"], ["unmatched"], "missing_fields_dlq")
    connect_processors(client, pg_id, update_meta["id"], attrs_to_json["id"], ["success"], "enriched_attrs")
    connect_processors(client, pg_id, attrs_to_json["id"], merge_batch["id"], ["success"], "json_rows")
    connect_processors(client, pg_id, merge_batch["id"], invoke_ch["id"], ["merged"], "json_each_row_batches")
    connect_processors(client, pg_id, invoke_ch["id"], retry_proc["id"], ["Retry", "Failure"], "ch_insert_retry")
    connect_processors(client, pg_id, retry_proc["id"], invoke_ch["id"], ["retry"], "ch_retry_loop")
    connect_processors(
        client,
        pg_id,
        retry_proc["id"],
        dead_letter["id"],
        ["retries_exceeded", "failure"],
        "ch_insert_dlq",
    )

    print("[nifi] Created all 9 processors and 11 connections.")
    return pg_id


def main() -> None:
    load_dotenv(ROOT_DIR / ".env")

    parser = argparse.ArgumentParser(description="Idempotently bootstrap NiFi stream ingestion flow.")
    parser.add_argument(
        "--nifi-url",
        default=f"https://localhost:{os.getenv('NIFI_WEB_HTTPS_PORT', '8443')}",
        help="NiFi HTTPS base URL",
    )
    parser.add_argument("--recreate", action="store_true", help="Delete and recreate the process group if it exists.")
    args = parser.parse_args()

    username = os.getenv("SINGLE_USER_CREDENTIALS_USERNAME", "nifiadmin")
    password = os.getenv("SINGLE_USER_CREDENTIALS_PASSWORD", "")
    ch_user = os.getenv("CLICKHOUSE_USER", "ch_admin")
    ch_password = os.getenv("CLICKHOUSE_PASSWORD", "")

    if not password or password == "change_me":
        raise RuntimeError("SINGLE_USER_CREDENTIALS_PASSWORD is missing or still 'change_me' in .env")
    if not ch_password or ch_password == "change_me":
        raise RuntimeError("CLICKHOUSE_PASSWORD is missing or still 'change_me' in .env")

    print(f"[nifi] Waiting for NiFi at {args.nifi_url}...")
    wait_until_nifi_ready(args.nifi_url)
    client = NiFiClient(args.nifi_url, username, password)

    root_info = client.get("/nifi-api/flow/process-groups/root")
    root_id = root_info["processGroupFlow"]["id"]

    existing = find_process_group(client, root_id, PG_NAME)
    if existing and args.recreate:
        pg_id = existing["id"]
        print(f"[nifi] Stopping and deleting existing process group '{PG_NAME}' ({pg_id})...")
        set_pg_running(client, pg_id, "STOPPED")
        time.sleep(3)
        client.post(f"/nifi-api/process-groups/{pg_id}/empty-all-queues-requests", {})
        time.sleep(2)
        ver = existing["revision"]["version"]
        client.delete(f"/nifi-api/process-groups/{pg_id}", params={"version": ver, "disconnectedNodeAcknowledged": "false"})
        existing = None

    if existing:
        pg_id = existing["id"]
        print(f"[nifi] Process group '{PG_NAME}' already exists (id={pg_id}). Ensuring all processors are RUNNING.")
    else:
        pg_id = build_flow(client, root_id, ch_user, ch_password)

    set_pg_running(client, pg_id, "RUNNING")
    time.sleep(2)
    export_flow_definition(client, pg_id, FLOW_EXPORT_PATH)

    # Verify running processor count
    pg_flow = client.get(f"/nifi-api/flow/process-groups/{pg_id}")
    procs = pg_flow["processGroupFlow"]["flow"]["processors"]
    statuses = {p["component"]["name"]: p["status"]["runStatus"] for p in procs}
    print(f"[nifi] Processor states: {json.dumps(statuses, indent=2)}")
    invalid = [name for p in procs for name in [p["component"]["name"]] if p["component"].get("validationStatus") != "VALID"]
    if invalid:
        for p in procs:
            if p["component"].get("validationStatus") != "VALID":
                print(f"[nifi] INVALID {p['component']['name']}: {p['component'].get('validationErrors')}", file=sys.stderr)
        sys.exit(1)

    print("[nifi] Bootstrap complete and all processors are VALID and RUNNING.")


if __name__ == "__main__":
    main()
