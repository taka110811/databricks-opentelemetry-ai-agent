"""Mint Zerobus OAuth tokens and build OTLP exporters for Unity Catalog."""

from __future__ import annotations

import json
import os
from typing import Any

import requests

# Prefer gRPC (matches Databricks Collector examples). HTTP/Protobuf is also supported.
_USE_HTTP = os.getenv("OTEL_ZEROBUS_PROTOCOL", "grpc").lower() == "http"


def _required(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def spans_table_name() -> str:
    catalog = _required("OTEL_UC_CATALOG")
    schema = _required("OTEL_UC_SCHEMA")
    prefix = _required("OTEL_UC_TABLE_PREFIX")
    return f"{catalog}.{schema}.{prefix}_otel_spans"


def authorization_details(table_name: str) -> str:
    catalog = _required("OTEL_UC_CATALOG")
    schema = _required("OTEL_UC_SCHEMA")
    details: list[dict[str, Any]] = [
        {
            "type": "unity_catalog_privileges",
            "privileges": ["USE CATALOG"],
            "object_type": "CATALOG",
            "object_full_path": catalog,
        },
        {
            "type": "unity_catalog_privileges",
            "privileges": ["USE SCHEMA"],
            "object_type": "SCHEMA",
            "object_full_path": f"{catalog}.{schema}",
        },
        {
            "type": "unity_catalog_privileges",
            "privileges": ["SELECT", "MODIFY"],
            "object_type": "TABLE",
            "object_full_path": table_name,
        },
    ]
    return json.dumps(details, separators=(",", ":"))


def fetch_zerobus_token(table_name: str | None = None) -> str:
    """Exchange service principal credentials for a Zerobus Direct Write token.

    Docs: https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure
    """
    table = table_name or spans_table_name()
    client_id = _required("DATABRICKS_CLIENT_ID")
    client_secret = _required("DATABRICKS_CLIENT_SECRET")
    workspace_url = _required("WORKSPACE_URL").removeprefix("https://").removeprefix("http://")
    workspace_id = _required("WORKSPACE_ID")

    response = requests.post(
        f"https://{workspace_url}/oidc/v1/token",
        auth=(client_id, client_secret),
        data={
            "grant_type": "client_credentials",
            "scope": "all-apis",
            "resource": f"api://databricks/workspaces/{workspace_id}/zerobusDirectWriteApi",
            "authorization_details": authorization_details(table),
        },
        timeout=30,
    )
    if response.status_code >= 400:
        raise RuntimeError(
            f"Failed to mint Zerobus token ({response.status_code}): {response.text[:500]}"
        )
    token = response.json().get("access_token")
    if not token:
        raise RuntimeError("Token response did not include access_token")
    return token


def build_zerobus_span_exporter():
    workspace_id = _required("WORKSPACE_ID")
    region = _required("REGION")
    table = spans_table_name()
    token = fetch_zerobus_token(table)
    headers = {
        "authorization": f"Bearer {token}",
        "x-databricks-zerobus-table-name": table,
    }

    if _USE_HTTP:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

        endpoint = f"https://{workspace_id}.zerobus.{region}.cloud.databricks.com/v1/traces"
        print(f"[otel] zerobus protocol=http endpoint={endpoint}")
        print(f"[otel] zerobus table={table}")
        return OTLPSpanExporter(endpoint=endpoint, headers=headers, timeout=30)

    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

    endpoint = f"{workspace_id}.zerobus.{region}.cloud.databricks.com:443"
    print(f"[otel] zerobus protocol=grpc endpoint={endpoint}")
    print(f"[otel] zerobus table={table}")
    return OTLPSpanExporter(endpoint=endpoint, headers=headers, timeout=30)
