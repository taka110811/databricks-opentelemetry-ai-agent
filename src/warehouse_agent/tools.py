"""Deterministic warehouse tools used by the demo agent."""

from __future__ import annotations

import json
import os
from typing import Any, Callable

from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode

INVENTORY: dict[str, dict[str, Any]] = {
    "SKU-1001": {
        "sku": "SKU-1001",
        "name": "Industrial Sensor X1",
        "quantity_on_hand": 42,
        "warehouse_region": "tokyo",
        "bin": "A-12",
    },
    "SKU-2002": {
        "sku": "SKU-2002",
        "name": "Conveyor Belt Module",
        "quantity_on_hand": 7,
        "warehouse_region": "osaka",
        "bin": "B-03",
    },
}

ORDERS: dict[str, dict[str, Any]] = {
    "ORD-7788": {
        "order_id": "ORD-7788",
        "sku": "SKU-1001",
        "quantity": 10,
        "status": "picking",
        "customer_region": "osaka",
    },
    "ORD-9901": {
        "order_id": "ORD-9901",
        "sku": "SKU-2002",
        "quantity": 2,
        "status": "shipped",
        "customer_region": "tokyo",
    },
}

ETA_DAYS = {
    ("tokyo", "osaka", "standard"): 2,
    ("tokyo", "osaka", "express"): 1,
    ("osaka", "tokyo", "standard"): 2,
    ("osaka", "tokyo", "express"): 1,
}


def lookup_inventory(sku: str) -> dict[str, Any]:
    item = INVENTORY.get(sku.upper())
    if item is None:
        return {"error": "not_found", "sku": sku}
    return dict(item)


def lookup_order(order_id: str) -> dict[str, Any]:
    order = ORDERS.get(order_id.upper())
    if order is None:
        return {"error": "not_found", "order_id": order_id}
    return dict(order)


def calculate_eta(
    warehouse_region: str,
    destination_region: str,
    priority: str = "standard",
) -> dict[str, Any]:
    key = (warehouse_region.lower(), destination_region.lower(), priority.lower())
    days = ETA_DAYS.get(key, 5 if priority.lower() == "standard" else 3)
    return {
        "warehouse_region": warehouse_region,
        "destination_region": destination_region,
        "priority": priority,
        "eta_days": days,
    }


TOOL_IMPLS: dict[str, Callable[..., dict[str, Any]]] = {
    "lookup_inventory": lookup_inventory,
    "lookup_order": lookup_order,
    "calculate_eta": calculate_eta,
}


def execute_tool(name: str, arguments_json: str, tracer: trace.Tracer) -> str:
    with tracer.start_as_current_span(f"execute_tool {name}", kind=trace.SpanKind.INTERNAL) as span:
        span.set_attribute("gen_ai.operation.name", "execute_tool")
        span.set_attribute("gen_ai.tool.name", name)
        span.set_attribute("gen_ai.tool.type", "function")
        span.set_attribute("gen_ai.tool.call.arguments", arguments_json)

        try:
            args = json.loads(arguments_json or "{}")
            if not isinstance(args, dict):
                raise ValueError("tool arguments must be a JSON object")
            # Demo hook: force ERROR status on the tool span for alert pipelines.
            if os.getenv("SIMULATE_FAILURE", "").strip().lower() == "tool":
                raise RuntimeError("simulated tool failure for OTel alert demo")
            impl = TOOL_IMPLS.get(name)
            if impl is None:
                raise ValueError(f"unknown tool: {name}")
            result = impl(**args)
            payload = json.dumps(result, ensure_ascii=False)
            span.set_attribute("gen_ai.tool.call.result", payload[:2000])
            span.set_status(Status(StatusCode.OK))
            return payload
        except Exception as exc:  # noqa: BLE001
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, str(exc)))
            return json.dumps({"error": str(exc)}, ensure_ascii=False)
