"""Convert OpenTelemetry spans into Unity Catalog Delta rows via Spark.

This path avoids Zerobus (and its non-default-storage requirement): the agent is
instrumented with the OpenTelemetry SDK, then finished spans are written to a
managed Delta table using Spark — works on Databricks default UC storage.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Sequence

from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult


GENAI_SPANS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  ingested_at TIMESTAMP,
  service_name STRING,
  trace_id STRING,
  span_id STRING,
  parent_span_id STRING,
  name STRING,
  kind STRING,
  status_code STRING,
  status_message STRING,
  start_time TIMESTAMP,
  end_time TIMESTAMP,
  duration_ms DOUBLE,
  gen_ai_operation STRING,
  gen_ai_provider STRING,
  gen_ai_model STRING,
  gen_ai_agent_name STRING,
  gen_ai_tool_name STRING,
  input_tokens BIGINT,
  output_tokens BIGINT,
  attributes_json STRING
)
USING DELTA
"""


def genai_spans_table_name(catalog: str, schema: str, prefix: str) -> str:
    return f"{catalog}.{schema}.{prefix}_genai_spans"


def ensure_genai_spans_table(spark: Any, table: str) -> None:
    spark.sql(GENAI_SPANS_DDL.format(table=table))


def _fmt_trace_id(span: ReadableSpan) -> str:
    ctx = span.get_span_context()
    return format(ctx.trace_id, "032x") if ctx.is_valid else ""


def _fmt_span_id(span_id: int) -> str:
    return format(span_id, "016x") if span_id else ""


def _ns_to_dt(nanos: int | None) -> datetime | None:
    if not nanos:
        return None
    return datetime.fromtimestamp(nanos / 1e9, tz=timezone.utc).replace(tzinfo=None)


def _attr_map(span: ReadableSpan) -> dict[str, Any]:
    attrs = dict(span.attributes or {})
    # Make JSON-serializable
    out: dict[str, Any] = {}
    for key, value in attrs.items():
        if isinstance(value, (str, int, float, bool)) or value is None:
            out[key] = value
        else:
            out[key] = str(value)
    return out


def span_to_row(span: ReadableSpan, ingested_at: datetime | None = None) -> dict[str, Any]:
    attrs = _attr_map(span)
    start = span.start_time
    end = span.end_time
    duration_ms = None
    if start and end and end >= start:
        duration_ms = (end - start) / 1e6

    resource_attrs = dict(span.resource.attributes) if span.resource else {}
    service_name = str(resource_attrs.get("service.name", "unknown"))

    status = span.status
    return {
        "ingested_at": ingested_at or datetime.utcnow(),
        "service_name": service_name,
        "trace_id": _fmt_trace_id(span),
        "span_id": _fmt_span_id(span.context.span_id if span.context else 0),
        "parent_span_id": _fmt_span_id(span.parent.span_id) if span.parent else None,
        "name": span.name,
        "kind": span.kind.name if span.kind else None,
        "status_code": status.status_code.name if status else None,
        "status_message": status.description if status else None,
        "start_time": _ns_to_dt(start),
        "end_time": _ns_to_dt(end),
        "duration_ms": duration_ms,
        "gen_ai_operation": attrs.get("gen_ai.operation.name"),
        "gen_ai_provider": attrs.get("gen_ai.provider.name"),
        "gen_ai_model": attrs.get("gen_ai.request.model") or attrs.get("gen_ai.response.model"),
        "gen_ai_agent_name": attrs.get("gen_ai.agent.name"),
        "gen_ai_tool_name": attrs.get("gen_ai.tool.name"),
        "input_tokens": attrs.get("gen_ai.usage.input_tokens"),
        "output_tokens": attrs.get("gen_ai.usage.output_tokens"),
        "attributes_json": json.dumps(attrs, ensure_ascii=False),
    }


def write_spans_to_delta(spark: Any, table: str, spans: Sequence[ReadableSpan]) -> int:
    """Append finished spans to a Unity Catalog Delta table. Returns row count."""
    if not spans:
        print("[otel] no spans to write")
        return 0

    from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType

    ensure_genai_spans_table(spark, table)
    rows = [span_to_row(s) for s in spans]
    schema = StructType(
        [
            StructField("ingested_at", TimestampType(), True),
            StructField("service_name", StringType(), True),
            StructField("trace_id", StringType(), True),
            StructField("span_id", StringType(), True),
            StructField("parent_span_id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("kind", StringType(), True),
            StructField("status_code", StringType(), True),
            StructField("status_message", StringType(), True),
            StructField("start_time", TimestampType(), True),
            StructField("end_time", TimestampType(), True),
            StructField("duration_ms", DoubleType(), True),
            StructField("gen_ai_operation", StringType(), True),
            StructField("gen_ai_provider", StringType(), True),
            StructField("gen_ai_model", StringType(), True),
            StructField("gen_ai_agent_name", StringType(), True),
            StructField("gen_ai_tool_name", StringType(), True),
            StructField("input_tokens", LongType(), True),
            StructField("output_tokens", LongType(), True),
            StructField("attributes_json", StringType(), True),
        ]
    )
    df = spark.createDataFrame(rows, schema=schema)
    df.write.mode("append").format("delta").saveAsTable(table)
    print(f"[otel] wrote {len(rows)} span(s) to {table}")
    return len(rows)


class InMemorySpanCollector(SpanExporter):
    """Collect spans in-process for a later Spark write."""

    def __init__(self) -> None:
        self._spans: list[ReadableSpan] = []

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        self._spans.extend(spans)
        return SpanExportResult.SUCCESS

    def get_finished_spans(self) -> list[ReadableSpan]:
        return list(self._spans)

    def clear(self) -> None:
        self._spans.clear()

    def shutdown(self) -> None:
        self.clear()
