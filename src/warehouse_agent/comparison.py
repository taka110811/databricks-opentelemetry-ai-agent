"""LLM provider comparison helpers: summarize spans and persist rows to UC."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping, Sequence

from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode


COMPARISON_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  comparison_id STRING,
  compared_at TIMESTAMP,
  query STRING,
  provider STRING,
  model STRING,
  trace_id STRING,
  turns INT,
  tool_calls INT,
  answer_preview STRING,
  chat_spans INT,
  input_tokens BIGINT,
  output_tokens BIGINT,
  total_tokens BIGINT,
  invoke_duration_ms DOUBLE,
  avg_chat_latency_ms DOUBLE,
  max_chat_latency_ms DOUBLE,
  status STRING,
  export_mode STRING
)
USING DELTA
"""


def comparisons_table_name(catalog: str, schema: str, prefix: str) -> str:
    return f"{catalog}.{schema}.{prefix}_llm_comparisons"


def ensure_comparisons_table(spark: Any, table: str) -> None:
    spark.sql(COMPARISON_DDL.format(table=table))


def write_comparison_row(spark: Any, table: str, row_dict: Mapping[str, Any]) -> None:
    """Append a single comparison row to Unity Catalog."""
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    ensure_comparisons_table(spark, table)
    schema = StructType(
        [
            StructField("comparison_id", StringType(), True),
            StructField("compared_at", TimestampType(), True),
            StructField("query", StringType(), True),
            StructField("provider", StringType(), True),
            StructField("model", StringType(), True),
            StructField("trace_id", StringType(), True),
            StructField("turns", IntegerType(), True),
            StructField("tool_calls", IntegerType(), True),
            StructField("answer_preview", StringType(), True),
            StructField("chat_spans", IntegerType(), True),
            StructField("input_tokens", LongType(), True),
            StructField("output_tokens", LongType(), True),
            StructField("total_tokens", LongType(), True),
            StructField("invoke_duration_ms", DoubleType(), True),
            StructField("avg_chat_latency_ms", DoubleType(), True),
            StructField("max_chat_latency_ms", DoubleType(), True),
            StructField("status", StringType(), True),
            StructField("export_mode", StringType(), True),
        ]
    )
    row = {
        "comparison_id": row_dict.get("comparison_id"),
        "compared_at": row_dict.get("compared_at") or datetime.utcnow(),
        "query": row_dict.get("query"),
        "provider": row_dict.get("provider"),
        "model": row_dict.get("model"),
        "trace_id": row_dict.get("trace_id"),
        "turns": row_dict.get("turns"),
        "tool_calls": row_dict.get("tool_calls"),
        "answer_preview": row_dict.get("answer_preview"),
        "chat_spans": row_dict.get("chat_spans"),
        "input_tokens": row_dict.get("input_tokens"),
        "output_tokens": row_dict.get("output_tokens"),
        "total_tokens": row_dict.get("total_tokens"),
        "invoke_duration_ms": row_dict.get("invoke_duration_ms"),
        "avg_chat_latency_ms": row_dict.get("avg_chat_latency_ms"),
        "max_chat_latency_ms": row_dict.get("max_chat_latency_ms"),
        "status": row_dict.get("status"),
        "export_mode": row_dict.get("export_mode"),
    }
    spark.createDataFrame([row], schema=schema).write.mode("append").format("delta").saveAsTable(table)
    print(f"[comparison] wrote row provider={row.get('provider')} status={row.get('status')} → {table}")


def _attr(span: ReadableSpan, key: str) -> Any:
    attrs = span.attributes or {}
    return attrs.get(key)


def _duration_ms(span: ReadableSpan) -> float | None:
    start = span.start_time
    end = span.end_time
    if start and end and end >= start:
        return (end - start) / 1e6
    return None


def _is_chat_span(span: ReadableSpan) -> bool:
    return _attr(span, "gen_ai.operation.name") == "chat" or (span.name or "").startswith("chat ")


def _is_invoke_span(span: ReadableSpan) -> bool:
    return _attr(span, "gen_ai.operation.name") == "invoke_agent" or (span.name or "").startswith(
        "invoke_agent"
    )


def summarize_spans(spans: Sequence[ReadableSpan]) -> dict[str, Any]:
    """Summarize token/latency metrics from in-memory ReadableSpan list."""
    chat_spans = [s for s in spans if _is_chat_span(s)]
    invoke_spans = [s for s in spans if _is_invoke_span(s)]

    input_tokens = 0
    output_tokens = 0
    chat_latencies: list[float] = []
    for span in chat_spans:
        inp = _attr(span, "gen_ai.usage.input_tokens")
        out = _attr(span, "gen_ai.usage.output_tokens")
        if isinstance(inp, (int, float)):
            input_tokens += int(inp)
        if isinstance(out, (int, float)):
            output_tokens += int(out)
        dur = _duration_ms(span)
        if dur is not None:
            chat_latencies.append(dur)

    invoke_duration_ms = None
    if invoke_spans:
        # Prefer the longest invoke_agent span (root).
        durations = [d for d in (_duration_ms(s) for s in invoke_spans) if d is not None]
        invoke_duration_ms = max(durations) if durations else None

    status = "OK"
    for span in spans:
        if span.status and span.status.status_code == StatusCode.ERROR:
            status = "ERROR"
            break

    return {
        "chat_spans": len(chat_spans),
        "input_tokens": input_tokens if chat_spans else None,
        "output_tokens": output_tokens if chat_spans else None,
        "total_tokens": (input_tokens + output_tokens) if chat_spans else None,
        "invoke_duration_ms": invoke_duration_ms,
        "avg_chat_latency_ms": (sum(chat_latencies) / len(chat_latencies)) if chat_latencies else None,
        "max_chat_latency_ms": max(chat_latencies) if chat_latencies else None,
        "status": status,
    }


def summarize_delta_rows(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Summarize metrics from Delta `_genai_spans` row dicts (same keys as span_to_row)."""
    chat_rows = [
        r
        for r in rows
        if r.get("gen_ai_operation") == "chat" or str(r.get("name") or "").startswith("chat ")
    ]
    invoke_rows = [
        r
        for r in rows
        if r.get("gen_ai_operation") == "invoke_agent"
        or str(r.get("name") or "").startswith("invoke_agent")
    ]

    input_tokens = 0
    output_tokens = 0
    chat_latencies: list[float] = []
    for row in chat_rows:
        inp = row.get("input_tokens")
        out = row.get("output_tokens")
        if isinstance(inp, (int, float)):
            input_tokens += int(inp)
        if isinstance(out, (int, float)):
            output_tokens += int(out)
        dur = row.get("duration_ms")
        if isinstance(dur, (int, float)):
            chat_latencies.append(float(dur))

    invoke_duration_ms = None
    if invoke_rows:
        durations = [
            float(r["duration_ms"])
            for r in invoke_rows
            if isinstance(r.get("duration_ms"), (int, float))
        ]
        invoke_duration_ms = max(durations) if durations else None

    status = "OK"
    for row in rows:
        if str(row.get("status_code") or "").upper() in ("ERROR", "STATUS_CODE_ERROR"):
            status = "ERROR"
            break

    return {
        "chat_spans": len(chat_rows),
        "input_tokens": input_tokens if chat_rows else None,
        "output_tokens": output_tokens if chat_rows else None,
        "total_tokens": (input_tokens + output_tokens) if chat_rows else None,
        "invoke_duration_ms": invoke_duration_ms,
        "avg_chat_latency_ms": (sum(chat_latencies) / len(chat_latencies)) if chat_latencies else None,
        "max_chat_latency_ms": max(chat_latencies) if chat_latencies else None,
        "status": status,
    }
