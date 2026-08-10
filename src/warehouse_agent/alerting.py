"""ERROR-span alerting helpers: scan UC spans and persist alert evaluation rows."""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from typing import Any, Mapping, Sequence


ALERTS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  alert_id STRING,
  detected_at TIMESTAMP,
  lookback_minutes INT,
  source_table STRING,
  error_span_count INT,
  sample_trace_ids STRING,
  sample_span_names STRING,
  details_json STRING,
  severity STRING
)
USING DELTA
"""


def alerts_table_name(catalog: str, schema: str, prefix: str) -> str:
    return f"{catalog}.{schema}.{prefix}_span_alerts"


def ensure_alerts_table(spark: Any, table: str) -> None:
    spark.sql(ALERTS_DDL.format(table=table))


def write_alert_row(spark: Any, table: str, row_dict: Mapping[str, Any]) -> None:
    """Append a single alert evaluation row to Unity Catalog."""
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

    ensure_alerts_table(spark, table)
    schema = StructType(
        [
            StructField("alert_id", StringType(), True),
            StructField("detected_at", TimestampType(), True),
            StructField("lookback_minutes", IntegerType(), True),
            StructField("source_table", StringType(), True),
            StructField("error_span_count", IntegerType(), True),
            StructField("sample_trace_ids", StringType(), True),
            StructField("sample_span_names", StringType(), True),
            StructField("details_json", StringType(), True),
            StructField("severity", StringType(), True),
        ]
    )
    row = {
        "alert_id": row_dict.get("alert_id") or str(uuid.uuid4()),
        "detected_at": row_dict.get("detected_at") or datetime.utcnow(),
        "lookback_minutes": row_dict.get("lookback_minutes"),
        "source_table": row_dict.get("source_table"),
        "error_span_count": row_dict.get("error_span_count"),
        "sample_trace_ids": row_dict.get("sample_trace_ids"),
        "sample_span_names": row_dict.get("sample_span_names"),
        "details_json": row_dict.get("details_json"),
        "severity": row_dict.get("severity"),
    }
    spark.createDataFrame([row], schema=schema).write.mode("append").format("delta").saveAsTable(table)
    print(
        f"[alert] wrote alert_id={row['alert_id']} "
        f"errors={row['error_span_count']} severity={row['severity']} → {table}"
    )


def query_error_spans_delta(
    spark: Any,
    spans_table: str,
    lookback_minutes: int,
) -> list[dict[str, Any]]:
    """Return recent ERROR spans from Spark/Delta `_genai_spans`."""
    df = spark.sql(
        f"""
        SELECT
          ingested_at,
          trace_id,
          span_id,
          name,
          status_code,
          status_message,
          gen_ai_operation,
          gen_ai_tool_name,
          duration_ms
        FROM {spans_table}
        WHERE upper(status_code) = 'ERROR'
          AND ingested_at >= current_timestamp() - INTERVAL {int(lookback_minutes)} MINUTES
        ORDER BY ingested_at DESC
        LIMIT 200
        """
    )
    return [row.asDict() for row in df.collect()]


def query_error_spans_zerobus(
    spark: Any,
    spans_table: str,
    lookback_minutes: int,
) -> list[dict[str, Any]]:
    """Return recent ERROR spans from Zerobus OTLP `_otel_spans` variant."""
    df = spark.sql(
        f"""
        SELECT
          time AS ingested_at,
          trace_id,
          span_id,
          name,
          status.code AS status_code,
          status.message AS status_message,
          CAST(NULL AS STRING) AS gen_ai_operation,
          CAST(NULL AS STRING) AS gen_ai_tool_name,
          CAST((end_time_unix_nano - start_time_unix_nano) / 1e6 AS DOUBLE) AS duration_ms
        FROM {spans_table}
        WHERE status.code IN ('ERROR', 'STATUS_CODE_ERROR')
          AND time >= current_timestamp() - INTERVAL {int(lookback_minutes)} MINUTES
        ORDER BY time DESC
        LIMIT 200
        """
    )
    return [row.asDict() for row in df.collect()]


def build_alert_payload(
    error_rows: Sequence[Mapping[str, Any]],
    *,
    lookback_minutes: int,
    source_table: str,
    sample_limit: int = 10,
) -> dict[str, Any]:
    """Build an alert row dict from ERROR span query results."""
    sample = list(error_rows)[:sample_limit]
    trace_ids = [str(r.get("trace_id") or "") for r in sample if r.get("trace_id")]
    span_names = [str(r.get("name") or "") for r in sample]
    details = [
        {
            "trace_id": r.get("trace_id"),
            "span_id": r.get("span_id"),
            "name": r.get("name"),
            "status_message": r.get("status_message"),
            "gen_ai_operation": r.get("gen_ai_operation"),
            "gen_ai_tool_name": r.get("gen_ai_tool_name"),
            "duration_ms": r.get("duration_ms"),
        }
        for r in sample
    ]
    return {
        "alert_id": str(uuid.uuid4()),
        "detected_at": datetime.utcnow(),
        "lookback_minutes": int(lookback_minutes),
        "source_table": source_table,
        "error_span_count": len(error_rows),
        "sample_trace_ids": json.dumps(trace_ids, ensure_ascii=False),
        "sample_span_names": json.dumps(span_names, ensure_ascii=False),
        "details_json": json.dumps(details, ensure_ascii=False),
        "severity": "high" if error_rows else "info",
    }
