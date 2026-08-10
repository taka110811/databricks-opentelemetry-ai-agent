# Databricks notebook source
# MAGIC %md
# MAGIC # Alert on recent ERROR spans
# MAGIC Scans Unity Catalog for ERROR GenAI spans, writes alert rows, and optionally fails the job
# MAGIC so Databricks Job failure notifications act as the alert channel.

# COMMAND ----------

dbutils.widgets.text("catalog", "test_catalog")
dbutils.widgets.text("schema", "otel_demo_dev")
dbutils.widgets.text("table_prefix", "agent")
dbutils.widgets.text("lookback_minutes", "60")
dbutils.widgets.text("fail_on_alert", "true")
dbutils.widgets.text("seed_failure", "false")
dbutils.widgets.text("export_mode", "delta")
dbutils.widgets.text(
    "query",
    "注文 ORD-7788 の状況と、関連 SKU の在庫、大阪向け express 配送の ETA を教えてください。",
)
dbutils.widgets.text("secrets_scope", "otel-demo")
dbutils.widgets.text("workspace_id", "")
dbutils.widgets.text("region", "")
dbutils.widgets.text("workspace_host", "")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
table_prefix = dbutils.widgets.get("table_prefix")
lookback_minutes = int(dbutils.widgets.get("lookback_minutes") or "60")
fail_on_alert = dbutils.widgets.get("fail_on_alert").strip().lower() in ("true", "1", "yes")
seed_failure = dbutils.widgets.get("seed_failure").strip().lower() in ("true", "1", "yes")
export_mode = dbutils.widgets.get("export_mode") or "delta"
query = dbutils.widgets.get("query")
secrets_scope = dbutils.widgets.get("secrets_scope")
workspace_id = dbutils.widgets.get("workspace_id")
region = dbutils.widgets.get("region")
workspace_host = dbutils.widgets.get("workspace_host").removeprefix("https://").removeprefix("http://")

# COMMAND ----------

import json
import os
import sys
from pathlib import Path

_notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_src_root = "/Workspace" + str(Path(_notebook_path).parents[1])
if _src_root not in sys.path:
    sys.path.insert(0, _src_root)
print(f"sys.path+= {_src_root}")

from warehouse_agent.agent import WarehouseAgent, pretty_print_result
from warehouse_agent.alerting import (
    alerts_table_name,
    build_alert_payload,
    query_error_spans_delta,
    query_error_spans_zerobus,
    write_alert_row,
)
from warehouse_agent.delta_sink import genai_spans_table_name, write_spans_to_delta
from warehouse_agent.llm import LLMClient
from warehouse_agent.telemetry import get_memory_collector, setup_telemetry, shutdown_telemetry

spans_table_delta = genai_spans_table_name(catalog, schema, table_prefix)
spans_table_zerobus = f"{catalog}.{schema}.{table_prefix}_otel_spans"
alerts_table = alerts_table_name(catalog, schema, table_prefix)

print(
    {
        "lookback_minutes": lookback_minutes,
        "fail_on_alert": fail_on_alert,
        "seed_failure": seed_failure,
        "export_mode": export_mode,
        "spans_table": spans_table_delta if export_mode == "delta" else spans_table_zerobus,
        "alerts_table": alerts_table,
    }
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: seed an ERROR tool span

# COMMAND ----------

if seed_failure:
    os.environ["SIMULATE_FAILURE"] = "tool"
    os.environ["LLM_PROVIDER"] = "mock"
    os.environ["LLM_MODEL"] = "mock-warehouse-llm"
    os.environ["OTEL_EXPORT_MODE"] = export_mode
    os.environ["OTEL_SERVICE_NAME"] = "warehouse-agent-alert-seed"
    os.environ["OTEL_UC_CATALOG"] = catalog
    os.environ["OTEL_UC_SCHEMA"] = schema
    os.environ["OTEL_UC_TABLE_PREFIX"] = table_prefix
    os.environ["WORKSPACE_ID"] = workspace_id
    os.environ["REGION"] = region
    os.environ["WORKSPACE_URL"] = workspace_host

    tracer = setup_telemetry()
    agent = WarehouseAgent(llm=LLMClient("mock"), tracer=tracer)
    result = agent.run(query)
    pretty_print_result(result)
    collector = get_memory_collector()
    buffered = collector.get_finished_spans() if collector else []
    shutdown_telemetry()
    os.environ.pop("SIMULATE_FAILURE", None)

    if export_mode == "delta":
        written = write_spans_to_delta(spark, spans_table_delta, buffered)
        print(f"Seeded {written} spans (including ERROR tool span) → {spans_table_delta}")
    else:
        print(f"seed_failure with export_mode={export_mode}: spans exported via telemetry path")
else:
    print("seed_failure=false — skipping failure seed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scan recent ERROR spans

# COMMAND ----------

if export_mode == "zerobus":
    source_table = spans_table_zerobus
    error_rows = query_error_spans_zerobus(spark, source_table, lookback_minutes)
else:
    source_table = spans_table_delta
    error_rows = query_error_spans_delta(spark, source_table, lookback_minutes)

error_span_count = len(error_rows)
print(f"Found {error_span_count} ERROR span(s) in last {lookback_minutes} minute(s)")

if error_rows:
    display(spark.createDataFrame(error_rows))
else:
    print("No ERROR spans in lookback window")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write alert evaluation row (when errors found)

# COMMAND ----------

alert_payload = None
if error_span_count > 0:
    alert_payload = build_alert_payload(
        error_rows,
        lookback_minutes=lookback_minutes,
        source_table=source_table,
    )
    write_alert_row(spark, alerts_table, alert_payload)
    display(
        spark.sql(
            f"""
            SELECT *
            FROM {alerts_table}
            WHERE alert_id = '{alert_payload["alert_id"]}'
            """
        )
    )
else:
    print("No alert row written (error_span_count=0)")

dbutils.jobs.taskValues.set(key="error_span_count", value=str(error_span_count))
dbutils.jobs.taskValues.set(key="source_table", value=source_table)
if alert_payload:
    dbutils.jobs.taskValues.set(key="alert_id", value=alert_payload["alert_id"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fail the job when alerting (intentional)

# COMMAND ----------

if fail_on_alert and error_span_count > 0:
    sample_ids = []
    if alert_payload:
        try:
            sample_ids = json.loads(alert_payload.get("sample_trace_ids") or "[]")
        except json.JSONDecodeError:
            sample_ids = []
    raise RuntimeError(
        f"OTel alert: {error_span_count} ERROR span(s) in last {lookback_minutes}m "
        f"(source={source_table}, sample_trace_ids={sample_ids[:5]})"
    )

print("Alert evaluation complete — job succeeded (no FAIL or no errors)")
