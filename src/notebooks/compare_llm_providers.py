# Databricks notebook source
# MAGIC %md
# MAGIC # Compare mock LLM vs Databricks Model Serving
# MAGIC Runs the same query twice in-process, writes OTel spans + comparison rows to Unity Catalog.

# COMMAND ----------

dbutils.widgets.text("query", "注文 ORD-7788 の状況と、関連 SKU の在庫、大阪向け express 配送の ETA を教えてください。")
dbutils.widgets.text("catalog", "test_catalog")
dbutils.widgets.text("schema", "otel_demo_dev")
dbutils.widgets.text("table_prefix", "agent")
dbutils.widgets.text("export_mode", "delta")
dbutils.widgets.text("secrets_scope", "otel-demo")
dbutils.widgets.text("workspace_id", "")
dbutils.widgets.text("region", "")
dbutils.widgets.text("workspace_host", "")
dbutils.widgets.text("databricks_model", "databricks-meta-llama-3-3-70b-instruct")

query = dbutils.widgets.get("query")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
table_prefix = dbutils.widgets.get("table_prefix")
export_mode = dbutils.widgets.get("export_mode") or "delta"
secrets_scope = dbutils.widgets.get("secrets_scope")
workspace_id = dbutils.widgets.get("workspace_id")
region = dbutils.widgets.get("region")
workspace_host = dbutils.widgets.get("workspace_host").removeprefix("https://").removeprefix("http://")
databricks_model = dbutils.widgets.get("databricks_model")

# COMMAND ----------

import os
import sys
import uuid
from datetime import datetime
from pathlib import Path

_notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_src_root = "/Workspace" + str(Path(_notebook_path).parents[1])
if _src_root not in sys.path:
    sys.path.insert(0, _src_root)
print(f"sys.path+= {_src_root}")

from warehouse_agent.agent import WarehouseAgent, pretty_print_result
from warehouse_agent.comparison import (
    comparisons_table_name,
    summarize_spans,
    write_comparison_row,
)
from warehouse_agent.delta_sink import genai_spans_table_name, write_spans_to_delta
from warehouse_agent.llm import LLMClient
from warehouse_agent.telemetry import get_memory_collector, setup_telemetry, shutdown_telemetry

comparison_id = str(uuid.uuid4())
os.environ["DEMO_COMPARISON_ID"] = comparison_id
os.environ["OTEL_EXPORT_MODE"] = export_mode
os.environ["OTEL_UC_CATALOG"] = catalog
os.environ["OTEL_UC_SCHEMA"] = schema
os.environ["OTEL_UC_TABLE_PREFIX"] = table_prefix
os.environ["WORKSPACE_ID"] = workspace_id
os.environ["REGION"] = region
os.environ["WORKSPACE_URL"] = workspace_host
os.environ.pop("SIMULATE_FAILURE", None)

if workspace_host:
    os.environ.setdefault("DATABRICKS_HOST", f"https://{workspace_host}")

# Prefer secret; fall back to notebook apiToken (never print the token).
try:
    os.environ["DATABRICKS_TOKEN"] = dbutils.secrets.get(secrets_scope, "databricks_token")
    print("Loaded DATABRICKS_TOKEN from secrets (value not printed)")
except Exception as exc:  # noqa: BLE001
    print(f"Warning: databricks_token secret unavailable: {exc}")
    try:
        os.environ["DATABRICKS_TOKEN"] = (
            dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
        )
        print("Using notebook context apiToken for Model Serving (value not printed)")
    except Exception as nb_exc:  # noqa: BLE001
        print(f"Warning: notebook apiToken unavailable: {nb_exc}")

spans_table = genai_spans_table_name(catalog, schema, table_prefix)
cmp_table = comparisons_table_name(catalog, schema, table_prefix)
print({"comparison_id": comparison_id, "spans_table": spans_table, "cmp_table": cmp_table})

# COMMAND ----------


def _run_provider(provider: str, model: str) -> dict:
    """Run agent once, export spans, summarize, write comparison row. Returns meta dict."""
    os.environ["LLM_PROVIDER"] = provider
    os.environ["LLM_MODEL"] = model
    os.environ["OTEL_SERVICE_NAME"] = f"warehouse-agent-{provider}"

    status = "OK"
    answer = ""
    trace_id = ""
    turns = 0
    tool_calls = 0
    error_message = None
    buffered_spans = []

    tracer = setup_telemetry()
    try:
        agent = WarehouseAgent(llm=LLMClient(provider), tracer=tracer)  # type: ignore[arg-type]
        result = agent.run(query)
        pretty_print_result(result)
        answer = result.answer
        trace_id = result.trace_id
        turns = result.turns
        tool_calls = result.tool_calls
    except Exception as exc:  # noqa: BLE001
        status = "ERROR"
        error_message = str(exc)
        print(f"[{provider}] run failed: {exc}")
    finally:
        collector = get_memory_collector()
        buffered_spans = collector.get_finished_spans() if collector else []
        shutdown_telemetry()

    if export_mode == "delta" and buffered_spans:
        write_spans_to_delta(spark, spans_table, buffered_spans)

    summary = summarize_spans(buffered_spans) if buffered_spans else {
        "chat_spans": None,
        "input_tokens": None,
        "output_tokens": None,
        "total_tokens": None,
        "invoke_duration_ms": None,
        "avg_chat_latency_ms": None,
        "max_chat_latency_ms": None,
        "status": status,
    }
    if status == "ERROR":
        summary["status"] = "ERROR"

    write_comparison_row(
        spark,
        cmp_table,
        {
            "comparison_id": comparison_id,
            "compared_at": datetime.utcnow(),
            "query": query,
            "provider": provider,
            "model": model,
            "trace_id": trace_id or None,
            "turns": turns if status == "OK" else None,
            "tool_calls": tool_calls if status == "OK" else None,
            "answer_preview": (answer or error_message or "")[:500],
            "chat_spans": summary.get("chat_spans"),
            "input_tokens": summary.get("input_tokens"),
            "output_tokens": summary.get("output_tokens"),
            "total_tokens": summary.get("total_tokens"),
            "invoke_duration_ms": summary.get("invoke_duration_ms"),
            "avg_chat_latency_ms": summary.get("avg_chat_latency_ms"),
            "max_chat_latency_ms": summary.get("max_chat_latency_ms"),
            "status": summary.get("status") or status,
            "export_mode": export_mode,
        },
    )
    return {
        "provider": provider,
        "model": model,
        "trace_id": trace_id,
        "status": summary.get("status") or status,
        "error": error_message,
    }


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1) mock provider

# COMMAND ----------

mock_meta = _run_provider("mock", "mock-warehouse-llm")
print(mock_meta)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2) Databricks Model Serving

# COMMAND ----------

dbx_meta = _run_provider("databricks", databricks_model)
print(dbx_meta)

# COMMAND ----------

dbutils.jobs.taskValues.set(key="comparison_id", value=comparison_id)
dbutils.jobs.taskValues.set(key="mock_trace_id", value=mock_meta.get("trace_id") or "")
dbutils.jobs.taskValues.set(key="databricks_trace_id", value=dbx_meta.get("trace_id") or "")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Side-by-side comparison

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT
          provider,
          model,
          status,
          trace_id,
          turns,
          tool_calls,
          chat_spans,
          input_tokens,
          output_tokens,
          total_tokens,
          invoke_duration_ms,
          avg_chat_latency_ms,
          max_chat_latency_ms,
          answer_preview
        FROM {cmp_table}
        WHERE comparison_id = '{comparison_id}'
        ORDER BY provider
        """
    )
)

print(
    {
        "comparison_id": comparison_id,
        "mock": mock_meta,
        "databricks": dbx_meta,
    }
)
