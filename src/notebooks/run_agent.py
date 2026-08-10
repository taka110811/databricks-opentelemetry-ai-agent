# Databricks notebook source
# MAGIC %md
# MAGIC # Run warehouse agent with OpenTelemetry → Unity Catalog (Spark/Delta)
# MAGIC Instrument with OTel GenAI semantic conventions, then append spans to a managed Delta table.
# MAGIC No Zerobus / extra S3 bucket required (works on Databricks default UC storage).

# COMMAND ----------

dbutils.widgets.text("query", "注文 ORD-7788 の状況と、関連 SKU の在庫、大阪向け express 配送の ETA を教えてください。")
dbutils.widgets.text("llm_provider", "mock")
dbutils.widgets.text("llm_model", "mock-warehouse-llm")
dbutils.widgets.text("export_mode", "delta")
dbutils.widgets.text("catalog", "test_catalog")
dbutils.widgets.text("schema", "otel_demo_dev")
dbutils.widgets.text("table_prefix", "agent")
dbutils.widgets.text("workspace_id", "")
dbutils.widgets.text("region", "")
dbutils.widgets.text("workspace_host", "")
dbutils.widgets.text("secrets_scope", "otel-demo")
dbutils.widgets.text("simulate_failure", "none")

query = dbutils.widgets.get("query")
llm_provider = dbutils.widgets.get("llm_provider")
llm_model = dbutils.widgets.get("llm_model")
export_mode = dbutils.widgets.get("export_mode")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
table_prefix = dbutils.widgets.get("table_prefix")
workspace_id = dbutils.widgets.get("workspace_id")
region = dbutils.widgets.get("region")
workspace_host = dbutils.widgets.get("workspace_host").removeprefix("https://").removeprefix("http://")
secrets_scope = dbutils.widgets.get("secrets_scope")
simulate_failure = dbutils.widgets.get("simulate_failure").strip().lower()
if simulate_failure in ("", "none", "false", "0"):
    simulate_failure = ""

# COMMAND ----------

import os
import sys
from pathlib import Path

os.environ["LLM_PROVIDER"] = llm_provider
os.environ["LLM_MODEL"] = llm_model
os.environ["OTEL_EXPORT_MODE"] = export_mode
os.environ["OTEL_SERVICE_NAME"] = "warehouse-agent"
os.environ["OTEL_UC_CATALOG"] = catalog
os.environ["OTEL_UC_SCHEMA"] = schema
os.environ["OTEL_UC_TABLE_PREFIX"] = table_prefix
os.environ["WORKSPACE_ID"] = workspace_id
os.environ["REGION"] = region
os.environ["WORKSPACE_URL"] = workspace_host
os.environ["DEMO_QUERY"] = query
if simulate_failure:
    os.environ["SIMULATE_FAILURE"] = simulate_failure
else:
    os.environ.pop("SIMULATE_FAILURE", None)

if export_mode == "zerobus":
    os.environ["DATABRICKS_CLIENT_ID"] = dbutils.secrets.get(secrets_scope, "client_id")
    os.environ["DATABRICKS_CLIENT_SECRET"] = dbutils.secrets.get(secrets_scope, "client_secret")
    missing = [k for k in ("WORKSPACE_ID", "REGION", "WORKSPACE_URL") if not os.environ.get(k)]
    if missing:
        raise ValueError(f"Missing Zerobus settings: {missing}")

if llm_provider == "databricks":
    if workspace_host:
        os.environ.setdefault("DATABRICKS_HOST", f"https://{workspace_host}")
    token_loaded = False
    try:
        os.environ["DATABRICKS_TOKEN"] = dbutils.secrets.get(secrets_scope, "databricks_token")
        token_loaded = True
        print("Loaded DATABRICKS_TOKEN from secrets scope (value not printed)")
    except Exception as exc:  # noqa: BLE001
        print(f"Warning: could not load databricks_token from secrets: {exc}")
    if not token_loaded:
        # Prefer notebook runtime token when secret is missing (do not print).
        try:
            nb_token = (
                dbutils.notebook.entry_point.getDbutils()
                .notebook()
                .getContext()
                .apiToken()
                .get()
            )
            os.environ["DATABRICKS_TOKEN"] = nb_token
            print("Using notebook context apiToken for Model Serving (value not printed)")
        except Exception as exc:  # noqa: BLE001
            print(f"Warning: notebook apiToken unavailable: {exc}")
elif llm_provider == "openai":
    os.environ["OPENAI_API_KEY"] = dbutils.secrets.get(secrets_scope, "openai_api_key")

spans_table = f"{catalog}.{schema}.{table_prefix}_genai_spans"
print(
    {
        "export_mode": export_mode,
        "llm_provider": llm_provider,
        "llm_model": llm_model,
        "spans_table": spans_table,
        "simulate_failure": simulate_failure or "none",
    }
)

# COMMAND ----------

_notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_src_root = "/Workspace" + str(Path(_notebook_path).parents[1])
if _src_root not in sys.path:
    sys.path.insert(0, _src_root)
print(f"sys.path+= {_src_root}")

from warehouse_agent.agent import WarehouseAgent, pretty_print_result
from warehouse_agent.delta_sink import genai_spans_table_name, write_spans_to_delta
from warehouse_agent.llm import LLMClient
from warehouse_agent.telemetry import get_memory_collector, setup_telemetry, shutdown_telemetry

tracer = setup_telemetry()
agent = WarehouseAgent(llm=LLMClient(), tracer=tracer)

result = agent.run(query)
pretty_print_result(result)
dbutils.jobs.taskValues.set(key="trace_id", value=result.trace_id)
dbutils.jobs.taskValues.set(key="answer", value=result.answer[:1000])

# Capture buffered spans before provider shutdown clears processors.
collector = get_memory_collector()
buffered_spans = collector.get_finished_spans() if collector else []
shutdown_telemetry()

# COMMAND ----------

# Flush OTel spans into Unity Catalog via Spark (default storage OK)
if export_mode == "delta":
    table = genai_spans_table_name(catalog, schema, table_prefix)
    written = write_spans_to_delta(spark, table, buffered_spans)
    dbutils.jobs.taskValues.set(key="spans_written", value=str(written))
    dbutils.jobs.taskValues.set(key="spans_table", value=table)
else:
    print(f"Skip Delta write (export_mode={export_mode})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Spans landed in Unity Catalog

# COMMAND ----------

if result.trace_id and export_mode == "delta":
    display(
        spark.sql(
            f"""
            SELECT
              name,
              kind,
              status_code,
              duration_ms,
              gen_ai_operation,
              gen_ai_model,
              gen_ai_tool_name,
              input_tokens,
              output_tokens
            FROM {spans_table}
            WHERE trace_id = '{result.trace_id}'
            ORDER BY start_time
            """
        )
    )
elif result.trace_id and export_mode == "zerobus":
    display(
        spark.sql(
            f"""
            SELECT
              name,
              kind,
              status.code AS status_code,
              CAST((end_time_unix_nano - start_time_unix_nano) / 1e6 AS DOUBLE) AS duration_ms,
              attributes
            FROM {catalog}.{schema}.{table_prefix}_otel_spans
            WHERE trace_id = '{result.trace_id}'
            ORDER BY start_time_unix_nano
            """
        )
    )
else:
    print("Skipped UC lookup")
