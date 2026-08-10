# Databricks notebook source
# MAGIC %md
# MAGIC # Analyze GenAI OpenTelemetry spans in Unity Catalog
# MAGIC Reads `{prefix}_genai_spans` written by the Spark/Delta sink (no Zerobus required).

# COMMAND ----------

dbutils.widgets.text("catalog", "test_catalog")
dbutils.widgets.text("schema", "otel_demo_dev")
dbutils.widgets.text("table_prefix", "agent")
dbutils.widgets.text("trace_id", "")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
prefix = dbutils.widgets.get("table_prefix")
trace_id = dbutils.widgets.get("trace_id").strip()
spans = f"{catalog}.{schema}.{prefix}_genai_spans"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recent agent invocations

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT
          ingested_at,
          trace_id,
          name,
          status_code,
          gen_ai_agent_name,
          gen_ai_provider,
          duration_ms,
          attributes_json
        FROM {spans}
        WHERE gen_ai_operation = 'invoke_agent' OR name LIKE 'invoke_agent%'
        ORDER BY ingested_at DESC
        LIMIT 50
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Token usage by model

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT
          gen_ai_model AS model,
          gen_ai_provider AS provider,
          COUNT(*) AS chat_spans,
          SUM(input_tokens) AS input_tokens,
          SUM(output_tokens) AS output_tokens,
          AVG(duration_ms) AS avg_latency_ms
        FROM {spans}
        WHERE gen_ai_operation = 'chat'
          AND ingested_at > current_timestamp() - INTERVAL 7 DAYS
        GROUP BY 1, 2
        ORDER BY chat_spans DESC
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tool call frequency

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT
          gen_ai_tool_name AS tool_name,
          status_code,
          COUNT(*) AS calls,
          AVG(duration_ms) AS avg_latency_ms
        FROM {spans}
        WHERE gen_ai_operation = 'execute_tool'
          AND ingested_at > current_timestamp() - INTERVAL 7 DAYS
        GROUP BY 1, 2
        ORDER BY calls DESC
        """
    )
)

# COMMAND ----------

if trace_id:
    display(
        spark.sql(
            f"""
            SELECT
              name,
              kind,
              parent_span_id,
              span_id,
              status_code,
              duration_ms,
              gen_ai_operation,
              gen_ai_model,
              input_tokens,
              output_tokens,
              gen_ai_tool_name
            FROM {spans}
            WHERE trace_id = '{trace_id}'
            ORDER BY start_time
            """
        )
    )
else:
    print("Pass trace_id job parameter to expand a single run")
