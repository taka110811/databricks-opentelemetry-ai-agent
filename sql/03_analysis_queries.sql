-- Analysis queries for AI agent traces landed in Unity Catalog.
-- Replace ${catalog}.${schema}.${prefix} with your actual names.

-- 1) Recent agent invocations
SELECT
  time,
  trace_id,
  name,
  status.code AS status_code,
  attributes:`gen_ai.agent.name` AS agent_name,
  attributes:`gen_ai.provider.name` AS provider,
  attributes:`agent.turns` AS turns,
  attributes:`agent.tool_calls` AS tool_calls,
  CAST((end_time_unix_nano - start_time_unix_nano) / 1e6 AS DOUBLE) AS duration_ms
FROM ${catalog}.${schema}.${prefix}_otel_spans
WHERE name LIKE 'invoke_agent%'
ORDER BY time DESC
LIMIT 50;

-- 2) Expand one trace (replace :trace_id)
SELECT
  name,
  kind,
  parent_span_id,
  span_id,
  status.code AS status_code,
  CAST((end_time_unix_nano - start_time_unix_nano) / 1e6 AS DOUBLE) AS duration_ms,
  attributes:`gen_ai.operation.name` AS operation,
  attributes:`gen_ai.request.model` AS model,
  attributes:`gen_ai.usage.input_tokens` AS input_tokens,
  attributes:`gen_ai.usage.output_tokens` AS output_tokens,
  attributes:`gen_ai.tool.name` AS tool_name
FROM ${catalog}.${schema}.${prefix}_otel_spans
WHERE trace_id = :trace_id
ORDER BY start_time_unix_nano;

-- 3) Token usage by model (chat spans)
SELECT
  attributes:`gen_ai.request.model` AS model,
  attributes:`gen_ai.provider.name` AS provider,
  COUNT(*) AS chat_spans,
  SUM(CAST(attributes:`gen_ai.usage.input_tokens` AS BIGINT)) AS input_tokens,
  SUM(CAST(attributes:`gen_ai.usage.output_tokens` AS BIGINT)) AS output_tokens,
  AVG(CAST((end_time_unix_nano - start_time_unix_nano) / 1e6 AS DOUBLE)) AS avg_latency_ms
FROM ${catalog}.${schema}.${prefix}_otel_spans
WHERE attributes:`gen_ai.operation.name` = 'chat'
  AND time > current_timestamp() - INTERVAL 7 DAYS
GROUP BY 1, 2
ORDER BY chat_spans DESC;

-- 4) Tool call frequency and errors
SELECT
  attributes:`gen_ai.tool.name` AS tool_name,
  status.code AS status_code,
  COUNT(*) AS calls,
  AVG(CAST((end_time_unix_nano - start_time_unix_nano) / 1e6 AS DOUBLE)) AS avg_latency_ms
FROM ${catalog}.${schema}.${prefix}_otel_spans
WHERE attributes:`gen_ai.operation.name` = 'execute_tool'
  AND time > current_timestamp() - INTERVAL 7 DAYS
GROUP BY 1, 2
ORDER BY calls DESC;

-- 5) Slow agent runs (> 3s)
SELECT
  time,
  trace_id,
  attributes:`user.input` AS user_input,
  CAST((end_time_unix_nano - start_time_unix_nano) / 1e6 AS DOUBLE) AS duration_ms
FROM ${catalog}.${schema}.${prefix}_otel_spans
WHERE name LIKE 'invoke_agent%'
  AND (end_time_unix_nano - start_time_unix_nano) > 3000000000
ORDER BY duration_ms DESC
LIMIT 20;

-- 6) Error spans with message
SELECT
  time,
  trace_id,
  name,
  status.code,
  status.message,
  attributes
FROM ${catalog}.${schema}.${prefix}_otel_spans
WHERE status.code = 'STATUS_CODE_ERROR'
   OR status.code = 'ERROR'
ORDER BY time DESC
LIMIT 50;
