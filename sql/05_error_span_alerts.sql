-- Recent ERROR spans and alert evaluation rows.
-- Replace ${catalog}.${schema}.${prefix} with your actual names.

-- 1) Recent ERROR spans from Spark/Delta GenAI sink
SELECT
  ingested_at,
  trace_id,
  name,
  status_code,
  status_message,
  gen_ai_operation,
  gen_ai_tool_name,
  duration_ms
FROM ${catalog}.${schema}.${prefix}_genai_spans
WHERE upper(status_code) = 'ERROR'
  AND ingested_at > current_timestamp() - INTERVAL 1 DAYS
ORDER BY ingested_at DESC
LIMIT 100;

-- 2) Recent alert evaluation rows
SELECT
  alert_id,
  detected_at,
  lookback_minutes,
  source_table,
  error_span_count,
  severity,
  sample_trace_ids,
  sample_span_names,
  details_json
FROM ${catalog}.${schema}.${prefix}_span_alerts
ORDER BY detected_at DESC
LIMIT 50;

-- 3) Optional Zerobus OTLP path (status.code)
-- SELECT
--   time,
--   trace_id,
--   name,
--   status.code AS status_code,
--   status.message AS status_message
-- FROM ${catalog}.${schema}.${prefix}_otel_spans
-- WHERE status.code IN ('ERROR', 'STATUS_CODE_ERROR')
--   AND time > current_timestamp() - INTERVAL 1 DAYS
-- ORDER BY time DESC
-- LIMIT 100;

-- 4) Join alerts to sample traces (approx; sample_trace_ids is JSON array string)
SELECT
  a.alert_id,
  a.detected_at,
  a.error_span_count,
  a.severity,
  s.trace_id,
  s.name,
  s.status_message,
  s.gen_ai_tool_name
FROM ${catalog}.${schema}.${prefix}_span_alerts a
LATERAL VIEW explode(from_json(a.sample_trace_ids, 'array<string>')) t AS trace_id
JOIN ${catalog}.${schema}.${prefix}_genai_spans s
  ON s.trace_id = t.trace_id
WHERE a.detected_at > current_timestamp() - INTERVAL 7 DAYS
  AND upper(s.status_code) = 'ERROR'
ORDER BY a.detected_at DESC, s.ingested_at DESC
LIMIT 200;
