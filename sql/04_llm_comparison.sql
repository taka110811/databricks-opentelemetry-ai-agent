-- Side-by-side mock vs Databricks Model Serving comparison.
-- Replace ${catalog}.${schema}.${prefix} with your actual names.
-- Table is written by compare_llm_providers notebook/job.

-- 1) Latest comparison runs
SELECT
  comparison_id,
  compared_at,
  provider,
  model,
  status,
  total_tokens,
  invoke_duration_ms,
  avg_chat_latency_ms,
  max_chat_latency_ms,
  answer_preview
FROM ${catalog}.${schema}.${prefix}_llm_comparisons
ORDER BY compared_at DESC
LIMIT 40;

-- 2) Pivot one comparison_id (replace :comparison_id)
SELECT
  comparison_id,
  MAX(CASE WHEN provider = 'mock' THEN model END) AS mock_model,
  MAX(CASE WHEN provider = 'databricks' THEN model END) AS databricks_model,
  MAX(CASE WHEN provider = 'mock' THEN status END) AS mock_status,
  MAX(CASE WHEN provider = 'databricks' THEN status END) AS databricks_status,
  MAX(CASE WHEN provider = 'mock' THEN total_tokens END) AS mock_total_tokens,
  MAX(CASE WHEN provider = 'databricks' THEN total_tokens END) AS databricks_total_tokens,
  MAX(CASE WHEN provider = 'mock' THEN invoke_duration_ms END) AS mock_invoke_ms,
  MAX(CASE WHEN provider = 'databricks' THEN invoke_duration_ms END) AS databricks_invoke_ms,
  MAX(CASE WHEN provider = 'mock' THEN avg_chat_latency_ms END) AS mock_avg_chat_ms,
  MAX(CASE WHEN provider = 'databricks' THEN avg_chat_latency_ms END) AS databricks_avg_chat_ms,
  MAX(CASE WHEN provider = 'mock' THEN max_chat_latency_ms END) AS mock_max_chat_ms,
  MAX(CASE WHEN provider = 'databricks' THEN max_chat_latency_ms END) AS databricks_max_chat_ms,
  MAX(CASE WHEN provider = 'mock' THEN trace_id END) AS mock_trace_id,
  MAX(CASE WHEN provider = 'databricks' THEN trace_id END) AS databricks_trace_id
FROM ${catalog}.${schema}.${prefix}_llm_comparisons
WHERE comparison_id = :comparison_id
GROUP BY comparison_id;

-- 3) Average latency / tokens by provider (last 7 days)
SELECT
  provider,
  model,
  COUNT(*) AS runs,
  AVG(total_tokens) AS avg_total_tokens,
  AVG(invoke_duration_ms) AS avg_invoke_ms,
  AVG(avg_chat_latency_ms) AS avg_chat_ms,
  SUM(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END) AS error_runs
FROM ${catalog}.${schema}.${prefix}_llm_comparisons
WHERE compared_at > current_timestamp() - INTERVAL 7 DAYS
GROUP BY 1, 2
ORDER BY runs DESC;
