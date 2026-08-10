-- Grant Zerobus write permissions to the service principal.
-- Replace <service-principal-uuid> with the SP application ID (UUID).
-- ALL PRIVILEGES is NOT enough — MODIFY and SELECT must be explicit.

GRANT USE CATALOG ON CATALOG ${catalog} TO `<service-principal-uuid>`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.${schema} TO `<service-principal-uuid>`;
GRANT MODIFY, SELECT ON TABLE ${catalog}.${schema}.${prefix}_otel_spans TO `<service-principal-uuid>`;
GRANT MODIFY, SELECT ON TABLE ${catalog}.${schema}.${prefix}_otel_logs TO `<service-principal-uuid>`;
GRANT MODIFY, SELECT ON TABLE ${catalog}.${schema}.${prefix}_otel_metrics TO `<service-principal-uuid>`;
