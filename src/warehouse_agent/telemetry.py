"""OpenTelemetry TracerProvider setup for console / collector / memory(+Delta) / Zerobus."""

from __future__ import annotations

import logging
import os
from typing import Literal, Sequence

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter as GrpcOTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    ConsoleSpanExporter,
    SimpleSpanProcessor,
    SpanExporter,
    SpanExportResult,
)
from opentelemetry.semconv.resource import ResourceAttributes

from .delta_sink import InMemorySpanCollector

logger = logging.getLogger(__name__)

ExportMode = Literal["console", "collector", "delta", "zerobus"]

# Module-level collector used by export_mode=delta
_MEMORY_COLLECTOR: InMemorySpanCollector | None = None


def get_memory_collector() -> InMemorySpanCollector | None:
    return _MEMORY_COLLECTOR


class _LoggingExporter(SpanExporter):
    """Wrap an exporter so failures are visible in job logs."""

    def __init__(self, inner: SpanExporter, name: str) -> None:
        self._inner = inner
        self._name = name

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        result = self._inner.export(spans)
        if result is SpanExportResult.SUCCESS:
            logger.info("%s exported %s span(s)", self._name, len(spans))
            print(f"[otel] {self._name} exported {len(spans)} span(s)")
        else:
            logger.error("%s export failed: %s", self._name, result)
            print(f"[otel] {self._name} export FAILED: {result}")
        return result

    def shutdown(self) -> None:
        self._inner.shutdown()

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        flush = getattr(self._inner, "force_flush", None)
        if callable(flush):
            return bool(flush(timeout_millis))
        return True


def setup_telemetry(
    service_name: str | None = None,
    export_mode: ExportMode | None = None,
) -> trace.Tracer:
    """Configure global TracerProvider and return a tracer.

    export_mode:
      - console: print spans locally
      - collector: OTLP/gRPC to a Collector endpoint
      - delta: buffer spans in memory; caller writes to UC Delta via Spark
      - zerobus: optional OTLP → Zerobus (requires non-default UC storage)
    """
    global _MEMORY_COLLECTOR

    service_name = service_name or os.getenv("OTEL_SERVICE_NAME", "warehouse-agent")
    export_mode = (export_mode or os.getenv("OTEL_EXPORT_MODE", "delta")).lower()  # type: ignore[assignment]
    if export_mode not in ("console", "collector", "delta", "zerobus"):
        raise ValueError(f"Unsupported OTEL_EXPORT_MODE: {export_mode}")

    resource = Resource.create(
        {
            ResourceAttributes.SERVICE_NAME: service_name,
            ResourceAttributes.SERVICE_VERSION: os.getenv("OTEL_SERVICE_VERSION", "0.1.0"),
            "deployment.environment": os.getenv("OTEL_DEPLOYMENT_ENV", "demo"),
            "demo.name": "databricks-otel-agent",
            "databricks.job.run_id": os.getenv("DATABRICKS_RUN_ID", ""),
        }
    )

    provider = TracerProvider(resource=resource)
    _MEMORY_COLLECTOR = None

    if export_mode == "console":
        provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter()))
    elif export_mode == "collector":
        endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")
        exporter = GrpcOTLPSpanExporter(endpoint=endpoint, insecure=endpoint.startswith("http://"))
        provider.add_span_processor(BatchSpanProcessor(exporter))
    elif export_mode == "delta":
        _MEMORY_COLLECTOR = InMemorySpanCollector()
        # Also print to notebook logs for article screenshots / debugging.
        provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter()))
        provider.add_span_processor(SimpleSpanProcessor(_MEMORY_COLLECTOR))
    else:
        from .zerobus import build_zerobus_span_exporter

        exporter = _LoggingExporter(build_zerobus_span_exporter(), "zerobus-otlp")
        provider.add_span_processor(SimpleSpanProcessor(exporter))

    trace.set_tracer_provider(provider)
    print(f"[otel] export_mode={export_mode} service={service_name}")
    return trace.get_tracer("warehouse.agent", "0.1.0")


def shutdown_telemetry() -> None:
    """Flush/shutdown the current provider and allow setup_telemetry() again.

    OpenTelemetry's set_tracer_provider is once-only; comparison notebooks need
    a clean reset between mock vs Databricks runs, so we clear the global once
    flag after shutdown.
    """
    global _MEMORY_COLLECTOR

    provider = trace.get_tracer_provider()
    force_flush = getattr(provider, "force_flush", None)
    if callable(force_flush):
        force_flush(timeout_millis=30000)
    shutdown = getattr(provider, "shutdown", None)
    if callable(shutdown):
        shutdown()

    if _MEMORY_COLLECTOR is not None:
        _MEMORY_COLLECTOR.clear()
    _MEMORY_COLLECTOR = None

    # Allow a subsequent setup_telemetry() to install a fresh TracerProvider.
    try:
        trace._TRACER_PROVIDER = None  # type: ignore[attr-defined]
        once = getattr(trace, "_TRACER_PROVIDER_SET_ONCE", None)
        if once is not None and hasattr(once, "_done"):
            once._done = False  # type: ignore[attr-defined]
    except Exception:  # noqa: BLE001
        logger.debug("could not reset global TracerProvider once-lock", exc_info=True)
