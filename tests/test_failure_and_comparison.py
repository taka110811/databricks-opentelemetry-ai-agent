"""Tests for SIMULATE_FAILURE hooks and comparison span summarization."""

from __future__ import annotations

import os

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from warehouse_agent.agent import WarehouseAgent
from warehouse_agent.comparison import summarize_spans
from warehouse_agent.llm import LLMClient
from warehouse_agent.tools import execute_tool


def _install_provider() -> tuple[TracerProvider, InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    # Force override so repeated tests / comparison-style resets work.
    try:
        from opentelemetry.trace import _set_tracer_provider

        trace._TRACER_PROVIDER = None  # type: ignore[attr-defined]
        once = getattr(trace, "_TRACER_PROVIDER_SET_ONCE", None)
        if once is not None and hasattr(once, "_done"):
            once._done = False  # type: ignore[attr-defined]
        _set_tracer_provider(provider, log=False)
    except Exception:  # noqa: BLE001
        trace.set_tracer_provider(provider)
    return provider, exporter


def test_simulate_failure_tool_marks_execute_tool_error() -> None:
    provider, exporter = _install_provider()
    tracer = trace.get_tracer("test")
    os.environ["SIMULATE_FAILURE"] = "tool"
    try:
        payload = execute_tool("lookup_inventory", '{"sku":"SKU-1001"}', tracer)
        assert "simulated tool failure" in payload
        spans = exporter.get_finished_spans()
        tool_spans = [s for s in spans if (s.name or "").startswith("execute_tool")]
        assert tool_spans, "expected execute_tool span"
        assert tool_spans[0].status.status_code == StatusCode.ERROR
    finally:
        os.environ.pop("SIMULATE_FAILURE", None)
        provider.shutdown()


def test_summarize_spans_from_mock_agent_run() -> None:
    provider, exporter = _install_provider()
    tracer = trace.get_tracer("test")
    os.environ.pop("SIMULATE_FAILURE", None)

    agent = WarehouseAgent(llm=LLMClient("mock"), tracer=tracer)
    result = agent.run("注文 ORD-7788 と SKU-1001 の在庫と ETA を教えて")
    assert result.trace_id

    spans = exporter.get_finished_spans()
    summary = summarize_spans(spans)
    assert summary["chat_spans"] >= 1
    assert summary["input_tokens"] is not None and summary["input_tokens"] > 0
    assert summary["output_tokens"] is not None and summary["output_tokens"] > 0
    assert summary["total_tokens"] == summary["input_tokens"] + summary["output_tokens"]
    assert summary["invoke_duration_ms"] is not None
    assert summary["avg_chat_latency_ms"] is not None
    assert summary["max_chat_latency_ms"] is not None
    assert summary["status"] == "OK"

    provider.shutdown()


if __name__ == "__main__":
    test_simulate_failure_tool_marks_execute_tool_error()
    test_summarize_spans_from_mock_agent_run()
    print("ok")
