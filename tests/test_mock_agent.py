"""Smoke test for mock agent span hierarchy (no network)."""

from __future__ import annotations

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from warehouse_agent.agent import WarehouseAgent
from warehouse_agent.llm import LLMClient


def _force_tracer_provider(provider: TracerProvider) -> None:
    """Install a TracerProvider even if one was already set (test isolation)."""
    try:
        from opentelemetry.trace import _set_tracer_provider

        trace._TRACER_PROVIDER = None  # type: ignore[attr-defined]
        once = getattr(trace, "_TRACER_PROVIDER_SET_ONCE", None)
        if once is not None and hasattr(once, "_done"):
            once._done = False  # type: ignore[attr-defined]
        _set_tracer_provider(provider, log=False)
    except Exception:  # noqa: BLE001
        trace.set_tracer_provider(provider)


def test_mock_agent_emits_genai_spans() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    _force_tracer_provider(provider)
    tracer = trace.get_tracer("test")

    agent = WarehouseAgent(llm=LLMClient("mock"), tracer=tracer)
    result = agent.run("注文 ORD-7788 と SKU-1001 の在庫と ETA を教えて")

    assert result.trace_id
    assert result.tool_calls >= 3
    assert "ORD-7788" in result.answer
    assert "SKU-1001" in result.answer

    spans = exporter.get_finished_spans()
    names = [s.name for s in spans]
    assert any(n.startswith("invoke_agent") for n in names)
    assert any(n.startswith("chat ") for n in names)
    assert any(n.startswith("execute_tool") for n in names)

    ops = {
        s.attributes.get("gen_ai.operation.name")
        for s in spans
        if s.attributes and "gen_ai.operation.name" in s.attributes
    }
    assert "invoke_agent" in ops
    assert "chat" in ops
    assert "execute_tool" in ops

    provider.shutdown()


if __name__ == "__main__":
    test_mock_agent_emits_genai_spans()
    print("ok")
