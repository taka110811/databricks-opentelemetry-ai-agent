"""CLI / job entrypoint for the warehouse agent OpenTelemetry demo."""

from __future__ import annotations

import argparse
import os
import sys
import time

from dotenv import load_dotenv

from warehouse_agent.agent import WarehouseAgent, pretty_print_result
from warehouse_agent.llm import LLMClient
from warehouse_agent.telemetry import setup_telemetry, shutdown_telemetry


DEFAULT_QUERY = (
    "注文 ORD-7788 の状況と、関連 SKU の在庫、大阪向け express 配送の ETA を教えてください。"
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="AI Agent × OpenTelemetry × Databricks Unity Catalog demo",
    )
    parser.add_argument("query", nargs="?", default=None, help="User question for the agent")
    parser.add_argument(
        "--export",
        choices=["console", "collector", "delta", "zerobus"],
        default=None,
        help="Span export mode (default: OTEL_EXPORT_MODE or console)",
    )
    parser.add_argument(
        "--provider",
        choices=["mock", "openai", "databricks"],
        default=None,
        help="LLM provider (default: LLM_PROVIDER or mock)",
    )
    parser.add_argument(
        "--flush-wait",
        type=float,
        default=2.0,
        help="Seconds to wait after run so BatchSpanProcessor can flush",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:  # noqa: BLE001
            pass

    args = parse_args(argv)

    if args.export:
        os.environ["OTEL_EXPORT_MODE"] = args.export
    if args.provider:
        os.environ["LLM_PROVIDER"] = args.provider

    tracer = setup_telemetry()
    llm = LLMClient()
    agent = WarehouseAgent(llm=llm, tracer=tracer)

    query = args.query or os.getenv("DEMO_QUERY", DEFAULT_QUERY)
    print(f"provider={llm.provider} model={llm.model} export={os.getenv('OTEL_EXPORT_MODE', 'console')}")
    print(f"query={query}")

    try:
        result = agent.run(query)
        pretty_print_result(result)
        catalog = os.getenv("OTEL_UC_CATALOG", "<catalog>")
        schema = os.getenv("OTEL_UC_SCHEMA", "<schema>")
        prefix = os.getenv("OTEL_UC_TABLE_PREFIX", "<prefix>")
        print(
            "\nUnity Catalog:\n"
            f"  SELECT * FROM {catalog}.{schema}.{prefix}_otel_spans\n"
            f"  WHERE trace_id = '{result.trace_id}'\n"
            "  ORDER BY start_time_unix_nano;"
        )
    finally:
        time.sleep(max(args.flush_wait, 0))
        shutdown_telemetry()

    return 0


if __name__ == "__main__":
    sys.exit(main())
