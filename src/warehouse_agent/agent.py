"""Multi-step warehouse agent with GenAI semantic convention spans."""

from __future__ import annotations

import os
import uuid
from dataclasses import dataclass

from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode

from .llm import SYSTEM_PROMPT, ChatMessage, LLMClient
from .tools import execute_tool


@dataclass
class AgentResult:
    answer: str
    trace_id: str
    turns: int
    tool_calls: int


class WarehouseAgent:
    def __init__(self, llm: LLMClient | None = None, tracer: trace.Tracer | None = None) -> None:
        self.llm = llm or LLMClient()
        self.tracer = tracer or trace.get_tracer("warehouse.agent", "0.1.0")
        self.max_turns = int(os.getenv("AGENT_MAX_TURNS", "6"))
        self.agent_name = os.getenv("AGENT_NAME", "warehouse-ops-agent")

    def run(self, user_query: str) -> AgentResult:
        span_name = f"invoke_agent {self.agent_name}"
        with self.tracer.start_as_current_span(span_name, kind=trace.SpanKind.INTERNAL) as root:
            root.set_attribute("gen_ai.operation.name", "invoke_agent")
            root.set_attribute("gen_ai.agent.name", self.agent_name)
            root.set_attribute("gen_ai.agent.description", "Warehouse inventory and order assistant")
            root.set_attribute("gen_ai.provider.name", self.llm.provider)
            root.set_attribute("gen_ai.request.model", self.llm.model)
            root.set_attribute("user.input", user_query[:2000])
            root.set_attribute("session.id", os.getenv("DEMO_SESSION_ID", str(uuid.uuid4())))
            comparison_id = os.getenv("DEMO_COMPARISON_ID", "").strip()
            if comparison_id:
                root.set_attribute("demo.comparison_id", comparison_id)
            simulate_failure = os.getenv("SIMULATE_FAILURE", "").strip()
            if simulate_failure:
                root.set_attribute("demo.simulate_failure", simulate_failure)

            messages: list[ChatMessage] = [
                ChatMessage(role="system", content=SYSTEM_PROMPT),
                ChatMessage(role="user", content=user_query),
            ]

            turns = 0
            tool_calls = 0
            final_answer = ""

            try:
                while turns < self.max_turns:
                    turns += 1
                    with self.tracer.start_as_current_span(f"agent.turn.{turns}") as turn_span:
                        turn_span.set_attribute("agent.turn", turns)
                        result = self.llm.chat(messages, self.tracer)
                        messages.append(result.message)

                        if not result.message.tool_calls:
                            final_answer = result.message.content or ""
                            turn_span.set_attribute("agent.turn.final", True)
                            break

                        for call in result.message.tool_calls:
                            tool_calls += 1
                            fn = call["function"]
                            tool_payload = execute_tool(fn["name"], fn.get("arguments", "{}"), self.tracer)
                            messages.append(
                                ChatMessage(
                                    role="tool",
                                    content=tool_payload,
                                    tool_call_id=call.get("id"),
                                    name=fn["name"],
                                )
                            )
                        turn_span.set_attribute("agent.turn.tool_calls", len(result.message.tool_calls))
                else:
                    final_answer = "最大ターン数に達したため回答を打ち切りました。"
                    root.set_attribute("agent.max_turns_reached", True)

                root.set_attribute("agent.turns", turns)
                root.set_attribute("agent.tool_calls", tool_calls)
                root.set_attribute("gen_ai.response.text", final_answer[:2000])
                root.set_status(Status(StatusCode.OK))
            except Exception as exc:  # noqa: BLE001
                root.record_exception(exc)
                root.set_status(Status(StatusCode.ERROR, str(exc)))
                raise

            ctx = root.get_span_context()
            trace_id = format(ctx.trace_id, "032x") if ctx.is_valid else ""
            return AgentResult(
                answer=final_answer,
                trace_id=trace_id,
                turns=turns,
                tool_calls=tool_calls,
            )


def pretty_print_result(result: AgentResult) -> None:
    print("\n=== Agent Result ===")
    print(f"trace_id : {result.trace_id}")
    print(f"turns    : {result.turns}")
    print(f"tool_calls: {result.tool_calls}")
    print(f"answer   : {result.answer}")
    print(
        "\nUnity Catalog で確認する例:\n"
        f"  SELECT * FROM <catalog>.<schema>.<prefix>_otel_spans\n"
        f"  WHERE trace_id = '{result.trace_id}'\n"
        "  ORDER BY start_time_unix_nano;"
    )
