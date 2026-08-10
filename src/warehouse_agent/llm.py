"""LLM backends: mock (offline), OpenAI, or Databricks Model Serving."""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from typing import Any, Literal

from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode

ProviderName = Literal["mock", "openai", "databricks"]

SYSTEM_PROMPT = (
    "You are a warehouse operations agent. "
    "Use tools to look up inventory, orders, and ETA. "
    "Answer briefly in Japanese."
)


@dataclass
class ChatMessage:
    role: str
    content: str | None = None
    tool_calls: list[dict[str, Any]] | None = None
    tool_call_id: str | None = None
    name: str | None = None

    def to_openai(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"role": self.role}
        if self.content is not None:
            payload["content"] = self.content
        if self.tool_calls is not None:
            payload["tool_calls"] = self.tool_calls
        if self.tool_call_id is not None:
            payload["tool_call_id"] = self.tool_call_id
        if self.name is not None:
            payload["name"] = self.name
        return payload


@dataclass
class ChatResult:
    message: ChatMessage
    model: str
    input_tokens: int
    output_tokens: int
    finish_reason: str
    provider: ProviderName


TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "lookup_inventory",
            "description": "Look up warehouse inventory for a SKU.",
            "parameters": {
                "type": "object",
                "properties": {
                    "sku": {"type": "string", "description": "Product SKU, e.g. SKU-1001"},
                },
                "required": ["sku"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lookup_order",
            "description": "Look up an order by order ID.",
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {"type": "string", "description": "Order ID, e.g. ORD-7788"},
                },
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "calculate_eta",
            "description": "Estimate delivery ETA in days from warehouse region and destination.",
            "parameters": {
                "type": "object",
                "properties": {
                    "warehouse_region": {"type": "string"},
                    "destination_region": {"type": "string"},
                    "priority": {
                        "type": "string",
                        "enum": ["standard", "express"],
                        "default": "standard",
                    },
                },
                "required": ["warehouse_region", "destination_region"],
            },
        },
    },
]


class LLMClient:
    def __init__(self, provider: ProviderName | None = None) -> None:
        self.provider: ProviderName = provider or os.getenv("LLM_PROVIDER", "mock")  # type: ignore[assignment]
        if self.provider not in ("mock", "openai", "databricks"):
            raise ValueError(f"Unsupported LLM_PROVIDER: {self.provider}")
        self.model = os.getenv("LLM_MODEL", self._default_model())
        self._client = None
        if self.provider in ("openai", "databricks"):
            self._client = self._build_openai_client()

    def _default_model(self) -> str:
        if self.provider == "databricks":
            return os.getenv("DATABRICKS_MODEL", "databricks-meta-llama-3-3-70b-instruct")
        if self.provider == "openai":
            return os.getenv("OPENAI_MODEL", "gpt-4o-mini")
        return "mock-warehouse-llm"

    def _build_openai_client(self):
        from openai import OpenAI

        if self.provider == "databricks":
            # Prefer DATABRICKS_HOST / DATABRICKS_TOKEN env vars. Notebooks may
            # inject the notebook runtime apiToken when a secret is missing.
            host = os.getenv("DATABRICKS_HOST", "").rstrip("/")
            token = os.getenv("DATABRICKS_TOKEN", "")
            if not host or not token:
                raise ValueError(
                    "DATABRICKS_HOST and DATABRICKS_TOKEN are required for "
                    "LLM_PROVIDER=databricks (set env or inject notebook apiToken)"
                )
            return OpenAI(api_key=token, base_url=f"{host}/serving-endpoints")

        api_key = os.getenv("OPENAI_API_KEY", "")
        if not api_key:
            raise ValueError("OPENAI_API_KEY is required for LLM_PROVIDER=openai")
        return OpenAI(api_key=api_key)

    def chat(self, messages: list[ChatMessage], tracer: trace.Tracer) -> ChatResult:
        span_name = f"chat {self.model}"
        with tracer.start_as_current_span(span_name, kind=trace.SpanKind.CLIENT) as span:
            span.set_attribute("gen_ai.operation.name", "chat")
            span.set_attribute("gen_ai.provider.name", self.provider)
            span.set_attribute("gen_ai.request.model", self.model)
            span.set_attribute("gen_ai.request.choice.count", 1)
            span.set_attribute("gen_ai.conversation.id", os.getenv("DEMO_CONVERSATION_ID", "demo-conv-1"))

            try:
                if os.getenv("SIMULATE_FAILURE", "").strip().lower() == "llm":
                    raise RuntimeError("simulated llm failure for OTel alert demo")
                if self.provider == "mock":
                    result = self._mock_chat(messages)
                else:
                    result = self._openai_chat(messages)
            except Exception as exc:  # noqa: BLE001
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                raise

            span.set_attribute("gen_ai.response.model", result.model)
            span.set_attribute("gen_ai.response.finish_reasons", result.finish_reason)
            span.set_attribute("gen_ai.usage.input_tokens", result.input_tokens)
            span.set_attribute("gen_ai.usage.output_tokens", result.output_tokens)
            if result.message.tool_calls:
                span.set_attribute("gen_ai.response.has_tool_calls", True)
                span.set_attribute("gen_ai.response.tool_call_count", len(result.message.tool_calls))
            span.set_status(Status(StatusCode.OK))
            return result

    def _openai_chat(self, messages: list[ChatMessage]) -> ChatResult:
        assert self._client is not None
        response = self._client.chat.completions.create(
            model=self.model,
            messages=[m.to_openai() for m in messages],
            tools=TOOL_SCHEMAS,
            tool_choice="auto",
            temperature=0,
        )
        choice = response.choices[0]
        message = choice.message
        tool_calls = None
        if message.tool_calls:
            tool_calls = [
                {
                    "id": tc.id,
                    "type": "function",
                    "function": {
                        "name": tc.function.name,
                        "arguments": tc.function.arguments,
                    },
                }
                for tc in message.tool_calls
            ]

        usage = response.usage
        return ChatResult(
            message=ChatMessage(role="assistant", content=message.content, tool_calls=tool_calls),
            model=response.model or self.model,
            input_tokens=getattr(usage, "prompt_tokens", 0) or 0,
            output_tokens=getattr(usage, "completion_tokens", 0) or 0,
            finish_reason=choice.finish_reason or "stop",
            provider=self.provider,
        )

    def _mock_chat(self, messages: list[ChatMessage]) -> ChatResult:
        """Deterministic tool-calling loop for offline demos."""
        user_text = next((m.content or "" for m in reversed(messages) if m.role == "user"), "")
        tool_results = [m for m in messages if m.role == "tool"]

        if not tool_results:
            sku_match = re.search(r"SKU-\d+", user_text, re.IGNORECASE)
            order_match = re.search(r"ORD-\d+", user_text, re.IGNORECASE)
            tool_calls: list[dict[str, Any]] = []
            if order_match:
                tool_calls.append(
                    {
                        "id": "call_order_1",
                        "type": "function",
                        "function": {
                            "name": "lookup_order",
                            "arguments": json.dumps({"order_id": order_match.group(0).upper()}),
                        },
                    }
                )
            if sku_match:
                tool_calls.append(
                    {
                        "id": "call_inv_1",
                        "type": "function",
                        "function": {
                            "name": "lookup_inventory",
                            "arguments": json.dumps({"sku": sku_match.group(0).upper()}),
                        },
                    }
                )
            if not tool_calls:
                tool_calls.append(
                    {
                        "id": "call_inv_default",
                        "type": "function",
                        "function": {
                            "name": "lookup_inventory",
                            "arguments": json.dumps({"sku": "SKU-1001"}),
                        },
                    }
                )
            return ChatResult(
                message=ChatMessage(role="assistant", content=None, tool_calls=tool_calls),
                model=self.model,
                input_tokens=120,
                output_tokens=40,
                finish_reason="tool_calls",
                provider="mock",
            )

        # After inventory/order tools: fill missing inventory from order, then ETA, then final answer
        names = {m.name for m in tool_results}
        order_payload: dict[str, Any] = {}
        inventory_payload: dict[str, Any] = {}
        for m in tool_results:
            try:
                payload = json.loads(m.content or "{}")
            except json.JSONDecodeError:
                payload = {}
            if m.name == "lookup_order":
                order_payload = payload
            elif m.name == "lookup_inventory":
                inventory_payload = payload

        if "lookup_order" in names and "lookup_inventory" not in names and order_payload.get("sku"):
            return ChatResult(
                message=ChatMessage(
                    role="assistant",
                    content=None,
                    tool_calls=[
                        {
                            "id": "call_inv_from_order",
                            "type": "function",
                            "function": {
                                "name": "lookup_inventory",
                                "arguments": json.dumps({"sku": order_payload["sku"]}),
                            },
                        }
                    ],
                ),
                model=self.model,
                input_tokens=160,
                output_tokens=30,
                finish_reason="tool_calls",
                provider="mock",
            )

        if "calculate_eta" not in names and ("lookup_inventory" in names or "lookup_order" in names):
            warehouse_region = inventory_payload.get("warehouse_region") or "tokyo"
            return ChatResult(
                message=ChatMessage(
                    role="assistant",
                    content=None,
                    tool_calls=[
                        {
                            "id": "call_eta_1",
                            "type": "function",
                            "function": {
                                "name": "calculate_eta",
                                "arguments": json.dumps(
                                    {
                                        "warehouse_region": warehouse_region,
                                        "destination_region": "osaka",
                                        "priority": "express",
                                    }
                                ),
                            },
                        }
                    ],
                ),
                model=self.model,
                input_tokens=180,
                output_tokens=35,
                finish_reason="tool_calls",
                provider="mock",
            )

        inventory = {}
        order = {}
        eta = {}
        for m in tool_results:
            try:
                payload = json.loads(m.content or "{}")
            except json.JSONDecodeError:
                payload = {}
            if m.name == "lookup_inventory":
                inventory = payload
            elif m.name == "lookup_order":
                order = payload
            elif m.name == "calculate_eta":
                eta = payload

        answer_parts = [
            "調査結果です。",
        ]
        if order:
            answer_parts.append(
                f"注文 {order.get('order_id')} は status={order.get('status')}、"
                f"SKU={order.get('sku')}、数量={order.get('quantity')} です。"
            )
        if inventory:
            answer_parts.append(
                f"在庫 {inventory.get('sku')} は {inventory.get('quantity_on_hand')} 個、"
                f"倉庫={inventory.get('warehouse_region')} です。"
            )
        if eta:
            answer_parts.append(
                f"ETA は約 {eta.get('eta_days')} 日（priority={eta.get('priority')}）です。"
            )
        answer = " ".join(answer_parts)

        return ChatResult(
            message=ChatMessage(role="assistant", content=answer, tool_calls=None),
            model=self.model,
            input_tokens=220,
            output_tokens=90,
            finish_reason="stop",
            provider="mock",
        )
