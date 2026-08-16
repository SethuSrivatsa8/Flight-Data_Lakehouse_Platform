"""Shared LangGraph-compatible agent state."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional


def redact_secrets(value: Any) -> Any:
    """Recursively redact values whose keys look secret-bearing."""
    if isinstance(value, dict):
        return {
            key: "<redacted>" if _is_secret_key(str(key)) else redact_secrets(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [redact_secrets(item) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_secrets(item) for item in value)
    return value


def _is_secret_key(key: str) -> bool:
    lowered = key.lower()
    return any(token in lowered for token in ["key", "secret", "token", "password", "credential"])


@dataclass
class AgentState:
    user_query: str
    intent: Optional[str] = None
    selected_agent: Optional[str] = None
    retrieved_context: list[dict[str, Any]] = field(default_factory=list)
    table_schemas: dict[str, Any] = field(default_factory=dict)
    generated_sql: str = ""
    sql_result: dict[str, Any] = field(default_factory=dict)
    dq_findings: dict[str, Any] = field(default_factory=dict)
    ops_findings: dict[str, Any] = field(default_factory=dict)
    anomaly_findings: list[dict[str, Any]] = field(default_factory=list)
    backfill_plan: dict[str, Any] = field(default_factory=dict)
    final_answer: str = ""
    confidence: str = "low"
    citations: list[dict[str, Any]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    trace_steps: list[dict[str, Any]] = field(default_factory=list)
    trace_id: Optional[str] = None

    def add_trace(self, step: str, **data: Any) -> None:
        redacted = redact_secrets(data)
        self.trace_steps.append({"step": step, **redacted})
