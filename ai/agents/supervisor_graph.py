"""Supervisor workflow for multi-agent aviation intelligence."""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, fields
from datetime import datetime, timezone
from pathlib import Path

from ai.agents.aviation_domain_agent import AviationDomainAgent
from ai.agents.backfill_planning_agent import BackfillPlanningAgent
from ai.agents.data_quality_agent import DataQualityAgent
from ai.agents.executive_summary_agent import ExecutiveSummaryAgent
from ai.agents.anomaly_investigation_agent import AnomalyInvestigationAgent
from ai.agents.lakehouse_sql_agent import LakehouseSQLAgent
from ai.agents.pipeline_ops_agent import PipelineOpsAgent
from ai.agents.router import AgentRouter
from ai.agents.safety import DestructiveIntentGuard
from ai.agents.state import AgentState, redact_secrets
from ai.config.ai_settings import get_ai_settings
from ai.tools.schema_registry_tool import build_schema_catalog
from ai.vectorstore.retriever import AviationRetriever


class SupervisorGraph:
    """Supervisor backed by LangGraph when installed, with a deterministic fallback."""

    def __init__(self):
        self.router = AgentRouter()
        self.safety_guard = DestructiveIntentGuard()
        self.agent_factories = {
            "architecture_explanation": AviationDomainAgent,
            "aviation_domain_question": AviationDomainAgent,
            "sql_analytics_question": LakehouseSQLAgent,
            "data_quality_question": DataQualityAgent,
            "pipeline_failure_question": PipelineOpsAgent,
            "anomaly_investigation": AnomalyInvestigationAgent,
            "backfill_planning": BackfillPlanningAgent,
            "executive_summary": ExecutiveSummaryAgent,
        }
        self._compiled_graph = self._build_langgraph()

    def run(self, query: str) -> AgentState:
        state = AgentState(user_query=query, trace_id=str(uuid.uuid4()))
        if self._compiled_graph is not None:
            try:
                result = self._compiled_graph.invoke(state)
                if isinstance(result, AgentState):
                    self._write_trace(result)
                    return result
                if isinstance(result, dict):
                    allowed = {field.name for field in fields(AgentState)}
                    graph_state = AgentState(**{key: value for key, value in result.items() if key in allowed})
                    self._write_trace(graph_state)
                    return graph_state
            except Exception as exc:
                state.errors.append(f"LangGraph execution fell back to deterministic runner: {exc}")
                state.add_trace("langgraph_fallback", error=str(exc))
        return self._run_deterministic(state)

    def _run_deterministic(self, state: AgentState) -> AgentState:
        state = self._safety_guard_node(state)
        if state.intent == "blocked_unsafe_request":
            self._write_trace(state)
            return state
        state.intent = self.router.classify(state.user_query)
        state.add_trace("route_intent", intent=state.intent)
        state = self._retrieve_context_node(state)
        state = self._introspect_schema_node(state)
        if state.intent == "mixed_complex_question":
            state = PipelineOpsAgent().run(state)
            state = DataQualityAgent().run(state)
            state.final_answer = (
                "Mixed lakehouse question handled with operations and data-quality context. "
                f"Ops={state.ops_findings.get('statuses', {})}; DQ rules={list(state.dq_findings.get('rules', {}).keys())}."
            )
            state.selected_agent = "mixed_complex_question"
        else:
            agent = self._agent_for_intent(state.intent)
            state.selected_agent = getattr(agent, "name", state.intent)
            state = agent.run(state)
        state = self._validate_result_node(state)
        state = self._synthesize_final_answer_node(state)
        self._write_trace(state)
        return state

    def _safety_guard_node(self, state: AgentState) -> AgentState:
        decision = self.safety_guard.check(state.user_query)
        state.add_trace("safety_guard", allowed=decision.allowed, reason=decision.reason, pattern=decision.matched_pattern)
        if not decision.allowed:
            state.intent = "blocked_unsafe_request"
            state.selected_agent = "safety_guard"
            state.confidence = "high"
            state.final_answer = (
                f"{decision.reason}\n\n"
                "Allowed examples: ask for a SELECT-only analysis, request a backfill plan, or ask why data changed. "
                "Blocked examples: DROP TABLE, DELETE FROM, TRUNCATE, overwrite table, or remove all records."
            )
        return state

    def _route_node(self, state: AgentState) -> AgentState:
        state.intent = self.router.classify(state.user_query)
        state.add_trace("route_intent", intent=state.intent)
        return state

    def _retrieve_context_node(self, state: AgentState) -> AgentState:
        if state.intent in {"architecture_explanation", "aviation_domain_question", "data_quality_question", "pipeline_failure_question", "mixed_complex_question"}:
            try:
                docs = AviationRetriever().retrieve(state.user_query, limit=4)
                state.retrieved_context = [
                    {"text": doc.text[:1000], "score": doc.score, "metadata": doc.metadata}
                    for doc in docs
                ]
                state.add_trace("retrieve_context", count=len(state.retrieved_context))
            except Exception as exc:
                state.errors.append(f"Context retrieval failed: {exc}")
                state.add_trace("retrieve_context", count=0, error=str(exc))
        else:
            state.add_trace("retrieve_context", skipped=True, intent=state.intent)
        return state

    def _introspect_schema_node(self, state: AgentState) -> AgentState:
        if state.intent in {"sql_analytics_question", "data_quality_question", "anomaly_investigation", "executive_summary", "mixed_complex_question"}:
            try:
                state.table_schemas = build_schema_catalog(".")
                state.add_trace(
                    "introspect_schema",
                    silver_tables=list(state.table_schemas.get("silver", {}).get("schemas", {}).keys()),
                    gold_marts=list(state.table_schemas.get("gold_marts", {}).keys()),
                )
            except Exception as exc:
                state.errors.append(f"Schema introspection failed: {exc}")
                state.add_trace("introspect_schema", error=str(exc))
        else:
            state.add_trace("introspect_schema", skipped=True, intent=state.intent)
        return state

    def _dispatch_node(self, state: AgentState) -> AgentState:
        if state.intent == "mixed_complex_question":
            state = PipelineOpsAgent().run(state)
            state = DataQualityAgent().run(state)
            state.final_answer = (
                "Mixed lakehouse question handled with operations and data-quality context. "
                f"Ops={state.ops_findings.get('statuses', {})}; DQ rules={list(state.dq_findings.get('rules', {}).keys())}."
            )
            state.selected_agent = "mixed_complex_question"
            return state
        agent = self._agent_for_intent(state.intent)
        state.selected_agent = getattr(agent, "name", state.intent)
        return agent.run(state)

    def _validate_result_node(self, state: AgentState) -> AgentState:
        state.add_trace(
            "validate_result",
            has_answer=bool(state.final_answer),
            confidence=state.confidence,
            errors=len(state.errors),
            sql_error=state.sql_result.get("error", "") if state.sql_result else "",
        )
        if not state.final_answer and state.errors:
            state.intent = state.intent or "error"
            state.selected_agent = state.selected_agent or "error_handler"
            state.final_answer = "I could not complete the request. Errors: " + "; ".join(state.errors)
            state.confidence = "low"
        return state

    def _synthesize_final_answer_node(self, state: AgentState) -> AgentState:
        if not state.final_answer:
            state.final_answer = "I do not have enough information to answer this request safely."
            state.confidence = "low"
        state.add_trace("synthesize_final_answer", answer_chars=len(state.final_answer))
        return state

    def _after_safety(self, state: AgentState) -> str:
        return "blocked" if state.intent == "blocked_unsafe_request" else "safe"

    def _agent_for_intent(self, intent: str | None):
        factory = self.agent_factories.get(intent or "", AviationDomainAgent)
        return factory()

    def _build_langgraph(self):
        """Create a real LangGraph state machine when langgraph is installed."""
        try:
            from langgraph.graph import END, StateGraph
        except Exception:
            return None

        graph = StateGraph(AgentState)
        graph.add_node("safety_guard", self._safety_guard_node)
        graph.add_node("route_intent", self._route_node)
        graph.add_node("retrieve_context", self._retrieve_context_node)
        graph.add_node("introspect_schema", self._introspect_schema_node)
        graph.add_node("execute_agent", self._dispatch_node)
        graph.add_node("validate_result", self._validate_result_node)
        graph.add_node("synthesize_final_answer", self._synthesize_final_answer_node)
        graph.set_entry_point("safety_guard")
        graph.add_conditional_edges(
            "safety_guard",
            self._after_safety,
            {"blocked": "synthesize_final_answer", "safe": "route_intent"},
        )
        graph.add_edge("route_intent", "retrieve_context")
        graph.add_edge("retrieve_context", "introspect_schema")
        graph.add_edge("introspect_schema", "execute_agent")
        graph.add_edge("execute_agent", "validate_result")
        graph.add_edge("validate_result", "synthesize_final_answer")
        graph.add_edge("synthesize_final_answer", END)
        return graph.compile()

    def _write_trace(self, state: AgentState) -> None:
        settings = get_ai_settings()
        if not settings.ai_enable_agent_tracing:
            return
        out_dir = Path("logs") / "ai_agent_traces"
        out_dir.mkdir(parents=True, exist_ok=True)
        payload = asdict(state)
        payload["created_at"] = datetime.now(timezone.utc).isoformat()
        payload = redact_secrets(payload)
        (out_dir / f"{state.trace_id}.json").write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")


def run_supervisor(query: str) -> dict:
    state = SupervisorGraph().run(query)
    return asdict(state)
