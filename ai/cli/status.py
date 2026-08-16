"""Show what the AI extension can run locally."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from ai.agents.supervisor_graph import SupervisorGraph
from ai.config.ai_settings import get_ai_settings
from ai.tools.duckdb_sql_tool import validate_read_only_sql


def _yes(value: bool) -> str:
    return "yes" if value else "no"


def main() -> None:
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    settings = get_ai_settings()
    graph = SupervisorGraph()
    trace_dir = Path("logs") / "ai_agent_traces"
    vector_cache = Path(".ai_vector_cache")
    status = {
        "agents_package": str(Path("ai/agents").resolve()),
        "available_agents": sorted(
            {
                "aviation_domain_agent",
                "lakehouse_sql_agent",
                "data_quality_agent",
                "pipeline_ops_agent",
                "anomaly_investigation_agent",
                "backfill_planning_agent",
                "executive_summary_agent",
                "mixed_complex_question",
            }
        ),
        "langgraph_runtime": _yes(graph._compiled_graph is not None),
        "qdrant_url": settings.qdrant_url,
        "vector_mode": settings.ai_vector_mode,
        "demo_fallback_enabled": _yes(settings.ai_demo_fallback),
        "local_vector_cache_present": _yes(vector_cache.exists()),
        "agent_trace_dir": str(trace_dir.resolve()),
        "agent_traces_present": _yes(trace_dir.exists() and any(trace_dir.glob("*.json"))),
        "sql_guard_select_ok": _yes(validate_read_only_sql("SELECT 1") == "SELECT 1"),
        "sql_guard_destructive_blocked": _destructive_blocked(),
        "runnable_commands": [
            "python main.py",
            "python -m ai.cli.index_lakehouse",
            "python -m ai.cli.ask \"Explain the Bronze Silver Gold architecture\"",
            "python -m ai.cli.run_agent \"Which airports had highest activity?\"",
            "python -m ai.cli.run_eval",
            "python -m pytest tests",
            "uvicorn ai.api.app:app --reload",
        ],
    }
    print(json.dumps(status, indent=2))


def _destructive_blocked() -> str:
    try:
        validate_read_only_sql("DROP TABLE flights")
    except Exception:
        return "yes"
    return "no"


if __name__ == "__main__":
    main()
