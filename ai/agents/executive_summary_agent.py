"""Executive summary agent."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from ai.agents.state import AgentState
from ai.tools.audit_log_tool import AuditLogTool
from ai.tools.duckdb_sql_tool import DuckDBSQLTool


class ExecutiveSummaryAgent:
    name = "executive_summary_agent"

    def __init__(self, sql_tool: DuckDBSQLTool | None = None, audit_tool: AuditLogTool | None = None):
        self.sql_tool = sql_tool or DuckDBSQLTool()
        self.audit_tool = audit_tool or AuditLogTool(".")

    def run(self, state: AgentState, *, save: bool = False) -> AgentState:
        audit = self.audit_tool.summarize_local_logs()
        top_airports = []
        sql_error = ""
        paths = self.sql_tool.default_gold_table_paths()
        sql = (
            "SELECT airport, total_movements, total_arrivals, total_departures, airport_rank "
            f"FROM delta_scan('{paths['mart_airport_performance']}') "
            "ORDER BY total_movements DESC"
        )
        result = self.sql_tool.execute(sql)
        if result.error:
            sql_error = result.error
        else:
            top_airports = result.rows[:5]
            state.generated_sql = result.sql
            state.sql_result = {
                "rows": result.rows,
                "row_count": result.row_count,
                "execution_time_ms": result.execution_time_ms,
                "error": "",
                "demo_mode": False,
            }
        airport_lines = ["- Top airport data is unavailable; start MinIO and build Gold marts to populate this section."]
        if top_airports:
            airport_lines = [
                f"- {row.get('airport')}: {row.get('total_movements')} movements "
                f"({row.get('total_arrivals')} arrivals, {row.get('total_departures')} departures)"
                for row in top_airports
            ]
        statuses = ", ".join(f"{key}: {value}" for key, value in audit.get("statuses", {}).items()) or "no audit records"
        state.final_answer = (
            "# Aviation Lakehouse Executive Summary\n\n"
            "- Data platform: Bronze raw OpenSky ingestion, Silver Delta quality/upserts, Gold full-refresh marts.\n"
            f"- Health evidence: {audit.get('total_records', 0)} audit record(s), statuses: {statuses}.\n"
            "- Quality focus: monitor Silver rejects, required/null rules, and schema drift before trusting Gold trends.\n"
            "- Top airport activity:\n"
            + "\n".join(airport_lines)
            + "\n- Recommended action: keep Qdrant/docs indexed, run AI evals, and use SQL/anomaly agents for evidence-backed demos."
        )
        if sql_error:
            state.errors.append(sql_error)
        if save:
            Path("reports").mkdir(exist_ok=True)
            out = Path("reports") / f"ai_executive_summary_{datetime.now():%Y%m%d}.md"
            out.write_text(state.final_answer, encoding="utf-8")
            state.add_trace(self.name, report=str(out))
        else:
            state.add_trace(self.name, audit_records=audit.get("total_records", 0), top_airports=len(top_airports), sql_error=sql_error)
        state.confidence = "medium" if top_airports or audit.get("total_records") else "low"
        return state
