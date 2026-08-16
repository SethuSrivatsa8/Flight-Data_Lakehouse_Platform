"""Pipeline operations agent."""

from __future__ import annotations

from ai.agents.state import AgentState
from ai.tools.audit_log_tool import AuditLogTool


class PipelineOpsAgent:
    name = "pipeline_ops_agent"

    def __init__(self, audit_tool: AuditLogTool | None = None):
        self.audit_tool = audit_tool or AuditLogTool(".")

    def run(self, state: AgentState) -> AgentState:
        summary = self.audit_tool.summarize_local_logs()
        state.ops_findings = summary
        failed = summary.get("failed_runs", [])
        latest = summary.get("latest", [])
        statuses = summary.get("statuses", {})
        layers = summary.get("layers", {})
        status_text = ", ".join(f"{key}: {value}" for key, value in statuses.items()) or "none"
        layer_text = ", ".join(f"{key}: {value}" for key, value in layers.items()) or "unknown"
        failure_text = "No failed audit records were found."
        if failed:
            first = failed[0]
            failure_text = (
                f"Latest failure candidate: layer={first.get('layer')}, table={first.get('table')}, "
                f"time={first.get('timestamp')}, error={first.get('error') or 'not provided'}."
            )
        latest_text = "No timestamped audit entries found."
        if latest:
            latest_text = "; ".join(
                f"{item.get('layer')}:{item.get('status')}:{item.get('table')}" for item in latest[:3]
            )
        state.final_answer = (
            "I inspected local audit records and pipeline status evidence.\n\n"
            f"Records inspected: {summary.get('total_records', 0)}. Statuses: {status_text}. Layers: {layer_text}.\n"
            f"Latest entries: {latest_text}\n"
            f"{failure_text}\n\n"
            "Safe recovery order: rerun Bronze ingestion/backfill for missing raw partitions, run Silver transform/backfill "
            "to rebuild validated Delta tables, then run the Gold full refresh so marts reflect the repaired Silver data."
        )
        state.confidence = "medium" if summary.get("total_records") else "low"
        state.add_trace(
            self.name,
            total_records=summary.get("total_records", 0),
            statuses=statuses,
            failed_count=len(failed),
        )
        return state
