"""Data quality agent."""

from __future__ import annotations

from pathlib import Path

from ai.agents.state import AgentState
from ai.tools.dq_report_tool import DQReportTool
from ai.tools.schema_registry_tool import build_schema_catalog


class DataQualityAgent:
    name = "data_quality_agent"

    def run(self, state: AgentState) -> AgentState:
        catalog = build_schema_catalog(".")
        reject_summary = _summarize_reject_outputs(Path("."))
        state.dq_findings = {
            "rules": catalog.get("dq_rules", {}),
            "guidance": "Records with required null fields are routed to silver/_rejects by table and date.",
            "reject_summary": reject_summary,
        }
        rule_names = list(state.dq_findings["rules"].keys())
        reject_text = "No live reject outputs found. No fixture reject data is available."
        if reject_summary.get("source_mode") == "live" and reject_summary.get("total_rejects"):
            reasons = ", ".join(f"{k}: {v}" for k, v in reject_summary.get("by_reason", {}).items())
            reject_text = f"Live reject outputs inspected: {reject_summary.get('files_scanned')}. Reject reasons: {reasons}."
        elif reject_summary.get("source_mode") == "fixture" and reject_summary.get("total_rejects"):
            reasons = ", ".join(f"{k}: {v}" for k, v in reject_summary.get("by_reason", {}).items())
            reject_text = (
                "No live reject outputs found. Only fixture data is available. "
                f"Fixture files inspected: {reject_summary.get('files_scanned')}. Reject reasons: {reasons}."
            )
        elif reject_summary.get("source_mode") == "live":
            reject_text = f"Live reject output files were found but contained no parsed reject rows: {reject_summary.get('files_scanned')}."
        state.final_answer = (
            "Silver data quality is governed by required/null rules from `silver/silver_config.py`. "
            f"I found rules for: {', '.join(rule_names) if rule_names else 'no configured tables'}.\n\n"
            f"{reject_text}\n\n"
            "Required nulls are written to `silver/_rejects/<table>/dt=<date>` with `_reject_reason` and "
            "`_reject_table`. Investigate reject counts beside Bronze audit counts before changing ingestion, "
            "because some OpenSky fields can be legitimately sparse."
        )
        state.confidence = "high" if rule_names else "medium"
        state.add_trace(self.name, rules=rule_names, rejects=reject_summary.get("total_rejects", 0))
        return state


def _summarize_reject_outputs(root: Path) -> dict:
    tool = DQReportTool()
    live_candidates = [
        path for path in (
            list(root.glob("silver/_rejects/**/*.jsonl"))
            + list(root.glob("silver/_rejects/**/*.ndjson"))
            + list(root.glob("silver/**/*reject*.jsonl"))
            + list(root.glob("silver/**/*reject*.ndjson"))
        )
        if "tests" not in path.parts and "fixtures" not in path.parts
    ]
    live_summary = _read_reject_candidates(tool, live_candidates)
    if live_summary.get("files_scanned"):
        live_summary["source_mode"] = "live"
        return live_summary

    fixture_candidates = list(root.glob("tests/fixtures/*reject*.jsonl")) + list(root.glob("tests/fixtures/*reject*.ndjson"))
    fixture_summary = _read_reject_candidates(tool, fixture_candidates)
    fixture_summary["source_mode"] = "fixture" if fixture_summary.get("files_scanned") else "none"
    return fixture_summary


def _read_reject_candidates(tool: DQReportTool, candidates: list[Path]) -> dict:
    records = []
    files = []
    for path in candidates[:25]:
        try:
            loaded = tool.read_rejects_jsonl(path)
        except Exception:
            continue
        if loaded:
            files.append(str(path))
            records.extend(loaded)
    summary = tool.summarize_rejects(records)
    summary["files_scanned"] = files
    return summary
