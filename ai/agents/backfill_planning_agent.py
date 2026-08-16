"""Backfill planning agent."""

from __future__ import annotations

import re
import urllib.request
from datetime import datetime, timezone, timedelta, date
from pathlib import Path

from ai.agents.state import AgentState
from ai.config.ai_settings import get_ai_settings
from ai.tools.backfill_planner_tool import BackfillPlannerTool
from ai.tools.bronze_completion_tool import BronzeCompletionTool
from ai.tools.minio_object_tool import MinioObjectTool


class BackfillPlanningAgent:
    name = "backfill_planning_agent"

    def __init__(self, tool: BackfillPlannerTool | None = None, completion_tool: BronzeCompletionTool | None = None):
        self.tool = tool or BackfillPlannerTool()
        self.completion_tool = completion_tool or BronzeCompletionTool()

    def run(self, state: AgentState) -> AgentState:
        dates = re.findall(r"\d{4}-\d{2}-\d{2}", state.user_query)
        if len(dates) >= 2:
            date_from, date_to = dates[0], dates[1]
        elif len(dates) == 1:
            date_from = date_to = dates[0]
        else:
            yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
            date_from = date_to = str(yesterday)
        plan = self.tool.plan(date_from, date_to)
        should_check_completion = _asks_for_completion_check(state.user_query)
        completion_report = self._check_completion(date_from, date_to) if should_check_completion else {
            "source": "skipped",
            "warning": "Completion inspection skipped because the request did not ask for completed partitions or sentinels.",
            "dates": [],
        }
        state.backfill_plan = {
            "date_from": plan.date_from,
            "date_to": plan.date_to,
            "commands": plan.commands,
            "explanation": plan.explanation,
            "completion_checks": completion_report,
        }
        state.final_answer = (
            plan.explanation
            + "\n\nCompletion check:\n"
            + _format_completion_report(completion_report)
            + "\n\n"
            + "\n".join(f"- `{cmd}`" for cmd in plan.commands)
        )
        state.confidence = "high"
        state.add_trace(self.name, date_from=date_from, date_to=date_to, completion_source=completion_report.get("source"))
        return state

    def _check_completion(self, date_from: str, date_to: str) -> dict:
        settings = get_ai_settings()
        sources = ["states", "arrivals", "departures", "flights_interval", "flights_aircraft"]
        dates = _date_range(date_from, date_to)
        report = {"source": "local", "warning": "", "dates": []}
        s3_client = None
        if settings.ai_enable_minio_inspection:
            try:
                _probe_minio(settings.minio_endpoint)
                s3_client = MinioObjectTool().build_client()
                report["source"] = "minio"
            except Exception as exc:
                report["source"] = "local"
                report["warning"] = f"MinIO unavailable for completion inspection: {exc}"
        else:
            report["warning"] = "MinIO inspection disabled by AI_ENABLE_MINIO_INSPECTION=false."

        for partition_date in dates:
            checks = []
            for source in sources:
                if s3_client is not None:
                    status = self.completion_tool.check_s3_date_partition(
                        s3_client,
                        settings.minio_bucket_bronze,
                        source,
                        partition_date,
                    )
                else:
                    status = self.completion_tool.check_local_date_partition(
                        Path("bronze"),
                        source,
                        partition_date,
                    )
                checks.append(
                    {
                        "source": source,
                        "prefix": status.prefix,
                        "complete": status.complete,
                        "object_count": status.object_count,
                        "recommendation": status.recommendation,
                    }
                )
            complete_count = sum(1 for item in checks if item["complete"])
            report["dates"].append(
                {
                    "date": partition_date,
                    "complete_sources": complete_count,
                    "total_sources": len(checks),
                    "checks": checks,
                }
            )
        return report


def _date_range(date_from: str, date_to: str) -> list[str]:
    start = date.fromisoformat(date_from)
    end = date.fromisoformat(date_to)
    if end < start:
        start, end = end, start
    days = []
    cur = start
    while cur <= end and len(days) < 31:
        days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def _asks_for_completion_check(query: str) -> bool:
    lowered = query.lower()
    return any(term in lowered for term in ["complete", "completion", "_complete", "sentinel", "already done", "already ingested"])


def _probe_minio(endpoint: str) -> None:
    url = endpoint.rstrip("/") + "/minio/health/live"
    with urllib.request.urlopen(url, timeout=1) as response:
        if response.status >= 400:
            raise RuntimeError(f"MinIO health returned HTTP {response.status}")


def _format_completion_report(report: dict) -> str:
    lines = [f"- Inspection source: {report.get('source')}"]
    if report.get("warning"):
        lines.append(f"- Warning: {report['warning']}")
    for day in report.get("dates", []):
        missing = [item["source"] for item in day.get("checks", []) if not item.get("complete")]
        complete = [item["source"] for item in day.get("checks", []) if item.get("complete")]
        lines.append(
            f"- {day['date']}: {day['complete_sources']}/{day['total_sources']} Bronze source groups complete. "
            f"Complete: {', '.join(complete) if complete else 'none'}. "
            f"Missing/unproven: {', '.join(missing) if missing else 'none'}."
        )
    return "\n".join(lines)
