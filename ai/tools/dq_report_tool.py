"""Data quality reject report tooling."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any


class DQReportTool:
    def read_rejects_jsonl(self, path: str | Path) -> list[dict[str, Any]]:
        records = []
        for line in Path(path).read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.strip():
                records.append(json.loads(line))
        return records

    def summarize_rejects(self, records: list[dict[str, Any]]) -> dict[str, Any]:
        by_reason = Counter(str(r.get("_reject_reason") or r.get("reason") or "unknown") for r in records)
        by_table = Counter(str(r.get("_reject_table") or r.get("table") or "unknown") for r in records)
        return {"total_rejects": len(records), "by_reason": dict(by_reason), "by_table": dict(by_table)}

    def markdown_report(self, summary: dict[str, Any]) -> str:
        lines = ["# AI Data Quality Report", "", f"Total rejects: {summary.get('total_rejects', 0)}", ""]
        lines.append("## Reject Reasons")
        for reason, count in summary.get("by_reason", {}).items():
            lines.append(f"- {reason}: {count}")
        lines.append("")
        lines.append("## Tables")
        for table, count in summary.get("by_table", {}).items():
            lines.append(f"- {table}: {count}")
        return "\n".join(lines) + "\n"
