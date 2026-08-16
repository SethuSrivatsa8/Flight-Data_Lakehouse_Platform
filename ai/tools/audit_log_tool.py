"""Audit log inspection for Bronze/Silver/Gold operations."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any, Iterable


class AuditLogTool:
    def __init__(self, root: str | Path = "."):
        self.root = Path(root)

    def read_jsonl_file(self, path: str | Path) -> list[dict[str, Any]]:
        records = []
        for line in Path(path).read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return records

    def normalize(self, records: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
        normalized = []
        for rec in records:
            normalized.append(
                {
                    "timestamp": rec.get("recorded_at") or rec.get("timestamp") or rec.get("finished_at"),
                    "layer": rec.get("layer") or _infer_layer(rec),
                    "status": rec.get("status") or rec.get("level"),
                    "table": rec.get("table") or rec.get("mart") or rec.get("endpoint"),
                    "rows": rec.get("records_total") or rec.get("clean_records") or rec.get("rows_written") or rec.get("x_total_records"),
                    "duration_sec": rec.get("duration_sec") or rec.get("x_duration_sec"),
                    "error": rec.get("error") or rec.get("error_message") or rec.get("message", "") if rec.get("level") == "ERROR" else rec.get("error", ""),
                    "raw": rec,
                }
            )
        return normalized

    def summarize(self, records: Iterable[dict[str, Any]]) -> dict[str, Any]:
        norm = self.normalize(records)
        statuses = Counter(str(r.get("status") or "unknown").lower() for r in norm)
        layers = Counter(str(r.get("layer") or "unknown").lower() for r in norm)
        failed = [r for r in norm if str(r.get("status", "")).lower() in {"failed", "error"} or r.get("error")]
        latest = sorted([r for r in norm if r.get("timestamp")], key=lambda r: str(r["timestamp"]), reverse=True)[:5]
        return {"total_records": len(norm), "statuses": dict(statuses), "layers": dict(layers), "failed_runs": failed, "latest": latest}

    def summarize_local_logs(self) -> dict[str, Any]:
        records: list[dict[str, Any]] = []
        for path in [self.root / "ingestion.jsonl", *self.root.glob("*.jsonl")]:
            if path.exists():
                records.extend(self.read_jsonl_file(path))
        return self.summarize(records)


def _infer_layer(record: dict[str, Any]) -> str:
    logger = str(record.get("logger", "")).lower()
    message = str(record.get("message", "")).lower()
    for layer in ("bronze", "silver", "gold"):
        if layer in logger or layer in message:
            return layer
    return "unknown"
