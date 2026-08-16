"""Agent trace validation."""

from __future__ import annotations

import json
from pathlib import Path


def validate_trace_file(path: str | Path) -> dict:
    p = Path(path)
    if not p.exists():
        return {"valid": False, "error": "trace file missing"}
    data = json.loads(p.read_text(encoding="utf-8"))
    return {
        "valid": bool(data.get("trace_steps")) and bool(data.get("trace_id")),
        "steps": len(data.get("trace_steps", [])),
        "error": "",
    }
