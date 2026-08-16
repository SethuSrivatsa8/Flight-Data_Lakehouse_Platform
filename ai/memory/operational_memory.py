"""Operational memory for generated run summaries."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


class OperationalMemory:
    def __init__(self, path: str | Path = "logs/ai_operational_memory.jsonl"):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, event: dict[str, Any]) -> None:
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(event, default=str) + "\n")
