"""JSONL conversation memory."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path


class ConversationMemory:
    def __init__(self, path: str | Path = "logs/ai_conversation_memory.jsonl"):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, user_query: str, final_answer: str) -> None:
        record = {"timestamp": datetime.now(timezone.utc).isoformat(), "user_query": user_query, "final_answer": final_answer}
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record) + "\n")
