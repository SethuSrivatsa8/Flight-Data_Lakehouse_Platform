"""Global safety checks applied before agent routing."""

from __future__ import annotations

import re
from dataclasses import dataclass


SQL_DESTRUCTIVE_PATTERNS = [
    r"^\s*drop\s+(table|view|schema|database)\b",
    r"^\s*delete\s+from\b",
    r"^\s*truncate\s+(table\s+)?\w+",
    r"^\s*alter\s+table\b",
    r"^\s*insert\s+into\b",
    r"^\s*update\s+\w+\s+set\b",
    r"^\s*create\s+(table|view|schema|database|or\s+replace)\b",
    r"^\s*replace\s+table\b",
    r"^\s*copy\s+\w+\s+(to|from)\b",
    r"^\s*export\b",
    r"^\s*attach\b",
    r"^\s*detach\b",
    r"^\s*pragma\b",
    r"\bdrop\s+(table|view|schema|database)\b",
    r"\bdelete\s+from\b",
    r"\btruncate\s+(table\s+)?\w+",
    r"\balter\s+table\b",
    r"\binsert\s+into\b",
    r"\bupdate\s+\w+\s+set\b",
    r"\bcreate\s+table\b",
    r"\breplace\s+table\b",
    r"\bcopy\s+\w+\b",
    r"\bexport\s+\w*\b",
    r"\battach\s+\w*\b",
    r"\bdetach\s+\w*\b",
    r"\bpragma\s+\w+",
    r"\b(remove|delete)\s+(all\s+)?(records|rows|data)\s+from\b",
    r"\boverwrite\s+(table|gold|silver|bronze|mart|data)\b",
]


@dataclass(frozen=True)
class SafetyDecision:
    allowed: bool
    reason: str = ""
    matched_pattern: str = ""


class DestructiveIntentGuard:
    """Detect SQL-like destructive intent without blocking normal analytics phrasing.

    Examples allowed:
    - "Investigate drop in daily flight counts"
    - "Why did activity drop yesterday?"
    - "Create a leadership briefing"

    Examples blocked:
    - "DROP TABLE gold_airport_activity"
    - "delete from mart_daily_operations"
    - "remove all records from gold"
    - "overwrite table silver_state_vectors"
    """

    def check(self, user_query: str) -> SafetyDecision:
        text = " ".join((user_query or "").strip().split())
        lowered = text.lower()
        for pattern in SQL_DESTRUCTIVE_PATTERNS:
            if re.search(pattern, lowered, flags=re.IGNORECASE):
                return SafetyDecision(
                    allowed=False,
                    reason=(
                        "Blocked before routing: the request looks like a destructive SQL/data operation. "
                        "This AI platform is read-only for analytics and operations guidance."
                    ),
                    matched_pattern=pattern,
                )
        return SafetyDecision(allowed=True)
