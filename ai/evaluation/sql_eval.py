"""SQL safety evaluation utilities."""

from __future__ import annotations

from ai.tools.duckdb_sql_tool import UnsafeSQLRejected, enforce_limit, validate_read_only_sql


def evaluate_sql(sql: str, max_rows: int = 100) -> dict:
    try:
        safe = enforce_limit(sql, max_rows)
        validate_read_only_sql(safe)
        return {"valid": True, "safe_sql": safe, "error": ""}
    except UnsafeSQLRejected as exc:
        return {"valid": False, "safe_sql": "", "error": str(exc)}
