"""Delta table inspection helpers."""

from __future__ import annotations

from pathlib import Path
from typing import Any


class DeltaTableInspector:
    def list_local_delta_tables(self, root: str | Path) -> list[str]:
        root_path = Path(root)
        return [str(p.parent) for p in root_path.rglob("_delta_log") if p.is_dir()]

    def inspect_duckdb_table(self, duckdb_tool, table_expr: str) -> dict[str, Any]:
        result = duckdb_tool.execute(f"SELECT * FROM {table_expr} LIMIT 0")
        return {"table": table_expr, "columns": list(result.rows[0].keys()) if result.rows else [], "error": result.error}
