"""Read-only DuckDB SQL tool for Gold/Silver lakehouse analytics."""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from typing import Any, Iterable, Optional
from urllib.error import URLError
from urllib.request import urlopen

from ai.config.ai_settings import get_ai_settings


FORBIDDEN_SQL = {
    "insert",
    "update",
    "delete",
    "drop",
    "alter",
    "create",
    "copy",
    "export",
    "pragma",
    "attach",
    "detach",
    "install",
    "load",
    "vacuum",
    "merge",
    "replace",
    "truncate",
}


@dataclass
class SQLResult:
    sql: str
    rows: list[dict[str, Any]]
    row_count: int
    execution_time_ms: float
    error: str = ""


class UnsafeSQLRejected(ValueError):
    pass


def _strip_sql(sql: str) -> str:
    sql = re.sub(r"--.*?$", "", sql, flags=re.MULTILINE)
    sql = re.sub(r"/\*.*?\*/", "", sql, flags=re.DOTALL)
    return sql.strip().rstrip(";").strip()


def validate_read_only_sql(sql: str) -> str:
    cleaned = _strip_sql(sql)
    if not cleaned:
        raise UnsafeSQLRejected("SQL is empty.")
    if ";" in cleaned:
        raise UnsafeSQLRejected("Multiple SQL statements are not allowed.")
    first = cleaned.split(None, 1)[0].lower()
    if first not in {"select", "with"}:
        raise UnsafeSQLRejected("Only SELECT or WITH read-only queries are allowed.")
    tokens = set(re.findall(r"\b[a-z_]+\b", cleaned.lower()))
    forbidden = sorted(tokens & FORBIDDEN_SQL)
    if forbidden:
        raise UnsafeSQLRejected(f"Destructive or unsafe SQL keyword(s) blocked: {', '.join(forbidden)}")
    return cleaned


def enforce_limit(sql: str, max_rows: int) -> str:
    cleaned = validate_read_only_sql(sql)
    if re.search(r"\blimit\s+\d+\b", cleaned, flags=re.IGNORECASE):
        return cleaned
    return f"{cleaned}\nLIMIT {int(max_rows)}"


class DuckDBSQLTool:
    """Execute SELECT-only DuckDB queries with a hard row cap."""

    def __init__(self, database: str = ":memory:", max_rows: Optional[int] = None):
        self.settings = get_ai_settings()
        self.max_rows = max_rows or self.settings.ai_max_sql_rows
        self.database = database
        self._con = None

    def connect(self):
        if self._con is None:
            import duckdb

            self._con = duckdb.connect(self.database)
        return self._con

    def configure_minio(self) -> None:
        """Configure DuckDB S3 settings; extension loading is best-effort."""
        con = self.connect()
        endpoint = self.settings.minio_endpoint.replace("http://", "").replace("https://", "")
        use_ssl = "true" if self.settings.minio_endpoint.startswith("https") else "false"
        for statement in ["INSTALL httpfs", "LOAD httpfs", "INSTALL delta", "LOAD delta"]:
            try:
                con.execute(statement)
            except Exception:
                pass
        for statement in [
            f"""
            CREATE OR REPLACE SECRET minio (
                TYPE S3,
                KEY_ID '{self.settings.minio_access_key}',
                SECRET '{self.settings.minio_secret_key}',
                ENDPOINT '{endpoint}',
                URL_STYLE 'path',
                USE_SSL {use_ssl},
                REGION 'ap-south-1'
            )
            """,
            f"SET s3_endpoint='{endpoint}'",
            f"SET s3_access_key_id='{self.settings.minio_access_key}'",
            f"SET s3_secret_access_key='{self.settings.minio_secret_key}'",
            f"SET s3_use_ssl='{use_ssl}'",
            "SET s3_url_style='path'",
        ]:
            try:
                con.execute(statement)
            except Exception:
                pass

    def register_rows(self, table_name: str, rows: Iterable[dict[str, Any]]) -> None:
        import pandas as pd

        self.connect().register(table_name, pd.DataFrame(list(rows)))

    def execute(self, sql: str) -> SQLResult:
        if not self.settings.ai_enable_sql_execution:
            return SQLResult(sql=sql, rows=[], row_count=0, execution_time_ms=0, error="SQL execution disabled.")
        try:
            safe_sql = enforce_limit(sql, self.max_rows)
        except UnsafeSQLRejected as exc:
            return SQLResult(sql=sql, rows=[], row_count=0, execution_time_ms=0, error=str(exc))
        start = time.time()
        try:
            if "s3://" in safe_sql.lower() or "delta_scan" in safe_sql.lower():
                if not self._minio_available():
                    return SQLResult(
                        sql=safe_sql,
                        rows=[],
                        row_count=0,
                        execution_time_ms=round((time.time() - start) * 1000, 2),
                        error=(
                            f"MinIO is not reachable at {self.settings.minio_endpoint}. "
                            "Start MinIO and run Gold before executing lakehouse SQL."
                        ),
                    )
                self.configure_minio()
            df = self.connect().execute(safe_sql).df()
            if len(df) > self.max_rows:
                df = df.head(self.max_rows)
            elapsed_ms = round((time.time() - start) * 1000, 2)
            return SQLResult(
                sql=safe_sql,
                rows=df.to_dict(orient="records"),
                row_count=len(df),
                execution_time_ms=elapsed_ms,
            )
        except Exception as exc:
            return SQLResult(sql=safe_sql, rows=[], row_count=0, execution_time_ms=0, error=str(exc))

    def describe_delta_path(self, path: str) -> dict[str, Any]:
        """Return schema for a Delta path using DuckDB without returning table rows."""
        start = time.time()
        try:
            if path.startswith("s3://"):
                if not self._minio_available():
                    return {
                        "path": path,
                        "columns": [],
                        "error": f"MinIO is not reachable at {self.settings.minio_endpoint}.",
                        "execution_time_ms": round((time.time() - start) * 1000, 2),
                    }
                self.configure_minio()
            rows = self.connect().execute(f"DESCRIBE SELECT * FROM delta_scan('{path}')").fetchall()
            columns = [{"name": row[0], "type": row[1]} for row in rows]
            return {
                "path": path,
                "columns": columns,
                "error": "",
                "execution_time_ms": round((time.time() - start) * 1000, 2),
            }
        except Exception as exc:
            return {
                "path": path,
                "columns": [],
                "error": str(exc),
                "execution_time_ms": round((time.time() - start) * 1000, 2),
            }

    def list_default_lakehouse_tables(self) -> dict[str, dict[str, str]]:
        return {
            "gold": self.default_gold_table_paths(),
            "silver": self.default_silver_table_paths(),
        }

    def default_gold_table_paths(self) -> dict[str, str]:
        bucket = self.settings.minio_bucket_gold
        return {
            "mart_airport_performance": f"s3://{bucket}/mart_airport_performance",
            "mart_daily_operations": f"s3://{bucket}/mart_daily_operations",
            "mart_route_ranking": f"s3://{bucket}/mart_route_ranking",
            "mart_aircraft_activity": f"s3://{bucket}/mart_aircraft_activity",
            "mart_hourly_patterns": f"s3://{bucket}/mart_hourly_patterns",
        }

    def default_silver_table_paths(self) -> dict[str, str]:
        bucket = self.settings.minio_bucket_silver
        return {
            "state_vectors": f"s3://{bucket}/state_vectors",
            "flights": f"s3://{bucket}/flights",
            "airport_traffic": f"s3://{bucket}/airport_traffic",
            "aircraft_scd2": f"s3://{bucket}/aircraft_scd2",
            "daily_airport_summary": f"s3://{bucket}/daily_airport_summary",
            "flight_routes": f"s3://{bucket}/flight_routes",
        }

    def _minio_available(self) -> bool:
        health_url = self.settings.minio_endpoint.rstrip("/") + "/minio/health/live"
        try:
            with urlopen(health_url, timeout=1) as response:
                return 200 <= response.status < 500
        except (URLError, TimeoutError, OSError):
            return False
        except Exception:
            return False

    def schema_summary_for_registered_tables(self) -> dict[str, list[str]]:
        con = self.connect()
        tables = con.execute("SHOW TABLES").fetchall()
        summary = {}
        for (table_name,) in tables:
            try:
                rows = con.execute(f"DESCRIBE SELECT * FROM {table_name}").fetchall()
                summary[table_name] = [row[0] for row in rows]
            except Exception:
                summary[table_name] = []
        return summary
