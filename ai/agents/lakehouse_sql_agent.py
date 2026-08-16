"""Lakehouse SQL analytics agent."""

from __future__ import annotations

from ai.agents.state import AgentState
from ai.config.ai_settings import get_ai_settings
from ai.tools.duckdb_sql_tool import DuckDBSQLTool


class LakehouseSQLAgent:
    name = "lakehouse_sql_agent"

    def __init__(self, sql_tool: DuckDBSQLTool | None = None):
        self.sql_tool = sql_tool or DuckDBSQLTool()

    def draft_sql(self, query: str, schemas: dict | None = None) -> str:
        q = query.lower()
        paths = self.sql_tool.default_gold_table_paths()
        silver_paths = self.sql_tool.default_silver_table_paths()
        airport_order = "ASC" if self._asks_for_lowest(q) else "DESC"
        if "country" in q or "countries" in q:
            order = "ASC" if self._asks_for_lowest(q) else "DESC"
            return (
                "SELECT origin_country, "
                "COUNT(*) AS observation_count, "
                "COUNT(DISTINCT icao24) AS unique_aircraft, "
                "COUNT(DISTINCT flight_date) AS active_days, "
                "MAX(snapshot_ts) AS latest_snapshot "
                f"FROM delta_scan('{silver_paths['state_vectors']}') "
                "WHERE origin_country IS NOT NULL AND LENGTH(TRIM(origin_country)) > 0 "
                "GROUP BY origin_country "
                f"ORDER BY observation_count {order}"
            )
        if "hour" in q:
            order = "ASC" if self._asks_for_lowest(q) else "DESC"
            return f"SELECT airport, hour_utc, avg_movements, avg_arrivals, avg_departures FROM delta_scan('{paths['mart_hourly_patterns']}') ORDER BY avg_movements {order}"
        if "route" in q:
            order = "ASC" if self._asks_for_lowest(q) else "DESC"
            return f"SELECT route, departure_airport, arrival_airport, flight_count, route_rank FROM delta_scan('{paths['mart_route_ranking']}') ORDER BY flight_count {order}"
        if "aircraft" in q:
            order = "ASC" if self._asks_for_lowest(q) else "DESC"
            return f"SELECT icao24, current_callsign, total_flights, total_flight_hours FROM delta_scan('{paths['mart_aircraft_activity']}') ORDER BY total_flights {order}"
        if "daily" in q or "drop" in q or "trend" in q:
            return f"SELECT flight_date, total_movements, total_arrivals, total_departures, dod_movements_change_pct FROM delta_scan('{paths['mart_daily_operations']}') ORDER BY flight_date DESC"
        return f"SELECT airport, total_movements, total_arrivals, total_departures, airport_rank FROM delta_scan('{paths['mart_airport_performance']}') ORDER BY total_movements {airport_order}"

    def draft_demo_sql(self, query: str) -> str:
        q = query.lower()
        if "country" in q or "countries" in q:
            order = "ASC" if self._asks_for_lowest(q) else "DESC"
            return f"SELECT origin_country, observation_count, unique_aircraft, active_days, latest_snapshot FROM demo_country_activity ORDER BY observation_count {order}"
        if self._asks_for_lowest(q) and "airport" in q:
            return "SELECT airport, total_movements, total_arrivals, total_departures, airport_rank FROM demo_airport_performance ORDER BY total_movements ASC"
        if "hour" in q:
            return "SELECT airport, hour_utc, avg_movements, avg_arrivals, avg_departures FROM demo_hourly_patterns ORDER BY avg_movements DESC"
        if "route" in q:
            return "SELECT route, departure_airport, arrival_airport, flight_count, route_rank FROM demo_route_ranking ORDER BY flight_count DESC"
        if "aircraft" in q:
            return "SELECT icao24, current_callsign, total_flights, total_flight_hours FROM demo_aircraft_activity ORDER BY total_flights DESC"
        if "daily" in q or "drop" in q or "trend" in q:
            return "SELECT flight_date, total_movements, total_arrivals, total_departures, dod_movements_change_pct FROM demo_daily_operations ORDER BY flight_date DESC"
        return "SELECT airport, total_movements, total_arrivals, total_departures, airport_rank FROM demo_airport_performance ORDER BY total_movements DESC"

    def run(self, state: AgentState) -> AgentState:
        settings = get_ai_settings()
        schema_context = self.inspect_relevant_schemas(state.user_query)
        if schema_context:
            state.table_schemas = {**state.table_schemas, "sql_agent_runtime": schema_context}
        sql = state.generated_sql or self.draft_sql(state.user_query, schema_context)
        result = self.sql_tool.execute(sql)
        repaired = False
        demo_used = False
        production_error = result.error
        if result.error and not self._is_lakehouse_unavailable(result.error):
            repaired_sql = self.repair_once(state.user_query, sql, result.error, schema_context)
            if repaired_sql and repaired_sql != sql:
                repaired = True
                result = self.sql_tool.execute(repaired_sql)
        if result.error and self._is_lakehouse_unavailable(result.error) and settings.ai_demo_fallback:
            demo_tool = DuckDBSQLTool(max_rows=self.sql_tool.max_rows)
            self._register_demo_tables(demo_tool)
            demo_sql = self.draft_demo_sql(state.user_query)
            result = demo_tool.execute(demo_sql)
            demo_used = True
        state.generated_sql = result.sql
        state.sql_result = {
            "rows": result.rows,
            "row_count": result.row_count,
            "execution_time_ms": result.execution_time_ms,
            "error": result.error,
            "demo_mode": demo_used,
            "production_error": production_error if demo_used else "",
            "repaired": repaired,
        }
        if result.error:
            state.errors.append(result.error)
            state.final_answer = f"I could not safely execute the analytics query: {result.error}\nSQL attempted:\n{result.sql}"
            state.confidence = "low"
        else:
            prefix = ""
            if demo_used:
                prefix = (
                    "Demo mode: production MinIO/Gold Delta tables are not reachable, "
                    "so I used built-in sample Gold mart rows to test SQL-agent behavior. "
                    "This is not production lakehouse data.\n\n"
                )
            interpretation = self._interpret_result(state.user_query, result.rows, demo_used)
            state.final_answer = (
                prefix +
                f"Query returned {result.row_count} row(s) in {result.execution_time_ms} ms.\n\n"
                f"{interpretation}\n\n"
                "The result table shows the ranked entities. SQL is available in technical details."
            )
            state.confidence = "medium" if demo_used else ("medium" if result.row_count else "low")
        if result.rows and "origin_country" in result.rows[0]:
            state.citations.append(
                {
                    "source_file": "silver/silver_transform.py",
                    "layer": "silver",
                    "object_type": "table",
                    "table_name": "state_vectors",
                    "fields": ["origin_country", "icao24", "flight_date", "snapshot_ts"],
                    "note": "Country analytics are derived from OpenSky state vector origin_country observations.",
                }
            )
        state.add_trace(
            self.name,
            sql=result.sql,
            row_count=result.row_count,
            error=result.error,
            demo_mode=demo_used,
            repaired=repaired,
            schema_tables=list(schema_context.keys()) if schema_context else [],
        )
        return state

    def inspect_relevant_schemas(self, query: str) -> dict[str, dict]:
        q = query.lower()
        paths = self.sql_tool.default_gold_table_paths()
        silver_paths = self.sql_tool.default_silver_table_paths()
        candidates: dict[str, str] = {}
        if "country" in q or "countries" in q:
            candidates["silver.state_vectors"] = silver_paths["state_vectors"]
        elif "hour" in q:
            candidates["gold.mart_hourly_patterns"] = paths["mart_hourly_patterns"]
        elif "route" in q:
            candidates["gold.mart_route_ranking"] = paths["mart_route_ranking"]
        elif "aircraft" in q:
            candidates["gold.mart_aircraft_activity"] = paths["mart_aircraft_activity"]
        elif "daily" in q or "drop" in q or "trend" in q:
            candidates["gold.mart_daily_operations"] = paths["mart_daily_operations"]
        else:
            candidates["gold.mart_airport_performance"] = paths["mart_airport_performance"]
        return {name: self.sql_tool.describe_delta_path(path) for name, path in candidates.items()}

    def repair_once(self, query: str, sql: str, error: str, schemas: dict | None) -> str:
        """Single deterministic repair for common schema mismatches."""
        lowered_error = error.lower()
        if "latest_snapshot" in sql and ("not found" in lowered_error or "binder" in lowered_error):
            return sql.replace(", MAX(snapshot_ts) AS latest_snapshot", "")
        return sql

    def _asks_for_lowest(self, query: str) -> bool:
        return any(word in query for word in ["lowest", "least", "bottom", "smallest", "fewest", "minimum", "min "])

    def _interpret_result(self, query: str, rows: list[dict], demo_used: bool) -> str:
        if not rows:
            return "No rows matched the analytics query."
        first = rows[0]
        mode = "lowest" if self._asks_for_lowest(query.lower()) else "highest"
        if "origin_country" in first and "observation_count" in first:
            return (
                "I interpreted this as country-level observed aircraft activity from Silver state vectors. "
                "This is based on OpenSky `origin_country`, so it measures aircraft origin-country observations "
                "and unique aircraft seen in the lakehouse, not passenger visits or destination-country tourism.\n\n"
                f"The {mode} observed country is {first['origin_country']} with "
                f"{first['observation_count']} state-vector observations across "
                f"{first.get('unique_aircraft', 'unknown')} unique aircraft."
            )
        if "airport" in first and "total_movements" in first:
            return (
                f"The {mode}-activity airport in this result is {first['airport']} "
                f"with {first['total_movements']} total movements."
            )
        if "route" in first and "flight_count" in first:
            return f"The {mode}-volume route in this result is {first['route']} with {first['flight_count']} flights."
        if "icao24" in first and "total_flights" in first:
            return f"The {mode}-activity aircraft in this result is {first['icao24']} with {first['total_flights']} flights."
        if demo_used:
            return "This result is from built-in demo rows because production lakehouse tables were unavailable."
        return "The query completed successfully against the available lakehouse data."

    def _is_lakehouse_unavailable(self, error: str) -> bool:
        lowered = error.lower()
        return any(
            marker in lowered
            for marker in [
                "minio is not reachable",
                "deltakernel objectstoreerror",
                "failed to connect",
                "no files found",
                "could not connect",
                "http://169.254.169.254",
            ]
        )

    def _register_demo_tables(self, tool: DuckDBSQLTool) -> None:
        tool.register_rows(
            "demo_country_activity",
            [
                {"origin_country": "United Kingdom", "observation_count": 10758, "unique_aircraft": 2663, "active_days": 27, "latest_snapshot": "2026-05-09"},
                {"origin_country": "Germany", "observation_count": 7520, "unique_aircraft": 2279, "active_days": 27, "latest_snapshot": "2026-05-09"},
                {"origin_country": "Ireland", "observation_count": 6177, "unique_aircraft": 641, "active_days": 26, "latest_snapshot": "2026-05-09"},
            ],
        )
        tool.register_rows(
            "demo_airport_performance",
            [
                {"airport": "EGLL", "total_movements": 1320, "total_arrivals": 660, "total_departures": 660, "airport_rank": 1},
                {"airport": "EDDF", "total_movements": 1110, "total_arrivals": 552, "total_departures": 558, "airport_rank": 2},
                {"airport": "EHAM", "total_movements": 1085, "total_arrivals": 540, "total_departures": 545, "airport_rank": 3},
                {"airport": "LFPG", "total_movements": 970, "total_arrivals": 486, "total_departures": 484, "airport_rank": 4},
                {"airport": "EBBR", "total_movements": 430, "total_arrivals": 215, "total_departures": 215, "airport_rank": 5},
            ],
        )
        tool.register_rows(
            "demo_daily_operations",
            [
                {"flight_date": "2026-05-01", "total_movements": 4200, "total_arrivals": 2100, "total_departures": 2100, "dod_movements_change_pct": None},
                {"flight_date": "2026-05-02", "total_movements": 4350, "total_arrivals": 2175, "total_departures": 2175, "dod_movements_change_pct": 3.57},
                {"flight_date": "2026-05-03", "total_movements": 3100, "total_arrivals": 1550, "total_departures": 1550, "dod_movements_change_pct": -28.74},
            ],
        )
        tool.register_rows(
            "demo_route_ranking",
            [
                {"route": "EGLL-EDDF", "departure_airport": "EGLL", "arrival_airport": "EDDF", "flight_count": 140, "route_rank": 1},
                {"route": "EHAM-LFPG", "departure_airport": "EHAM", "arrival_airport": "LFPG", "flight_count": 128, "route_rank": 2},
            ],
        )
        tool.register_rows(
            "demo_aircraft_activity",
            [
                {"icao24": "3c4b26", "current_callsign": "DLH123", "total_flights": 32, "total_flight_hours": 71.5},
                {"icao24": "39856a", "current_callsign": "AFR456", "total_flights": 28, "total_flight_hours": 63.2},
            ],
        )
        tool.register_rows(
            "demo_hourly_patterns",
            [
                {"airport": "EGLL", "hour_utc": 7, "avg_movements": 84.2, "avg_arrivals": 43.1, "avg_departures": 41.1},
                {"airport": "EDDF", "hour_utc": 8, "avg_movements": 76.8, "avg_arrivals": 38.2, "avg_departures": 38.6},
            ],
        )
