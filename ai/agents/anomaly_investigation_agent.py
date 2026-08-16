"""Anomaly investigation agent."""

from __future__ import annotations

from ai.agents.state import AgentState
from ai.config.ai_settings import get_ai_settings
from ai.tools.duckdb_sql_tool import DuckDBSQLTool
from ai.tools.anomaly_detection_tool import AnomalyDetectionTool


class AnomalyInvestigationAgent:
    name = "anomaly_investigation_agent"

    def __init__(self, tool: AnomalyDetectionTool | None = None, sql_tool: DuckDBSQLTool | None = None):
        self.tool = tool or AnomalyDetectionTool()
        self.sql_tool = sql_tool or DuckDBSQLTool()

    def run(self, state: AgentState) -> AgentState:
        settings = get_ai_settings()
        rows = state.sql_result.get("rows", [])
        source = "upstream_sql_result"
        sql_error = ""
        if not rows:
            paths = self.sql_tool.default_gold_table_paths()
            sql = (
                "SELECT flight_date, total_movements, total_arrivals, total_departures, "
                "dod_movements_change_pct "
                f"FROM delta_scan('{paths['mart_daily_operations']}') "
                "ORDER BY flight_date"
            )
            result = self.sql_tool.execute(sql)
            state.generated_sql = result.sql
            state.sql_result = {
                "rows": result.rows,
                "row_count": result.row_count,
                "execution_time_ms": result.execution_time_ms,
                "error": result.error,
                "demo_mode": False,
            }
            rows = result.rows
            sql_error = result.error
            source = "gold_mart_daily_operations"
        if not rows and settings.ai_demo_fallback:
            rows = _demo_daily_rows()
            state.sql_result = {
                "rows": rows,
                "row_count": len(rows),
                "execution_time_ms": 0,
                "error": sql_error,
                "demo_mode": True,
            }
            source = "demo_daily_operations"
        elif not rows:
            state.final_answer = (
                "I could not run anomaly detection because production Gold daily operations are unavailable "
                "and AI_DEMO_FALLBACK=false. Start MinIO/build Gold or set AI_DEMO_FALLBACK=true for local demo rows.\n\n"
                f"Gold query error: {sql_error or 'no rows returned'}"
            )
            state.confidence = "low"
            state.errors.append(sql_error or "Gold daily operations unavailable and demo fallback disabled.")
            state.add_trace(self.name, source="gold_mart_daily_operations", anomalies=0, sql_error=sql_error, demo_fallback=False)
            return state

        anomalies = self.tool.detect_day_over_day_change(rows, pct_threshold=20.0)
        anomalies.extend(self.tool.detect_rolling_zscore(rows, entity_col="entity", threshold=1.8, window=4))
        anomalies = _dedupe_anomalies(anomalies)
        state.anomaly_findings = anomalies
        if anomalies:
            strongest = anomalies[0]
            state.final_answer = (
                f"I found {len(anomalies)} potential activity anomaly/anomalies from {source}. "
                f"The strongest signal is {strongest.get('severity', 'unknown')} severity on "
                f"{strongest.get('timestamp')} for {strongest.get('metric')} "
                f"({strongest.get('explanation')}).\n\n"
                "Recommended validation: compare the same date in Bronze audit counts, Silver reject counts, "
                "and Gold daily operations before calling it a real traffic event."
            )
            state.confidence = "medium" if source != "demo_daily_operations" else "low"
        else:
            state.final_answer = (
                f"I checked {len(rows)} daily operation row(s) from {source} and did not find a movement change "
                "above the configured anomaly thresholds. Continue with airport-level and route-level checks if "
                "you suspect a localized issue."
            )
            state.confidence = "medium" if source != "demo_daily_operations" else "low"
        state.add_trace(self.name, source=source, anomalies=len(anomalies), sql_error=sql_error)
        return state


def _demo_daily_rows() -> list[dict]:
    return [
        {"entity": "network", "flight_date": "2026-05-01", "total_movements": 4200, "total_arrivals": 2100, "total_departures": 2100},
        {"entity": "network", "flight_date": "2026-05-02", "total_movements": 4350, "total_arrivals": 2175, "total_departures": 2175},
        {"entity": "network", "flight_date": "2026-05-03", "total_movements": 3180, "total_arrivals": 1588, "total_departures": 1592},
        {"entity": "network", "flight_date": "2026-05-04", "total_movements": 4520, "total_arrivals": 2261, "total_departures": 2259},
        {"entity": "network", "flight_date": "2026-05-05", "total_movements": 4610, "total_arrivals": 2305, "total_departures": 2305},
    ]


def _dedupe_anomalies(anomalies: list[dict]) -> list[dict]:
    seen = set()
    output = []
    for item in sorted(anomalies, key=lambda row: (row.get("severity") != "high", -abs(float(row.get("score", 0))))):
        key = (item.get("entity"), item.get("metric"), item.get("timestamp"), item.get("method"))
        if key not in seen:
            seen.add(key)
            output.append(item)
    return output
