"""Simple anomaly detection over Gold activity metrics."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class Anomaly:
    entity: str
    metric: str
    timestamp: str
    value: float
    severity: str
    explanation: str


class AnomalyDetectionTool:
    def detect_rolling_zscore(
        self,
        rows: list[dict[str, Any]],
        *,
        entity_col: str = "entity",
        time_col: str = "flight_date",
        metric_col: str = "total_movements",
        window: int = 7,
        threshold: float = 2.5,
    ) -> list[dict[str, Any]]:
        import pandas as pd

        df = pd.DataFrame(rows)
        if df.empty or metric_col not in df.columns:
            return []
        df = df.sort_values([entity_col, time_col] if entity_col in df.columns else [time_col])
        if entity_col not in df.columns:
            df[entity_col] = "network"
        anomalies: list[dict[str, Any]] = []
        for entity, group in df.groupby(entity_col):
            values = pd.to_numeric(group[metric_col], errors="coerce")
            mean = values.rolling(window=window, min_periods=max(2, window // 2)).mean()
            std = values.rolling(window=window, min_periods=max(2, window // 2)).std().replace(0, pd.NA)
            z = ((values - mean) / std).fillna(0)
            for idx, score in z.items():
                if abs(float(score)) >= threshold:
                    row = group.loc[idx]
                    severity = "high" if abs(float(score)) >= threshold + 1 else "medium"
                    direction = "spike" if score > 0 else "drop"
                    anomalies.append(
                        {
                            "entity": str(entity),
                            "metric": metric_col,
                            "timestamp": str(row.get(time_col, "")),
                            "value": float(row[metric_col]),
                            "severity": severity,
                            "method": "rolling_zscore",
                            "score": round(float(score), 3),
                            "explanation": f"{direction.title()} detected for {entity}: z-score {float(score):.2f}.",
                        }
                    )
        return anomalies

    def detect_day_over_day_change(
        self,
        rows: list[dict[str, Any]],
        *,
        metric_col: str = "total_movements",
        time_col: str = "flight_date",
        pct_threshold: float = 50.0,
    ) -> list[dict[str, Any]]:
        import pandas as pd

        df = pd.DataFrame(rows).sort_values(time_col)
        if df.empty or metric_col not in df.columns:
            return []
        values = pd.to_numeric(df[metric_col], errors="coerce")
        pct = values.pct_change() * 100.0
        output = []
        for idx, change in pct.items():
            if pd.notna(change) and abs(float(change)) >= pct_threshold:
                row = df.loc[idx]
                output.append(
                    {
                        "entity": "network",
                        "metric": metric_col,
                        "timestamp": str(row.get(time_col, "")),
                        "value": float(row[metric_col]),
                        "severity": "high" if abs(float(change)) >= pct_threshold * 2 else "medium",
                        "method": "day_over_day_percent_change",
                        "score": round(float(change), 2),
                        "explanation": f"Day-over-day change of {float(change):.1f}% exceeds threshold.",
                    }
                )
        return output
