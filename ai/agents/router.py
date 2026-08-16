"""Intent router for aviation lakehouse questions."""

from __future__ import annotations


INTENTS = {
    "architecture_explanation",
    "aviation_domain_question",
    "sql_analytics_question",
    "data_quality_question",
    "pipeline_failure_question",
    "anomaly_investigation",
    "backfill_planning",
    "executive_summary",
    "mixed_complex_question",
}


class AgentRouter:
    def classify(self, query: str) -> str:
        q = query.lower()
        if _hits(q, ["anomaly", "unusual", "spike", "drop", "outlier"]) > 0:
            return "anomaly_investigation"
        if _hits(q, ["backfill", "rerun", "historical", "missing date", "date range"]) > 0:
            return "backfill_planning"
        if _hits(q, ["fail", "failed", "failure", "run fail", "pipeline run fail", "_complete", "sentinel", "completion"]) > 0:
            if _hits(q, ["reject", "dq", "quality"]) > 0:
                return "mixed_complex_question"
            return "pipeline_failure_question"
        if _hits(q, ["oauth", "token", "opensky", "icao24", "callsign"]) > 0 and _hits(q, ["highest", "top", "busiest", "compare", "count"]) == 0:
            return "aviation_domain_question"
        if _hits(q, ["scd", "architecture", "bronze", "silver", "gold", "run", "flow", "delta", "mart_", "business question"]) > 0:
            if _hits(q, ["reject", "dq", "quality"]) > 0:
                return "mixed_complex_question"
            return "architecture_explanation"
        scores = {
            "executive_summary": _hits(q, ["executive", "management summary", "leadership", "briefing"]),
            "backfill_planning": _hits(q, ["backfill", "rerun", "historical", "missing date", "date range"]),
            "anomaly_investigation": _hits(q, ["anomaly", "unusual", "spike", "drop", "outlier", "change"]),
            "pipeline_failure_question": _hits(q, ["fail", "failed", "failure", "audit", "_complete", "sentinel", "minio", "pipeline broke"]),
            "data_quality_question": _hits(q, ["reject", "null", "dq", "quality", "schema drift", "invalid"]),
            "sql_analytics_question": _hits(q, ["highest", "top", "busiest", "compare", "count", "average", "route", "airport", "aircraft", "hourly", "country", "countries", "visits", "visited"]),
            "architecture_explanation": _hits(q, ["architecture", "bronze", "silver", "gold", "run", "flow", "delta", "opensky"]),
        }
        positive = [intent for intent, score in scores.items() if score > 0]
        if len(positive) > 1 and {"sql_analytics_question", "data_quality_question", "pipeline_failure_question"} & set(positive):
            return "mixed_complex_question"
        if positive:
            return max(scores, key=scores.get)
        return "aviation_domain_question"


def _hits(text: str, words: list[str]) -> int:
    return sum(1 for word in words if word in text)
