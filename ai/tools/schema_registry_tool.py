"""Schema catalog generation from existing lakehouse config modules."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Any


GOLD_MART_DESCRIPTIONS = {
    "mart_airport_performance": "All-time airport KPIs: movements, arrivals, departures, active days, route coverage, busiest day/hour.",
    "mart_daily_operations": "Network-wide daily operations trends, day-over-day movement changes, most active airport, unique aircraft/routes.",
    "mart_route_ranking": "Top route leaderboard with flight counts, duration stats, rank, and route identity.",
    "mart_aircraft_activity": "Per-aircraft lifetime activity, common airports, identity history from SCD2, total flight hours.",
    "mart_hourly_patterns": "Airport-by-hour traffic profile for movement heatmaps and peak hour analysis.",
}


def _load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        return None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def build_schema_catalog(root: str | Path = ".") -> dict[str, Any]:
    root_path = Path(root)
    catalog: dict[str, Any] = {"silver": {}, "gold": {}, "dq_rules": {}, "gold_marts": GOLD_MART_DESCRIPTIONS}
    silver_cfg = root_path / "silver" / "silver_config.py"
    if silver_cfg.exists():
        module = _load_module(silver_cfg, "ai_silver_config_catalog")
        if module is not None:
            catalog["silver"]["schemas"] = getattr(module, "build_silver_config")()["schemas"]
            catalog["silver"]["dedup_keys"] = getattr(module, "DEDUP_KEYS", {})
            catalog["dq_rules"] = {
                "state_vectors": getattr(module, "STATE_VECTOR_NULL_RULES", {}),
                "flights": getattr(module, "FLIGHT_NULL_RULES", {}),
            }
            catalog["silver"]["paths"] = getattr(module, "build_silver_config")()["silver"]
    gold_cfg = root_path / "gold" / "gold_config.py"
    if gold_cfg.exists():
        module = _load_module(gold_cfg, "ai_gold_config_catalog")
        if module is not None:
            catalog["gold"]["paths"] = getattr(module, "build_gold_config")()["gold"]
            catalog["gold"]["sources"] = getattr(module, "build_gold_config")()["silver"]
    return catalog
