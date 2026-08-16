"""Backfill plan generation for Bronze -> Silver -> Gold recovery."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class BackfillPlan:
    date_from: str
    date_to: str
    commands: list[str]
    explanation: str


class BackfillPlannerTool:
    def plan(self, date_from: str, date_to: str, *, force_reprocess: bool = False) -> BackfillPlan:
        silver_force = " --force-reprocess" if force_reprocess else ""
        commands = [
            f"cd bronze && python backfill.py --from {date_from} --to {date_to}",
            f"cd silver && python silver_backfill.py --from {date_from} --to {date_to}{silver_force}",
            "cd gold && python gold_transform.py",
        ]
        explanation = (
            "Run Bronze first to land raw completed partitions, Silver second to validate and MERGE Delta tables, "
            "then Gold last because marts are full-refresh analytics derived from Silver."
        )
        return BackfillPlan(date_from=date_from, date_to=date_to, commands=commands, explanation=explanation)
