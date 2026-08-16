"""Qdrant collection definitions for aviation intelligence."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class CollectionSpec:
    name: str
    vector_size: int = 384
    distance: str = "Cosine"
    description: str = ""


def default_collection_specs(
    docs: str = "aviation_docs",
    lakehouse: str = "aviation_lakehouse_metadata",
    ops: str = "aviation_operational_memory",
) -> list[CollectionSpec]:
    return [
        CollectionSpec(docs, description="README, docs, source code, runbooks, and config explanations"),
        CollectionSpec(lakehouse, description="Schemas, Delta table metadata, mart summaries, DQ rules"),
        CollectionSpec(ops, description="Audit summaries, failures, anomalies, backfill recommendations"),
    ]
