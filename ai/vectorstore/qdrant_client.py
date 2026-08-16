"""Qdrant client wrapper with an in-memory fallback for local tests."""

from __future__ import annotations

import math
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from ai.vectorstore.collection_schema import CollectionSpec


@dataclass
class VectorRecord:
    id: str
    vector: list[float]
    payload: dict[str, Any]


class InMemoryVectorStore:
    """Tiny vector store used for tests and when Qdrant is unavailable."""

    def __init__(self) -> None:
        self.collections: dict[str, list[VectorRecord]] = {}

    def ensure_collection(self, spec: CollectionSpec) -> None:
        self.collections.setdefault(spec.name, [])

    def upsert(self, collection: str, points: Iterable[VectorRecord]) -> int:
        bucket = self.collections.setdefault(collection, [])
        by_id = {point.id: point for point in bucket}
        for point in points:
            by_id[point.id] = point
        self.collections[collection] = list(by_id.values())
        return len(self.collections[collection])

    def search(
        self,
        collection: str,
        query_vector: list[float],
        limit: int = 5,
        filters: Optional[dict[str, Any]] = None,
    ) -> list[dict[str, Any]]:
        rows = []
        for point in self.collections.get(collection, []):
            if filters and any(point.payload.get(k) != v for k, v in filters.items()):
                continue
            score = _cosine(query_vector, point.vector)
            rows.append({"id": point.id, "score": score, "payload": point.payload})
        return sorted(rows, key=lambda row: row["score"], reverse=True)[:limit]


def _cosine(a: list[float], b: list[float]) -> float:
    denom = (math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b))) or 1.0
    return sum(x * y for x, y in zip(a, b)) / denom


class QdrantVectorClient:
    """Minimal Qdrant adapter; falls back to in-memory when requested."""

    def __init__(
        self,
        url: str,
        api_key: str | None = None,
        *,
        prefer_memory: bool = False,
        vector_mode: str | None = None,
    ):
        self.url = url
        self.api_key = api_key
        self._memory = InMemoryVectorStore()
        self._cache_dir = Path(".ai_vector_cache")
        self.vector_mode = (vector_mode or "fallback").lower()
        self.fallback_reason = ""
        self._persist_memory = not prefer_memory
        self._client = None
        if prefer_memory or self.vector_mode == "fallback":
            self.fallback_reason = "local vector-cache fallback selected"
            return
        if not prefer_memory:
            try:
                from qdrant_client import QdrantClient

                self._client = QdrantClient(
                    url=url,
                    api_key=api_key,
                    timeout=2,
                    check_compatibility=False,
                )
                self._client.get_collections()
            except Exception as exc:
                if self.vector_mode == "required":
                    raise RuntimeError(
                        f"AI_VECTOR_MODE=required but Qdrant is unavailable at {url}: {exc}"
                    ) from exc
                self.fallback_reason = f"Qdrant unavailable; using local vector-cache fallback: {exc}"
                self._client = None

    @property
    def using_memory(self) -> bool:
        return self._client is None

    def ensure_collection(self, spec: CollectionSpec) -> None:
        if self._client is None:
            self._memory.ensure_collection(spec)
            self._load_memory_collection(spec.name)
            return
        from qdrant_client.http import models

        try:
            existing = {col.name for col in self._client.get_collections().collections}
            if spec.name not in existing:
                self._client.create_collection(
                    collection_name=spec.name,
                    vectors_config=models.VectorParams(
                        size=spec.vector_size,
                        distance=getattr(models.Distance, spec.distance.upper()),
                    ),
                )
        except Exception:
            if self.vector_mode == "required":
                raise
            self.fallback_reason = "Qdrant collection operation failed; using local vector-cache fallback"
            self._client = None
            self._memory.ensure_collection(spec)
            self._load_memory_collection(spec.name)

    def upsert(self, collection: str, vectors: list[list[float]], payloads: list[dict[str, Any]]) -> int:
        points = [
            VectorRecord(id=payload.get("id") or str(uuid.uuid5(uuid.NAMESPACE_URL, payload.get("hash", str(i)))),
                         vector=vector,
                         payload=payload)
            for i, (vector, payload) in enumerate(zip(vectors, payloads))
        ]
        if self._client is None:
            count = self._memory.upsert(collection, points)
            self._save_memory_collection(collection)
            return count
        from qdrant_client.http import models

        try:
            self._client.upsert(
                collection_name=collection,
                points=[
                    models.PointStruct(id=point.id, vector=point.vector, payload=point.payload)
                    for point in points
                ],
            )
            return len(points)
        except Exception:
            if self.vector_mode == "required":
                raise
            self.fallback_reason = "Qdrant upsert failed; using local vector-cache fallback"
            self._client = None
            count = self._memory.upsert(collection, points)
            self._save_memory_collection(collection)
            return count

    def search(
        self,
        collection: str,
        query_vector: list[float],
        limit: int = 5,
        filters: Optional[dict[str, Any]] = None,
    ) -> list[dict[str, Any]]:
        if self._client is None:
            self._load_memory_collection(collection)
            return self._memory.search(collection, query_vector, limit=limit, filters=filters)
        query_filter = None
        if filters:
            from qdrant_client.http import models

            query_filter = models.Filter(
                must=[
                    models.FieldCondition(key=key, match=models.MatchValue(value=value))
                    for key, value in filters.items()
                ]
            )
        try:
            hits = self._client.search(
                collection_name=collection,
                query_vector=query_vector,
                query_filter=query_filter,
                limit=limit,
            )
            return [{"id": str(hit.id), "score": hit.score, "payload": hit.payload or {}} for hit in hits]
        except Exception:
            if self.vector_mode == "required":
                raise
            self.fallback_reason = "Qdrant search failed; using local vector-cache fallback"
            self._client = None
            self._load_memory_collection(collection)
            return self._memory.search(collection, query_vector, limit=limit, filters=filters)

    def _cache_path(self, collection: str) -> Path:
        return self._cache_dir / f"{collection}.json"

    def _load_memory_collection(self, collection: str) -> None:
        path = self._cache_path(collection)
        if not self._persist_memory:
            return
        if not path.exists() or self._memory.collections.get(collection):
            return
        try:
            import json

            rows = json.loads(path.read_text(encoding="utf-8"))
            self._memory.collections[collection] = [
                VectorRecord(id=row["id"], vector=row["vector"], payload=row["payload"])
                for row in rows
            ]
        except Exception:
            self._memory.collections.setdefault(collection, [])

    def _save_memory_collection(self, collection: str) -> None:
        if not self._persist_memory:
            return
        try:
            import json

            self._cache_dir.mkdir(exist_ok=True)
            rows = [
                {"id": point.id, "vector": point.vector, "payload": point.payload}
                for point in self._memory.collections.get(collection, [])
            ]
            self._cache_path(collection).write_text(json.dumps(rows), encoding="utf-8")
        except Exception:
            pass
