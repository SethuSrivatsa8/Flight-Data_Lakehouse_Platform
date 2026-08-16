"""Retrieval helpers over Qdrant or in-memory vector stores."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from ai.config.ai_settings import get_ai_settings
from ai.config.model_providers import EmbeddingModel, create_embedding_model
from ai.vectorstore.qdrant_client import QdrantVectorClient


@dataclass
class RetrievedDocument:
    text: str
    score: float
    metadata: dict[str, Any]


class AviationRetriever:
    def __init__(
        self,
        collection: str | None = None,
        *,
        client: QdrantVectorClient | None = None,
        embedder: EmbeddingModel | None = None,
    ) -> None:
        settings = get_ai_settings()
        self.collection = collection or settings.ai_vector_collection_docs
        self.client = client or QdrantVectorClient(
            settings.qdrant_url,
            settings.qdrant_api_key,
            vector_mode=settings.ai_vector_mode,
        )
        self.embedder = embedder or create_embedding_model(settings)

    def retrieve(
        self,
        query: str,
        *,
        limit: int = 5,
        filters: Optional[dict[str, Any]] = None,
    ) -> list[RetrievedDocument]:
        hits = self.client.search(self.collection, self.embedder.embed_query(query), limit=limit, filters=filters)
        return [
            RetrievedDocument(
                text=str(hit["payload"].get("text", "")),
                score=float(hit.get("score", 0.0)),
                metadata={k: v for k, v in hit["payload"].items() if k != "text"},
            )
            for hit in hits
        ]
