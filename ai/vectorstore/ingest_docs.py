"""Index repository documents into the docs vector collection."""

from __future__ import annotations

from pathlib import Path

from ai.config.ai_settings import get_ai_settings
from ai.config.model_providers import create_embedding_model
from ai.rag.chunking import chunk_documents
from ai.rag.document_loader import load_repository_documents
from ai.vectorstore.collection_schema import CollectionSpec
from ai.vectorstore.qdrant_client import QdrantVectorClient


def index_documents(root: str | Path = ".", *, prefer_memory: bool = False) -> int:
    settings = get_ai_settings()
    docs = load_repository_documents(root)
    chunks = chunk_documents(docs)
    if not chunks:
        return 0
    embedder = create_embedding_model(settings)
    vectors = embedder.embed_documents([chunk["text"] for chunk in chunks])
    client = QdrantVectorClient(
        settings.qdrant_url,
        settings.qdrant_api_key,
        prefer_memory=prefer_memory,
        vector_mode=settings.ai_vector_mode,
    )
    spec = CollectionSpec(settings.ai_vector_collection_docs, vector_size=len(vectors[0]))
    client.ensure_collection(spec)
    return client.upsert(settings.ai_vector_collection_docs, vectors, chunks)
