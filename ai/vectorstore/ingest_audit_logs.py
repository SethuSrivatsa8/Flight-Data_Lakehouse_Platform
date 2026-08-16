"""Index operational audit logs into vector memory."""

from __future__ import annotations

import json
from pathlib import Path

from ai.config.ai_settings import get_ai_settings
from ai.config.model_providers import create_embedding_model
from ai.rag.chunking import chunk_text
from ai.tools.audit_log_tool import AuditLogTool
from ai.vectorstore.collection_schema import CollectionSpec
from ai.vectorstore.qdrant_client import QdrantVectorClient


def index_audit_logs(root: str | Path = ".", *, prefer_memory: bool = False) -> int:
    settings = get_ai_settings()
    summary = AuditLogTool(root).summarize_local_logs()
    text = json.dumps(summary, indent=2, default=str)
    chunks = chunk_text(
        text,
        {"source_file": "generated:audit_summary", "layer": "audit", "object_type": "audit"},
    )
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
    spec = CollectionSpec(settings.ai_vector_collection_ops, vector_size=len(vectors[0]))
    client.ensure_collection(spec)
    return client.upsert(settings.ai_vector_collection_ops, vectors, chunks)
