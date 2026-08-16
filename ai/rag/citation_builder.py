"""Citation helpers that never invent sources."""

from __future__ import annotations

from ai.vectorstore.retriever import RetrievedDocument


def build_citations(documents: list[RetrievedDocument]) -> list[dict]:
    citations = []
    for doc in documents:
        source = doc.metadata.get("source_file")
        if not source:
            continue
        citations.append(
            {
                "source_file": source,
                "layer": doc.metadata.get("layer", "unknown"),
                "object_type": doc.metadata.get("object_type", "unknown"),
                "chunk_index": doc.metadata.get("chunk_index"),
                "score": round(doc.score, 4),
            }
        )
    return citations
