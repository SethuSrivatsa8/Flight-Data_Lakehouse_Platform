"""Lightweight contextual compression utilities."""

from __future__ import annotations

from ai.vectorstore.retriever import RetrievedDocument


def compress_documents(documents: list[RetrievedDocument], *, max_chars: int = 1600) -> list[RetrievedDocument]:
    compressed = []
    for doc in documents:
        text = doc.text
        if len(text) > max_chars:
            text = text[:max_chars].rsplit(" ", 1)[0] + " ..."
        compressed.append(RetrievedDocument(text=text, score=doc.score, metadata=doc.metadata))
    return compressed
