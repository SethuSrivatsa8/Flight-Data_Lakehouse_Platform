"""Recursive text chunking with metadata preservation."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List


def infer_layer(path: str) -> str:
    lowered = path.replace("\\", "/").lower()
    for layer in ("bronze", "silver", "gold", "ai", "docs"):
        if f"/{layer}/" in f"/{lowered}" or lowered.startswith(f"{layer}/"):
            return layer
    if "audit" in lowered or lowered.endswith(".jsonl"):
        return "audit"
    return "unknown"


def infer_object_type(path: str) -> str:
    suffix = path.lower().split(".")[-1]
    if suffix == "py":
        return "code"
    if suffix in {"md", "svg", "txt"}:
        return "doc"
    if suffix in {"json", "yaml", "yml"}:
        return "schema"
    if suffix == "jsonl":
        return "audit"
    return "doc"


def chunk_text(
    text: str,
    metadata: Dict[str, Any],
    *,
    chunk_size: int = 1200,
    overlap: int = 160,
) -> List[dict[str, Any]]:
    """Split text into overlapping chunks while retaining source metadata."""
    if not text:
        return []
    try:
        return _chunk_text_with_langchain(text, metadata, chunk_size=chunk_size, overlap=overlap)
    except Exception:
        pass
    chunks = []
    start = 0
    index = 0
    while start < len(text):
        end = min(start + chunk_size, len(text))
        if end < len(text):
            boundary = max(text.rfind("\n", start, end), text.rfind(" ", start, end))
            if boundary > start + 200:
                end = boundary
        content = text[start:end].strip()
        if content:
            source = metadata.get("source_file", "unknown")
            digest = hashlib.sha256(f"{source}:{index}:{content}".encode("utf-8")).hexdigest()
            payload = {
                **metadata,
                "chunk_index": index,
                "text": content,
                "hash": digest,
                "id": digest[:32],
                "indexed_at": datetime.now(timezone.utc).isoformat(),
            }
            chunks.append(payload)
            index += 1
        if end >= len(text):
            break
        start = max(0, end - overlap)
    return chunks


def _chunk_text_with_langchain(
    text: str,
    metadata: Dict[str, Any],
    *,
    chunk_size: int,
    overlap: int,
) -> List[dict[str, Any]]:
    """Use LangChain's text splitter when available; fallback caller handles misses."""
    from langchain_text_splitters import RecursiveCharacterTextSplitter

    splitter = RecursiveCharacterTextSplitter(
        chunk_size=chunk_size,
        chunk_overlap=overlap,
        separators=["\n\n", "\n", " ", ""],
    )
    source = metadata.get("source_file", "unknown")
    chunks = []
    for index, content in enumerate(splitter.split_text(text)):
        content = content.strip()
        if not content:
            continue
        digest = hashlib.sha256(f"{source}:{index}:{content}".encode("utf-8")).hexdigest()
        chunks.append(
            {
                **metadata,
                "chunk_index": index,
                "text": content,
                "hash": digest,
                "id": digest[:32],
                "indexed_at": datetime.now(timezone.utc).isoformat(),
                "chunker": "langchain_recursive",
            }
        )
    return chunks


def chunk_documents(documents: Iterable[dict[str, Any]]) -> List[dict[str, Any]]:
    chunks: list[dict[str, Any]] = []
    for doc in documents:
        metadata = {key: value for key, value in doc.items() if key != "text"}
        chunks.extend(chunk_text(doc.get("text", ""), metadata))
    return chunks
