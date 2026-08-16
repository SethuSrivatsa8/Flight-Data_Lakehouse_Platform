"""Repository document loader for RAG indexing."""

from __future__ import annotations

from pathlib import Path
from typing import Iterable, List

from ai.rag.chunking import infer_layer, infer_object_type


DEFAULT_INDEX_PATTERNS = [
    "README.md",
    "PROJECT_AI_EXTENSION_PLAN.md",
    "docs/*.md",
    "docs/*.svg",
    "bronze/*.py",
    "silver/*.py",
    "gold/*.py",
    "*.txt",
    "*.json",
    ".env.example",
]


def load_repository_documents(root: str | Path, patterns: Iterable[str] = DEFAULT_INDEX_PATTERNS) -> List[dict]:
    root_path = Path(root)
    docs: list[dict] = []
    seen: set[Path] = set()
    for pattern in patterns:
        for path in root_path.glob(pattern):
            if not path.is_file() or path in seen:
                continue
            seen.add(path)
            try:
                text = path.read_text(encoding="utf-8", errors="ignore")
            except Exception:
                continue
            rel = str(path.relative_to(root_path)).replace("\\", "/")
            docs.append(
                {
                    "text": text,
                    "source_file": rel,
                    "layer": infer_layer(rel),
                    "object_type": infer_object_type(rel),
                }
            )
    return docs
