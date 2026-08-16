"""RAG answer checks."""

from __future__ import annotations


def evaluate_rag_answer(answer: dict) -> dict:
    citations = answer.get("citations", [])
    confidence = answer.get("confidence")
    text = answer.get("answer") or answer.get("final_answer") or ""
    return {
        "has_citations": bool(citations),
        "has_confidence": confidence in {"high", "medium", "low"},
        "non_empty_answer": bool(str(text).strip()),
    }
