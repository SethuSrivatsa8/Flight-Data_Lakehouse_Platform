"""Simple grounded answer synthesis."""

from __future__ import annotations

from ai.config.model_providers import ChatModel, OfflineChatModel
from ai.config.prompts import RAG_ANSWER_PROMPT, SYSTEM_GROUNDING_PROMPT
from ai.rag.citation_builder import build_citations
from ai.vectorstore.retriever import RetrievedDocument


def synthesize_answer(
    question: str,
    documents: list[RetrievedDocument],
    *,
    chat_model: ChatModel | None = None,
) -> dict:
    if not documents:
        return {
            "answer": "I do not have retrieved project context for that question yet. Run document indexing first.",
            "citations": [],
            "confidence": "low",
            "follow_up_actions": ["python -m ai.cli.index_lakehouse"],
        }
    context = "\n\n".join(
        f"Source: {doc.metadata.get('source_file', 'unknown')}\n{doc.text[:1800]}"
        for doc in documents
    )
    prompt = f"{SYSTEM_GROUNDING_PROMPT}\n{RAG_ANSWER_PROMPT}\nQuestion: {question}\n\nContext:\n{context}"
    model = chat_model or OfflineChatModel()
    answer = model.invoke(prompt)
    if answer.startswith("Local Ollama is not reachable") or answer.startswith("I can answer from retrieved"):
        answer = _extractive_answer(question, documents)
    return {
        "answer": answer,
        "citations": build_citations(documents),
        "confidence": "high" if len(documents) >= 3 else "medium",
        "follow_up_actions": [],
    }


def _extractive_answer(question: str, documents: list[RetrievedDocument]) -> str:
    sources = []
    for doc in documents[:3]:
        source = doc.metadata.get("source_file", "unknown")
        snippet = " ".join(doc.text.split())[:420]
        sources.append(f"- {source}: {snippet}")
    return (
        f"Based on retrieved lakehouse context for: {question}\n\n"
        "Key evidence:\n"
        + "\n".join(sources)
        + "\n\nUse the cited files for the exact implementation details."
    )
