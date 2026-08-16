"""Aviation-aware RAG chain over indexed lakehouse context."""

from __future__ import annotations

from ai.config.ai_settings import get_ai_settings
from ai.config.model_providers import ChatModel, create_chat_model
from ai.rag.answer_synthesizer import synthesize_answer
from ai.vectorstore.retriever import AviationRetriever


class AviationRAGChain:
    def __init__(self, retriever: AviationRetriever | None = None, chat_model: ChatModel | None = None):
        self.retriever = retriever or AviationRetriever()
        self.chat_model = chat_model

    def ask(self, question: str, *, limit: int = 6) -> dict:
        docs = self.retriever.retrieve(question, limit=limit)
        model = self.chat_model
        if model is None:
            try:
                model = create_chat_model(get_ai_settings())
            except Exception:
                model = None
        return synthesize_answer(question, docs, chat_model=model)
