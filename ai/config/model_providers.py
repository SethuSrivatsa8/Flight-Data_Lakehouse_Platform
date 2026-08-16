"""Provider factories for chat models and embeddings.

The project keeps a tiny provider protocol instead of binding agents directly
to one hosted LLM SDK. External dependencies are imported lazily so tests can
run without paid API packages installed.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Iterable, List, Protocol
from urllib import request
from urllib.error import URLError

from ai.config.ai_settings import AISettings, require_env


class ChatModel(Protocol):
    def invoke(self, prompt: str) -> str:
        """Return a text response."""


class EmbeddingModel(Protocol):
    def embed_query(self, text: str) -> List[float]:
        """Embed one text."""

    def embed_documents(self, texts: Iterable[str]) -> List[List[float]]:
        """Embed many texts."""


@dataclass
class OfflineChatModel:
    """Deterministic local fallback used when a live LLM is unavailable."""

    model_name: str = "offline-grounded"

    def invoke(self, prompt: str) -> str:
        first_line = prompt.strip().splitlines()[0] if prompt.strip() else "No prompt"
        return (
            "I can answer from retrieved lakehouse context, but no live LLM provider "
            f"is connected. Prompt summary: {first_line[:180]}"
        )


@dataclass
class OllamaChatModel:
    base_url: str
    model_name: str
    timeout_seconds: int = 8

    def invoke(self, prompt: str) -> str:
        payload = json.dumps({"model": self.model_name, "prompt": prompt, "stream": False}).encode("utf-8")
        req = request.Request(
            f"{self.base_url.rstrip('/')}/api/generate",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with request.urlopen(req, timeout=self.timeout_seconds) as response:
                data = json.loads(response.read().decode("utf-8"))
                return data.get("response", "").strip()
        except Exception as exc:
            return (
                "Local Ollama is not reachable. Start it with `ollama serve` or "
                f"use another provider. Detail: {exc}"
            )


class HashEmbeddingModel:
    """Small deterministic embedding fallback with no external model download."""

    def __init__(self, dimensions: int = 384):
        self.dimensions = dimensions

    def embed_query(self, text: str) -> List[float]:
        vector = [0.0] * self.dimensions
        for token in text.lower().split():
            digest = hashlib.sha256(token.encode("utf-8")).digest()
            idx = int.from_bytes(digest[:4], "big") % self.dimensions
            sign = 1.0 if digest[4] % 2 == 0 else -1.0
            vector[idx] += sign
        norm = sum(v * v for v in vector) ** 0.5 or 1.0
        return [round(v / norm, 6) for v in vector]

    def embed_documents(self, texts: Iterable[str]) -> List[List[float]]:
        return [self.embed_query(text) for text in texts]


class SentenceTransformerEmbeddingModel:
    def __init__(self, model_name: str):
        try:
            from sentence_transformers import SentenceTransformer
        except Exception as exc:  # pragma: no cover - depends on optional package
            raise RuntimeError(
                "sentence-transformers is not installed. Run `pip install -r requirements.txt` "
                "or set EMBEDDING_PROVIDER=ollama/openai."
            ) from exc
        self._model = SentenceTransformer(model_name)

    def embed_query(self, text: str) -> List[float]:
        return self._model.encode([text], normalize_embeddings=True)[0].tolist()

    def embed_documents(self, texts: Iterable[str]) -> List[List[float]]:
        return self._model.encode(list(texts), normalize_embeddings=True).tolist()


def create_chat_model(settings: AISettings) -> ChatModel:
    """Create a chat model for the configured provider."""
    provider = settings.ai_provider
    if provider == "ollama":
        if not _ollama_available(settings.ollama_base_url):
            return OfflineChatModel(model_name="offline-ollama-unavailable")
        return OllamaChatModel(settings.ollama_base_url, settings.llm_model)
    if provider == "openai":
        require_env("OPENAI_API_KEY", settings.openai_api_key)
        try:
            from langchain_openai import ChatOpenAI
        except Exception as exc:  # pragma: no cover
            raise RuntimeError("Install langchain-openai to use AI_PROVIDER=openai") from exc
        return ChatOpenAI(model=settings.llm_model, api_key=settings.openai_api_key)  # type: ignore[return-value]
    if provider == "anthropic":
        require_env("ANTHROPIC_API_KEY", settings.anthropic_api_key)
        try:
            from langchain_anthropic import ChatAnthropic
        except Exception as exc:  # pragma: no cover
            raise RuntimeError("Install langchain-anthropic to use AI_PROVIDER=anthropic") from exc
        return ChatAnthropic(model=settings.llm_model, api_key=settings.anthropic_api_key)  # type: ignore[return-value]
    if provider == "gemini":
        require_env("GEMINI_API_KEY", settings.gemini_api_key)
        try:
            from langchain_google_genai import ChatGoogleGenerativeAI
        except Exception as exc:  # pragma: no cover
            raise RuntimeError("Install langchain-google-genai to use AI_PROVIDER=gemini") from exc
        return ChatGoogleGenerativeAI(model=settings.llm_model, google_api_key=settings.gemini_api_key)  # type: ignore[return-value]
    return OfflineChatModel()


def create_embedding_model(settings: AISettings, *, allow_hash_fallback: bool = True) -> EmbeddingModel:
    """Create embeddings, preferring real local models but allowing offline tests."""
    provider = settings.embedding_provider
    if provider == "sentence_transformers":
        try:
            return SentenceTransformerEmbeddingModel(settings.embedding_model)
        except Exception:
            if allow_hash_fallback:
                return HashEmbeddingModel()
            raise
    if provider == "ollama":
        return HashEmbeddingModel()
    if provider == "openai":
        require_env("OPENAI_API_KEY", settings.openai_api_key)
        try:
            from langchain_openai import OpenAIEmbeddings
        except Exception as exc:  # pragma: no cover
            raise RuntimeError("Install langchain-openai to use EMBEDDING_PROVIDER=openai") from exc
        return OpenAIEmbeddings(model=settings.embedding_model, api_key=settings.openai_api_key)  # type: ignore[return-value]
    return HashEmbeddingModel()


def _ollama_available(base_url: str) -> bool:
    try:
        with request.urlopen(f"{base_url.rstrip('/')}/api/tags", timeout=1) as response:
            return 200 <= response.status < 500
    except (URLError, TimeoutError, OSError):
        return False
    except Exception:
        return False
