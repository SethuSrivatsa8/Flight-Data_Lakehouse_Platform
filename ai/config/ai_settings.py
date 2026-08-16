"""AI settings for local-first agentic lakehouse intelligence."""

from __future__ import annotations

import os
from functools import lru_cache
from typing import Literal, Optional

try:  # pydantic v2 + pydantic-settings
    from pydantic import Field, field_validator
    from pydantic_settings import BaseSettings, SettingsConfigDict

    _PYDANTIC_V2 = True
except Exception:  # pragma: no cover - fallback for minimal local envs
    try:
        from pydantic import BaseSettings, Field, validator as field_validator

        _PYDANTIC_V2 = False
    except Exception:  # pragma: no cover
        BaseSettings = object  # type: ignore
        Field = lambda default=None, **_: default  # type: ignore
        field_validator = None  # type: ignore
        _PYDANTIC_V2 = False


Provider = Literal["openai", "anthropic", "gemini", "ollama"]
EmbeddingProvider = Literal["openai", "sentence_transformers", "ollama"]
VectorMode = Literal["qdrant", "required", "fallback"]


class AISettings(BaseSettings):
    """Environment-backed AI configuration with safe local defaults."""

    if _PYDANTIC_V2:
        model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    ai_provider: Provider = Field(default="ollama", alias="AI_PROVIDER")
    openai_api_key: Optional[str] = Field(default=None, alias="OPENAI_API_KEY")
    anthropic_api_key: Optional[str] = Field(default=None, alias="ANTHROPIC_API_KEY")
    gemini_api_key: Optional[str] = Field(default=None, alias="GEMINI_API_KEY")
    ollama_base_url: str = Field(default="http://localhost:11434", alias="OLLAMA_BASE_URL")
    llm_model: str = Field(default="llama3.1", alias="LLM_MODEL")

    embedding_provider: EmbeddingProvider = Field(
        default="sentence_transformers", alias="EMBEDDING_PROVIDER"
    )
    embedding_model: str = Field(
        default="sentence-transformers/all-MiniLM-L6-v2", alias="EMBEDDING_MODEL"
    )

    qdrant_url: str = Field(default="http://localhost:6333", alias="QDRANT_URL")
    qdrant_api_key: Optional[str] = Field(default=None, alias="QDRANT_API_KEY")
    ai_vector_mode: VectorMode = Field(default="fallback", alias="AI_VECTOR_MODE")
    ai_vector_collection_docs: str = Field(default="aviation_docs", alias="AI_VECTOR_COLLECTION_DOCS")
    ai_vector_collection_lakehouse: str = Field(
        default="aviation_lakehouse_metadata", alias="AI_VECTOR_COLLECTION_LAKEHOUSE"
    )
    ai_vector_collection_ops: str = Field(
        default="aviation_operational_memory", alias="AI_VECTOR_COLLECTION_OPS"
    )

    ai_max_sql_rows: int = Field(default=100, alias="AI_MAX_SQL_ROWS")
    ai_enable_sql_execution: bool = Field(default=True, alias="AI_ENABLE_SQL_EXECUTION")
    ai_enable_minio_inspection: bool = Field(default=True, alias="AI_ENABLE_MINIO_INSPECTION")
    ai_enable_agent_tracing: bool = Field(default=True, alias="AI_ENABLE_AGENT_TRACING")
    ai_demo_fallback: bool = Field(default=True, alias="AI_DEMO_FALLBACK")

    minio_endpoint: str = Field(default="http://localhost:9000", alias="MINIO_ENDPOINT")
    minio_access_key: str = Field(default="minioadmin", alias="MINIO_ACCESS_KEY")
    minio_secret_key: str = Field(default="minioadmin", alias="MINIO_SECRET_KEY")
    minio_bucket_bronze: str = Field(default="bronze", alias="MINIO_BUCKET_BRONZE")
    minio_bucket_silver: str = Field(default="silver", alias="MINIO_BUCKET_SILVER")
    minio_bucket_gold: str = Field(default="gold", alias="MINIO_BUCKET_GOLD")

    if BaseSettings is object:  # pragma: no cover - exercised only without pydantic installed

        def __init__(self, **kwargs):
            mapping = {
                "ai_provider": ("AI_PROVIDER", "ollama", str),
                "openai_api_key": ("OPENAI_API_KEY", None, str),
                "anthropic_api_key": ("ANTHROPIC_API_KEY", None, str),
                "gemini_api_key": ("GEMINI_API_KEY", None, str),
                "ollama_base_url": ("OLLAMA_BASE_URL", "http://localhost:11434", str),
                "llm_model": ("LLM_MODEL", "llama3.1", str),
                "embedding_provider": ("EMBEDDING_PROVIDER", "sentence_transformers", str),
                "embedding_model": ("EMBEDDING_MODEL", "sentence-transformers/all-MiniLM-L6-v2", str),
                "qdrant_url": ("QDRANT_URL", "http://localhost:6333", str),
                "qdrant_api_key": ("QDRANT_API_KEY", None, str),
                "ai_vector_mode": ("AI_VECTOR_MODE", "fallback", str),
                "ai_vector_collection_docs": ("AI_VECTOR_COLLECTION_DOCS", "aviation_docs", str),
                "ai_vector_collection_lakehouse": ("AI_VECTOR_COLLECTION_LAKEHOUSE", "aviation_lakehouse_metadata", str),
                "ai_vector_collection_ops": ("AI_VECTOR_COLLECTION_OPS", "aviation_operational_memory", str),
                "ai_max_sql_rows": ("AI_MAX_SQL_ROWS", 100, int),
                "ai_enable_sql_execution": ("AI_ENABLE_SQL_EXECUTION", True, _to_bool),
                "ai_enable_minio_inspection": ("AI_ENABLE_MINIO_INSPECTION", True, _to_bool),
                "ai_enable_agent_tracing": ("AI_ENABLE_AGENT_TRACING", True, _to_bool),
                "ai_demo_fallback": ("AI_DEMO_FALLBACK", True, _to_bool),
                "minio_endpoint": ("MINIO_ENDPOINT", "http://localhost:9000", str),
                "minio_access_key": ("MINIO_ACCESS_KEY", "minioadmin", str),
                "minio_secret_key": ("MINIO_SECRET_KEY", "minioadmin", str),
                "minio_bucket_bronze": ("MINIO_BUCKET_BRONZE", "bronze", str),
                "minio_bucket_silver": ("MINIO_BUCKET_SILVER", "silver", str),
                "minio_bucket_gold": ("MINIO_BUCKET_GOLD", "gold", str),
            }
            for attr, (env_name, default, caster) in mapping.items():
                raw = kwargs.get(attr, kwargs.get(env_name, os.getenv(env_name, default)))
                if raw == "" and default is None:
                    value = None
                elif raw is None:
                    value = None
                else:
                    value = caster(raw)
                setattr(self, attr, value)
            self.ai_provider = self._validate_provider(
                self.ai_provider, {"openai", "anthropic", "gemini", "ollama"}, "AI_PROVIDER"
            )
            self.embedding_provider = self._validate_provider(
                self.embedding_provider,
                {"openai", "sentence_transformers", "ollama"},
                "EMBEDDING_PROVIDER",
            )
            self.ai_vector_mode = self._validate_provider(
                self.ai_vector_mode,
                {"qdrant", "required", "fallback"},
                "AI_VECTOR_MODE",
            )

    @classmethod
    def _validate_provider(cls, value: str, allowed: set[str], field_name: str) -> str:
        value = (value or "").strip().lower()
        if value not in allowed:
            raise ValueError(f"{field_name} must be one of {sorted(allowed)}")
        return value

    if field_validator is not None and _PYDANTIC_V2:

        @field_validator("ai_provider")
        @classmethod
        def validate_ai_provider(cls, value: str) -> str:
            return cls._validate_provider(value, {"openai", "anthropic", "gemini", "ollama"}, "AI_PROVIDER")

        @field_validator("embedding_provider")
        @classmethod
        def validate_embedding_provider(cls, value: str) -> str:
            return cls._validate_provider(
                value,
                {"openai", "sentence_transformers", "ollama"},
                "EMBEDDING_PROVIDER",
            )

        @field_validator("ai_vector_mode")
        @classmethod
        def validate_vector_mode(cls, value: str) -> str:
            return cls._validate_provider(value, {"qdrant", "required", "fallback"}, "AI_VECTOR_MODE")

    elif field_validator is not None:

        @field_validator("ai_provider", allow_reuse=True)  # type: ignore[misc]
        def validate_ai_provider(cls, value: str) -> str:
            return cls._validate_provider(value, {"openai", "anthropic", "gemini", "ollama"}, "AI_PROVIDER")

        @field_validator("embedding_provider", allow_reuse=True)  # type: ignore[misc]
        def validate_embedding_provider(cls, value: str) -> str:
            return cls._validate_provider(
                value,
                {"openai", "sentence_transformers", "ollama"},
                "EMBEDDING_PROVIDER",
            )

        @field_validator("ai_vector_mode", allow_reuse=True)  # type: ignore[misc]
        def validate_vector_mode(cls, value: str) -> str:
            return cls._validate_provider(value, {"qdrant", "required", "fallback"}, "AI_VECTOR_MODE")

    if not _PYDANTIC_V2 and BaseSettings is not object:

        class Config:
            env_file = ".env"
            extra = "ignore"
            allow_population_by_field_name = True


class MissingProviderCredential(RuntimeError):
    """Raised when a remote provider is selected without its API key."""


@lru_cache(maxsize=1)
def get_ai_settings() -> AISettings:
    """Return cached AI settings."""
    return AISettings()


def require_env(name: str, value: Optional[str]) -> str:
    """Return an env value or raise a useful configuration error."""
    if value:
        return value
    raise MissingProviderCredential(
        f"{name} is required for the selected AI provider. "
        f"Set it in .env or choose a local provider such as AI_PROVIDER=ollama."
    )


def _to_bool(value) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"true", "1", "yes", "on"}


def clear_settings_cache() -> None:
    """Clear cached settings, useful in tests."""
    get_ai_settings.cache_clear()
