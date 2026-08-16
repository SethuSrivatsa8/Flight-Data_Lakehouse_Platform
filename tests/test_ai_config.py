from ai.config.ai_settings import AISettings, MissingProviderCredential
from ai.config.model_providers import create_chat_model


def test_ai_settings_defaults_load():
    settings = AISettings()
    assert settings.ai_provider in {"ollama", "openai", "anthropic", "gemini"}
    assert settings.ai_max_sql_rows == 100
    assert settings.ai_vector_mode in {"qdrant", "required", "fallback"}
    assert settings.ai_demo_fallback is True


def test_missing_provider_key_gives_useful_error():
    settings = AISettings(AI_PROVIDER="openai", OPENAI_API_KEY=None)
    try:
        create_chat_model(settings)
    except MissingProviderCredential as exc:
        assert "OPENAI_API_KEY is required" in str(exc)
    else:
        raise AssertionError("expected missing credential error")
