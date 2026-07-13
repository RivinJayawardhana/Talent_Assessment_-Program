"""
Chat LLM provider — a Llama model over an OpenAI-compatible endpoint.

Every role (router, extractor, chat) is a ``ChatOpenAI``. The backend is chosen
by ``LLM_PROVIDER`` (or auto-detected from which key is present), so the same
code runs against a free cloud host or a fully local install:

  - groq       (default, recommended for graders): free hosted Llama, no install.
                Needs GROQ_API_KEY (free, no credit card: https://console.groq.com/keys).
  - openrouter: hosted Llama via OpenRouter. Needs OPENROUTER_API_KEY.
  - ollama:     fully local/offline. Needs the Ollama app + a pulled model.

Auto-detection order when LLM_PROVIDER is unset: groq → openrouter → ollama.

Model names are env-overridable per provider; sensible Llama defaults are used
otherwise.
"""

import os
from typing import Any, Optional

from loguru import logger
from langchain_openai import ChatOpenAI

# provider → (base_url, default chat model, default small/fast model, api-key env)
_PROVIDERS = {
    "groq": (
        "https://api.groq.com/openai/v1",
        "llama-3.3-70b-versatile",
        "llama-3.1-8b-instant",
        "GROQ_API_KEY",
    ),
    "openrouter": (
        "https://openrouter.ai/api/v1",
        "meta-llama/llama-3.3-70b-instruct",
        "meta-llama/llama-3.1-8b-instruct",
        "OPENROUTER_API_KEY",
    ),
    "ollama": (
        os.getenv("OLLAMA_BASE_URL", "http://localhost:11434/v1"),
        os.getenv("OLLAMA_MODEL", "llama3.1"),
        os.getenv("OLLAMA_MODEL", "llama3.1"),
        "OLLAMA_API_KEY",  # unused by Ollama; a dummy key is supplied
    ),
}


def _resolve_provider() -> str:
    """Explicit LLM_PROVIDER wins; otherwise pick the first configured backend."""
    explicit = os.getenv("LLM_PROVIDER", "").strip().lower()
    if explicit in _PROVIDERS:
        return explicit
    if os.getenv("GROQ_API_KEY"):
        return "groq"
    if os.getenv("OPENROUTER_API_KEY"):
        return "openrouter"
    return "ollama"


def _build_llm(role: str, temperature: float, **kwargs: Any) -> ChatOpenAI:
    provider = _resolve_provider()
    base_url, chat_model, small_model, key_env = _PROVIDERS[provider]

    # Per-role model override, else the provider's default for that role.
    default_model = small_model if role in ("router", "extractor") else chat_model
    model = os.getenv(f"LLM_{role.upper()}_MODEL") or os.getenv("LLM_MODEL") or default_model

    api_key = os.getenv(key_env) or ("ollama" if provider == "ollama" else None)
    if not api_key:
        raise RuntimeError(
            f"LLM provider '{provider}' selected but {key_env} is not set. "
            f"Add it to chat_agent/.env, or set LLM_PROVIDER=ollama to run locally."
        )

    logger.debug("LLM: provider={} role={} model={}", provider, role, model)
    return ChatOpenAI(
        model=model,
        temperature=temperature,
        openai_api_key=api_key,
        openai_api_base=base_url,
        **kwargs,
    )


def get_router_llm(temperature: float = 0, **kwargs: Any) -> ChatOpenAI:
    """LLM for intent classification (routing)."""
    return _build_llm("router", temperature, **kwargs)


def get_extractor_llm(temperature: float = 0, **kwargs: Any) -> ChatOpenAI:
    """LLM for lightweight extraction tasks."""
    return _build_llm("extractor", temperature, **kwargs)


def get_chat_llm(temperature: float = 0, **kwargs: Any) -> ChatOpenAI:
    """LLM for user-facing responses (synthesis, NL->SQL, interpretation)."""
    return _build_llm("chat", temperature, **kwargs)
