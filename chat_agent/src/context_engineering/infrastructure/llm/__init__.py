"""
LLM provider wrappers — local Llama via Ollama.

  get_router_llm()     → routing model    (OLLAMA_ROUTER_MODEL)
  get_extractor_llm()  → extraction model (OLLAMA_EXTRACTOR_MODEL)
  get_chat_llm()       → chat/SQL model   (OLLAMA_MODEL)
"""

from .llm_provider import get_chat_llm, get_router_llm, get_extractor_llm

__all__ = [
    "get_chat_llm",
    "get_router_llm",
    "get_extractor_llm",
]
