"""
Application configuration.

Lean build: the warehouse analyst runs a local Llama via Ollama with in-process
short-term memory only, so there is almost nothing to configure. Model names and
the Ollama endpoint are read from the environment in ``infrastructure/llm`` and
the DuckDB path from ``WAREHOUSE_DB_PATH``. What remains here is the short-term
memory window and a couple of no-op hooks kept for the observability shim.
"""

from typing import Any, Dict

# ========================================
# Short-term memory (in-process ring buffer)
# ========================================

# Max recent turns retained per running process, and their time-to-live.
ST_MAX_TURNS = 30
ST_TTL_SECONDS = 60 * 60 * 24  # 24 hours

# ========================================
# Observability shim compatibility
# ========================================
# ``infrastructure/observability.py`` reads these to decide whether tracing is
# enabled. With LangFuse uninstalled the decorators no-op regardless, but we keep
# the symbols so the import never fails.

_PARAMS: Dict[str, Any] = {}


def _get_nested(d: Dict, *keys, default=None):
    """Get a nested dictionary value safely (used by the observability shim)."""
    for key in keys:
        if isinstance(d, dict):
            d = d.get(key, default)
        else:
            return default
    return d if d is not None else default
