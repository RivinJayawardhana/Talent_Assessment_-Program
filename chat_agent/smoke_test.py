"""Smoke test for the warehouse analyst agent.

Run from the repo root in the environment where you installed
requirements.txt:

    python chat_agent/smoke_test.py

It loads chat_agent/.env (LLM provider + model), builds the agent, and asks one
data question end-to-end (Llama -> read-only SQL over DuckDB -> business answer).
"""

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]                 # repo root
_SRC = _ROOT / "chat_agent" / "src" / "context_engineering"
sys.path.insert(0, str(_SRC))

# Load the agent's .env (LLM_PROVIDER, OLLAMA_MODEL, GROQ_API_KEY, ...)
try:
    from dotenv import load_dotenv
    load_dotenv(_ROOT / "chat_agent" / ".env")
except Exception:
    pass

from agents.orchestrator import build_warehouse_agent

QUESTION = "average price by room type per city"

print(f"Building agent…")
agent = build_warehouse_agent()

print(f"Q: {QUESTION}\n")
resp = agent.chat(QUESTION, user_id="me", session_id="s1")

print("ANSWER:\n", resp.answer)
print("\nROUTE:", resp.route, "| latency_ms:", resp.latency_ms)
print("\nTOOL OUTPUT (SQL + rows):\n", (resp.tool_output or "")[:1000])
