"""AI Analyst Assistant — the chat_agent LangGraph agent, in-process.

The chat_agent (LangGraph orchestrator: recall → analyst → memory) running a
local Llama model via Ollama, with its tool pointed at this project's DuckDB
warehouse. No FastAPI: we import build_warehouse_agent() and call
orchestrator.chat() directly.

Prerequisites (the agent needs them, not this app):
  - project deps installed:  pip install -r requirements.txt
  - a Llama backend configured in chat_agent/.env: a free GROQ_API_KEY
    (recommended, no install) or a local Ollama with a pulled model.
"""

from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path

import streamlit as st

_ROOT = Path(__file__).resolve().parents[2]              # Talent Assessment Program/
_CHAT_SRC = _ROOT / "chat_agent" / "src" / "context_engineering"
_DB = _ROOT / "lake" / "ia.duckdb"


@st.cache_resource(show_spinner="Building the multi-agent analyst…")
def _agent():
    """Build the chat_agent orchestrator once, wired to the DuckDB warehouse."""
    os.environ["ANALYST_DOMAIN"] = "warehouse"           # route data Qs to the warehouse tool
    os.environ.setdefault("WAREHOUSE_DB_PATH", str(_DB))
    if str(_CHAT_SRC) not in sys.path:
        sys.path.insert(0, str(_CHAT_SRC))
    # load the chat_agent's own .env (LLM keys)
    try:
        from dotenv import load_dotenv
        load_dotenv(_ROOT / "chat_agent" / ".env")
    except Exception:
        pass
    from agents.orchestrator import build_warehouse_agent
    return build_warehouse_agent()


def render() -> None:
    """Render the chat UI and route each question through the chat_agent (Llama →
    read-only SQL → answer), showing the reply, SQL/rows, and route/latency."""
    st.header("AI Analyst Assistant")
    st.caption("The chat_agent LangGraph agent (recall → analyst → memory) running "
               "a local Llama model via Ollama, with its tool pointed at this "
               "warehouse. Answers are read-only SQL, generated and explained by "
               "the agent.")

    if not _DB.exists():
        st.error("No warehouse at `lake/ia.duckdb`. Run the pipeline first.")
        return

    try:
        agent = _agent()
    except Exception as e:                               # import / key / build failure
        st.error("Couldn't build the chat_agent agent.")
        st.exception(e)
        st.info("Install project deps (`pip install -r requirements.txt`), then "
                "set a Llama backend in `chat_agent/.env` — a free `GROQ_API_KEY` "
                "(recommended, no install) or a local Ollama with a pulled model.")
        return

    st.session_state.setdefault("cx_user", "analyst")
    st.session_state.setdefault("cx_session", uuid.uuid4().hex[:12])
    msgs = st.session_state.setdefault("cx_msgs", [])

    for m in msgs:
        with st.chat_message(m["role"]):
            st.markdown(m["content"])
            if m.get("tool"):
                with st.expander("SQL & rows"):
                    st.code(m["tool"], language="sql")

    prompt = st.chat_input("e.g. average price by room type in each city")
    if not prompt:
        return

    msgs.append({"role": "user", "content": prompt})
    with st.chat_message("user"):
        st.markdown(prompt)

    with st.chat_message("assistant"):
        with st.spinner("The agent is routing, querying, and reasoning…"):
            try:
                resp = agent.chat(prompt, st.session_state.cx_user, st.session_state.cx_session)
            except Exception as e:                       # noqa: BLE001
                st.error(f"Agent error: {e}")
                msgs.append({"role": "assistant", "content": f"⚠️ {e}"})
                return

        st.markdown(resp.answer)
        tool = getattr(resp, "tool_output", "") or ""
        if tool:
            with st.expander("SQL & rows"):
                st.code(tool, language="sql")
        st.caption(f"route: {resp.route} · {resp.latency_ms} ms")
        msgs.append({"role": "assistant", "content": resp.answer, "tool": tool})
