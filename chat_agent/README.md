# Warehouse Analyst Agent

A lean **AI Data Analyst** for the Inside Airbnb DuckDB warehouse. It answers
natural-language questions with **read-only text-to-SQL**, runs a **Llama model**
over an OpenAI-compatible endpoint (hosted **Groq** by default — free, no install
— or local **Ollama**), and is built as a small **LangGraph** state machine with
in-process conversation memory.

It is embedded in the EDA Streamlit app as the **🤖 AI Analyst** tab
(`eda/sections/assistant.py` → `build_warehouse_agent()`), and can also be
driven directly in Python.

## Architecture

```
recall → analyst → save_memory → END
```

- **recall** — loads recent conversation turns from short-term memory.
- **analyst** — data questions go to the `WarehouseTool` (NL → one read-only
  `SELECT` over DuckDB → rows), and the LLM turns the rows into plain business
  English. Greetings / chit-chat get a direct conversational reply, no SQL.
- **save_memory** — appends the user + assistant turns to short-term memory.

**Read-only by construction:** the DuckDB connection is opened `read_only`, and a
guard rejects anything that isn't a single `SELECT`/`WITH` before the database
sees it.

```
src/context_engineering/
├── agents/
│   ├── orchestrator.py      # LangGraph graph + build_warehouse_agent()
│   ├── state.py             # AgentState TypedDict
│   ├── prompts/             # analyst & direct personas
│   └── tools/warehouse_tool.py   # read-only text-to-SQL over DuckDB
├── memory/                  # in-process short-term memory (ring buffer)
└── infrastructure/
    ├── llm/                 # Ollama (OpenAI-compatible) chat models
    ├── config.py            # short-term memory settings
    └── observability.py     # optional LangFuse tracing (no-op if uninstalled)
```

## Setup

1. Install dependencies:
   ```bash
   pip install -r requirements.txt      # from the repo root — one list for the whole project
   ```
2. Pick a Llama backend in `chat_agent/.env`:

   **Groq (recommended — free, nothing to install):** get a free key at
   <https://console.groq.com/keys> (no credit card), then:
   ```env
   LLM_PROVIDER=groq
   GROQ_API_KEY=gsk_your_key_here
   LLM_MODEL=llama-3.3-70b-versatile
   ```

   **Ollama (fully local / offline):** install <https://ollama.com>, pull a
   **capable** model, then point `.env` at it:
   ```bash
   ollama pull llama3.1:8b        # recommended — good text-to-SQL, ~4.7 GB
   ```
   ```env
   LLM_PROVIDER=ollama
   OLLAMA_MODEL=llama3.1:8b
   ```

   The provider is auto-detected from whichever key is present if
   `LLM_PROVIDER` is left unset.

   > ⚠️ **Download a good model.** This agent writes SQL over a 30-table
   > schema — that needs a capable model. **Use `llama3.1:8b` (local) or
   > `llama-3.3-70b-versatile` (Groq).** Tiny models such as `llama3.2:3b` or
   > `llama3.2:1b` download faster and run on modest hardware, but they produce
   > unreliable SQL and loose answers — acceptable for a quick offline demo, not
   > for accurate results.

## Usage

Via the Streamlit app (from the repo root):
```bash
streamlit run eda/app.py
```
Then open the **🤖 AI Analyst** tab and ask, e.g. *"average price by room type in
each city"* or *"which neighbourhood has the highest occupancy"*.

Directly in Python:
```python
import sys; sys.path.insert(0, "chat_agent/src/context_engineering")
from agents.orchestrator import build_warehouse_agent

agent = build_warehouse_agent()
resp = agent.chat("average price by room type per city", user_id="me", session_id="s1")
print(resp.answer)
print(resp.tool_output)   # the SQL + rows
```

## Notes

- **Model choice:** the default `llama-3.3-70b-versatile` (Groq) writes solid
  SQL. Override per role with `LLM_CHAT_MODEL` / `LLM_ROUTER_MODEL`, or globally
  with `LLM_MODEL`.
- **Provider:** set `LLM_PROVIDER=groq|openrouter|ollama`, or leave it unset to
  auto-detect from whichever key is present (`GROQ_API_KEY` → `OPENROUTER_API_KEY`
  → local Ollama).
- **Observability:** tracing is optional. If `langfuse` isn't installed the
  `@observe` decorators are no-ops.
