"""
Agent Orchestrator — LangGraph state machine for the warehouse analyst.

A lean, single-purpose descendant of the original multi-agent supervisor graph.
The Airbnb warehouse only needs one specialist, so the topology collapses to:

    recall → analyst → save_memory → END

  - recall:      pulls recent conversation turns from short-term memory.
  - analyst:     data questions → read-only text-to-SQL over DuckDB (WarehouseTool)
                 → the LLM interprets the rows into business English;
                 greetings/chit-chat → a direct conversational reply, no SQL.
  - save_memory: appends the user and assistant turns to short-term memory.

All LLM calls run on a local Llama model via Ollama (see infrastructure/llm).
"""

import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from loguru import logger
from langchain_core.messages import HumanMessage, AIMessage, SystemMessage
from langgraph.graph import StateGraph, END

from agents.state import AgentState
from agents.prompts.agent_prompts import (
    build_analyst_agent_prompt,
    build_direct_agent_prompt,
)
from memory.schemas import ConversationTurn
from infrastructure.observability import observe


@dataclass
class AgentResponse:
    """Complete agent response with metadata for the Streamlit UI."""
    answer: str
    route: str = "analyst"
    tool_output: str = ""
    memory_context: str = ""
    latency_ms: int = 0
    # kept for backward compatibility with callers that read `routes`
    routes: List[str] = field(default_factory=list)


# Short messages that are greetings/chit-chat, not data questions. Routing these
# to the warehouse tool would waste a text-to-SQL call on "hello".
_SMALLTALK = {
    "hi", "hello", "hey", "yo", "hiya", "thanks", "thank you", "ty", "bye",
    "goodbye", "ok", "okay", "cool", "nice", "great", "good morning",
    "good afternoon", "good evening", "how are you", "what can you do",
    "who are you", "help", "what is this",
}


class AgentOrchestrator:
    """Orchestrates the warehouse analyst using a LangGraph StateGraph."""

    def __init__(self, llm_chat: Any, st_store: Any, recaller: Any, warehouse_tool: Any) -> None:
        self.llm_chat = llm_chat
        self.st_store = st_store
        self.recaller = recaller
        self.warehouse_tool = warehouse_tool
        self.graph = self._build_graph()

    # ── Graph construction ────────────────────────────────────────
    def _build_graph(self) -> StateGraph:
        workflow = StateGraph(AgentState)
        workflow.add_node("recall", self.recall_node)
        workflow.add_node("analyst", self.analyst_node)
        workflow.add_node("save_memory", self.save_memory_node)

        workflow.set_entry_point("recall")
        workflow.add_edge("recall", "analyst")
        workflow.add_edge("analyst", "save_memory")
        workflow.add_edge("save_memory", END)
        return workflow.compile()

    # ── Nodes ─────────────────────────────────────────────────────
    @observe(name="node_recall")
    def recall_node(self, state: AgentState) -> Dict:
        """Load recent conversation turns into the state."""
        user_message = state["messages"][-1].content
        try:
            turns = self.recaller.recall(
                user_id=state["user_id"],
                session_id=state["session_id"],
                query=user_message,
            )
            return {"memory_context": self.recaller.format_context(turns)}
        except Exception as e:  # noqa: BLE001 — memory is best-effort
            logger.warning(f"Recall node failed: {e}")
            return {"memory_context": ""}

    @observe(name="node_analyst")
    def analyst_node(self, state: AgentState) -> Dict:
        """Answer the question: text-to-SQL for data, direct reply for chit-chat."""
        user_message = state["messages"][-1].content
        memory_context = state.get("memory_context", "") or ""

        if self._is_smalltalk(user_message):
            answer = self._llm_reply(build_direct_agent_prompt(), user_message,
                                     memory_context, tool_output="")
            return {"route": "direct", "tool_output": "",
                    "final_answer": answer,
                    "messages": [AIMessage(content=answer)]}

        # Data question → read-only text-to-SQL over the warehouse.
        try:
            tool_output = self.warehouse_tool.dispatch("query", {"question": user_message})
        except Exception as e:  # noqa: BLE001 — surface as tool output for the LLM to explain
            logger.warning(f"Warehouse tool failed: {e}")
            tool_output = f"Warehouse query failed: {e}"

        answer = self._llm_reply(build_analyst_agent_prompt(), user_message,
                                 memory_context, tool_output=tool_output)
        return {"route": "analyst", "tool_output": tool_output,
                "final_answer": answer,
                "messages": [AIMessage(content=answer)]}

    @observe(name="node_save_memory")
    def save_memory_node(self, state: AgentState) -> Dict:
        """Append the user and assistant turns to short-term memory."""
        now = time.time()
        try:
            for role, content in (
                ("user", state["messages"][0].content),
                ("assistant", state["final_answer"]),
            ):
                self.st_store.add(
                    state["user_id"], state["session_id"],
                    ConversationTurn(
                        user_id=state["user_id"], session_id=state["session_id"],
                        role=role, content=content, ts=now,
                    ),
                )
        except Exception as e:  # noqa: BLE001 — memory is best-effort
            logger.warning(f"Short-term memory store unavailable: {e}")
        return {}

    # ── Helpers ───────────────────────────────────────────────────
    @staticmethod
    def _is_smalltalk(user_message: str) -> bool:
        text = (user_message or "").strip().lower().rstrip("!.?")
        if not text:
            return True
        if text in _SMALLTALK:
            return True
        # very short openers like "hey there", "hi!"
        words = text.split()
        return len(words) <= 2 and words[0] in {"hi", "hello", "hey", "thanks", "thank"}

    def _llm_reply(self, system_prompt: str, user_message: str,
                   memory_context: str, tool_output: str) -> str:
        system_content = system_prompt
        if memory_context:
            system_content += f"\n\n=== RECENT CONVERSATION ===\n{memory_context}"
        if tool_output:
            system_content += f"\n\n=== TOOL OUTPUT ===\n{tool_output}"
        messages = [
            SystemMessage(content=system_content),
            HumanMessage(content=user_message),
        ]
        response = self.llm_chat.invoke(messages)
        return response.content if hasattr(response, "content") else str(response)

    # ── Entry points ──────────────────────────────────────────────
    @observe(name="agent_chat")
    def chat(self, user_message: str, user_id: str, session_id: str) -> AgentResponse:
        """Run the graph for one interaction (synchronous)."""
        t0 = time.time()
        final_state = self.graph.invoke(self._initial_state(user_message, user_id, session_id))
        return self._respond(final_state, t0=t0)

    async def achat(self, user_message: str, user_id: str, session_id: str) -> AgentResponse:
        """Async version — awaits ainvoke() so the event loop isn't blocked."""
        t0 = time.time()
        final_state = await self.graph.ainvoke(
            self._initial_state(user_message, user_id, session_id))
        return self._respond(final_state, t0=t0)

    @staticmethod
    def _initial_state(user_message: str, user_id: str, session_id: str) -> Dict:
        return {
            "messages": [HumanMessage(content=user_message)],
            "user_id": user_id,
            "session_id": session_id,
        }

    def _respond(self, final_state: Dict, t0: float) -> AgentResponse:
        route = final_state.get("route", "analyst")
        return AgentResponse(
            answer=final_state.get("final_answer", ""),
            route=route,
            routes=[route],
            tool_output=final_state.get("tool_output", "") or "",
            memory_context=final_state.get("memory_context", "") or "",
            latency_ms=int((time.time() - t0) * 1000),
        )


# ── Factory ───────────────────────────────────────────────────────

def build_warehouse_agent() -> AgentOrchestrator:
    """Build the warehouse analyst agent: Llama (Ollama) over a DuckDB warehouse
    with in-process short-term memory.

    The DuckDB path comes from ``WAREHOUSE_DB_PATH`` (default ``lake/ia.duckdb``).
    """
    from infrastructure.llm import get_chat_llm
    from memory.st_store import ShortTermMemoryStore
    from memory.memory_ops import MemoryRecaller
    from agents.tools import WarehouseTool

    llm_chat = get_chat_llm(temperature=0)
    st_store = ShortTermMemoryStore()
    recaller = MemoryRecaller(st_store)
    warehouse_tool = WarehouseTool(llm=llm_chat)
    logger.info("Warehouse analyst agent initialised (Ollama + DuckDB)")

    return AgentOrchestrator(
        llm_chat=llm_chat,
        st_store=st_store,
        recaller=recaller,
        warehouse_tool=warehouse_tool,
    )
