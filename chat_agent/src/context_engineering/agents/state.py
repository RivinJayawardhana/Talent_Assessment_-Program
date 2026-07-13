"""
AgentState — the shared state dictionary for the LangGraph StateGraph.

Every node reads from and writes back to this TypedDict as the graph runs
recall → analyst → save_memory.
"""

from typing import Annotated, Optional
from typing_extensions import TypedDict
from langchain_core.messages import AnyMessage
from langgraph.graph.message import add_messages


class AgentState(TypedDict):
    # Conversation history (add_messages merges appended lists)
    messages: Annotated[list[AnyMessage], add_messages]

    # Identity, passed through every node
    user_id: str
    session_id: str

    # Recent-conversation context recalled from short-term memory
    memory_context: Optional[str]

    # Route actually taken this turn ("analyst" | "direct")
    route: Optional[str]

    # Raw warehouse tool output (SQL + rows) for the UI expander
    tool_output: Optional[str]

    # Final user-facing answer
    final_answer: Optional[str]
