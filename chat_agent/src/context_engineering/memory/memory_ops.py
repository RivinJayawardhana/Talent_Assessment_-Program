"""
Memory operations — recall (read path).

Lean build: short-term, in-process memory only. There is no long-term fact
store and no distillation, so the sole operation is recalling the most recent
conversation turns and formatting them as context for the LLM.
"""

from typing import List

from loguru import logger

from memory.schemas import ConversationTurn
from infrastructure.observability import observe, update_current_observation


class MemoryRecaller:
    """Reads recent conversation turns from the short-term store."""

    def __init__(self, st_store):
        self.st_store = st_store

    @observe(name="memory_recall_inner")
    def recall(
        self, user_id: str, session_id: str, query: str, k_st: int = 6,
    ) -> List[ConversationTurn]:
        """Return the most recent conversation turns (best-effort)."""
        try:
            st_turns = self.st_store.recent(user_id, session_id, k_st)
        except Exception as e:
            logger.warning(f"Short-term recall failed: {e}")
            st_turns = []

        update_current_observation(
            input=query,
            metadata={"st_turns": len(st_turns)},
        )
        logger.info(f"Recalled {len(st_turns)} ST turns for user {user_id}")
        return st_turns

    @staticmethod
    def format_context(st_turns: List[ConversationTurn]) -> str:
        """Format recalled turns as a context string for the prompt."""
        if not st_turns:
            return ""
        lines = ["=== RECENT CONVERSATION ==="]
        for turn in st_turns:
            lines.append(f"{turn.role.capitalize()}: {turn.content}")
        lines.append("")
        return "\n".join(lines)
