"""
Agent tools.

The warehouse analyst has a single tool: read-only text-to-SQL over DuckDB.
It exposes ``dispatch(action, params)`` so the orchestrator calls it uniformly.
"""

from .warehouse_tool import WarehouseTool

__all__ = ["WarehouseTool"]
