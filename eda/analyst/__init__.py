"""AI Analyst Assistant: natural language -> read-only SQL -> business answer.

The DB-access analog of the chat_agent project's CRM tool, pointed at DuckDB
instead of a REST backend, with retrieval and multi-tier memory dropped -- an
analyst needs text-to-SQL, not document search.

Safety posture is read-only *by construction*: the guard rejects anything that
isn't a single SELECT, and the warehouse is opened read_only so a write cannot
execute even if the guard were bypassed. That is the analyst's equivalent of the
original tool's human-in-the-loop write confirmation.
"""
