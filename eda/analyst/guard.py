"""Read-only SQL guard. The safety gate.

A model writes the SQL; this decides whether it may run. The rule is strict:
one statement, and it must be a SELECT (or a CTE that resolves to one). Anything
that writes, attaches, copies to disk, or changes session state is rejected
before it reaches the database.

This is defence in depth, not the only defence -- the warehouse connection is
also opened read_only, so DDL/DML fails at the engine too. But `COPY ... TO` and
`INSTALL`/`LOAD` can touch the filesystem or load extensions without writing the
database, so a blocklist here is the layer that stops those.
"""

from __future__ import annotations

import re


class UnsafeSQLError(ValueError):
    """The generated SQL is not a single read-only SELECT."""


# Statement kinds that must never run from the assistant. Word-boundary matched.
_FORBIDDEN = (
    "insert", "update", "delete", "merge", "upsert", "replace",
    "create", "drop", "alter", "truncate", "grant", "revoke",
    "attach", "detach", "copy", "export", "import", "install", "load",
    "pragma", "set", "reset", "call", "vacuum", "checkpoint", "use",
)

_LINE_COMMENT = re.compile(r"--[^\n]*")
_BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.DOTALL)


def _strip_comments(sql: str) -> str:
    return _BLOCK_COMMENT.sub(" ", _LINE_COMMENT.sub(" ", sql))


def check(sql: str) -> str:
    """Return the SQL unchanged if it is a single read-only SELECT, else raise."""
    if not sql or not sql.strip():
        raise UnsafeSQLError("empty query")

    body = _strip_comments(sql).strip().rstrip(";").strip()

    # Exactly one statement: no semicolon may remain once the trailing one is gone.
    if ";" in body:
        raise UnsafeSQLError("only a single statement is allowed")

    first = body.split(None, 1)[0].lower() if body.split() else ""
    if first not in ("select", "with"):
        raise UnsafeSQLError(f"only SELECT/WITH queries are allowed, got '{first}'")

    for kw in _FORBIDDEN:
        if re.search(rf"\b{kw}\b", body, re.IGNORECASE):
            raise UnsafeSQLError(f"forbidden keyword '{kw}' -- this assistant is read-only")

    return sql
