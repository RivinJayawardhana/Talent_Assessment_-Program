"""The analyst loop: schema -> generate SQL -> guard -> execute -> interpret.

Collapsed from the chat_agent supervisor-worker graph to what a DB analyst needs.
One corrective retry (the CRAG idea, minimal): if the SQL errors at the database,
the error is fed back once for a fix before giving up.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import duckdb
import pandas as pd

from data import query
from . import llm, schema
from .guard import UnsafeSQLError, check


@dataclass
class Answer:
    question: str
    sql: str = ""
    rationale: str = ""
    df: pd.DataFrame | None = None
    text: str = ""
    error: str = ""
    tried: list[str] = field(default_factory=list)   # SQL attempts, for transparency


def _preview(df: pd.DataFrame, n: int = 25) -> str:
    """Compact result for the interpretation prompt -- bound the token cost."""
    head = df.head(n).to_string(index=False)
    more = f"\n... ({len(df) - n} more rows)" if len(df) > n else ""
    return f"{len(df)} rows.\n{head}{more}"


def ask(question: str, history: list[dict] | None = None) -> Answer:
    history = history or []
    ans = Answer(question=question)
    ctx = schema.context()
    prior_error = None

    for _ in range(2):                       # initial attempt + one corrective retry
        try:
            sql, ans.rationale = llm.generate_sql(question, ctx, history, prior_error)
        except llm.LLMError as e:
            ans.error = str(e)
            return ans

        if not sql.strip():                  # model declined -- unanswerable question
            ans.text = ans.rationale or "I can't answer that from the available data."
            return ans

        ans.sql = sql
        ans.tried.append(sql)
        try:
            check(sql)                       # read-only gate, before the DB sees it
            ans.df = query(sql)              # executes on the read_only connection
            break
        except UnsafeSQLError as e:
            ans.error = f"Refused unsafe SQL: {e}"
            return ans
        except duckdb.Error as e:
            prior_error = str(e)             # feed the DB error back for one fix
    else:
        ans.error = f"SQL failed after a retry: {prior_error}"
        return ans

    try:
        ans.text = llm.interpret(question, ans.sql, _preview(ans.df))
    except llm.LLMError as e:
        ans.text = "(Returned the data, but the interpretation step failed: " + str(e) + ")"
    return ans
