"""Claude calls: natural language -> SQL, and result -> business answer.

Two model calls per question. The first uses structured outputs so the SQL comes
back as validated JSON, not prose we'd have to scrape. The second is plain text
and carries the same business-interpretation contract as the rest of the app:
say what the number MEANS and what to do, not just what it is.

Default model claude-opus-4-8; override with ANALYST_MODEL. Auth resolves from
ANTHROPIC_API_KEY or an `ant auth login` profile -- we never hardcode a key.
"""

from __future__ import annotations

import json
import os

import anthropic

MODEL = os.environ.get("ANALYST_MODEL", "claude-opus-4-8")

_SQL_SYSTEM = """You are a careful data analyst writing DuckDB SQL against an \
Inside Airbnb warehouse. Given the schema and a question, return the single \
read-only SELECT that answers it. Respect every domain rule in the schema notes \
-- especially comparable-prices-only, currency in GROUP BY, and the canonical \
calendar window. If the question isn't answerable from the schema, return an \
empty sql string and say why in `rationale`."""

_INTERPRET_SYSTEM = """You are a data analyst briefing a decision-maker. Given a \
question, the SQL that answered it, and the result, write 2-4 sentences of plain \
business English. Do not just restate the numbers: say what they MEAN for a host, \
platform operator, or investor, and what action they motivate. Note the currency \
where prices are involved. Be concrete and brief."""

# JSON shape for the SQL step -- guarantees parseable output, no scraping.
_SQL_SCHEMA = {
    "type": "object",
    "properties": {
        "sql": {"type": "string", "description": "one read-only SELECT, or empty if unanswerable"},
        "rationale": {"type": "string", "description": "one line: what it computes, or why not"},
    },
    "required": ["sql", "rationale"],
    "additionalProperties": False,
}


class LLMError(RuntimeError):
    pass


def _client() -> anthropic.Anthropic:
    try:
        return anthropic.Anthropic()
    except Exception as e:  # noqa: BLE001 -- surface any construction/auth issue uniformly
        raise LLMError(str(e)) from e


def _text(resp) -> str:
    return next((b.text for b in resp.content if b.type == "text"), "")


def _call(**kwargs):
    try:
        return _client().messages.create(model=MODEL, **kwargs)
    except anthropic.AuthenticationError as e:
        raise LLMError("No valid Anthropic credentials. Set ANTHROPIC_API_KEY, "
                       "or run `ant auth login`.") from e
    except anthropic.APIError as e:
        raise LLMError(f"Claude API error: {e}") from e


def generate_sql(question: str, schema: str, history: list[dict],
                 prior_error: str | None = None) -> tuple[str, str]:
    """Return (sql, rationale). `prior_error` feeds a failed attempt back for a fix."""
    user = question
    if prior_error:
        user = (f"{question}\n\nThe previous SQL failed with:\n{prior_error}\n"
                f"Return corrected SQL.")
    resp = _call(
        max_tokens=1500,
        system=f"{_SQL_SYSTEM}\n\n{schema}",
        messages=history + [{"role": "user", "content": user}],
        output_config={"format": {"type": "json_schema", "schema": _SQL_SCHEMA}},
    )
    try:
        data = json.loads(_text(resp))
        return data["sql"], data.get("rationale", "")
    except (json.JSONDecodeError, KeyError) as e:
        raise LLMError(f"could not parse the model's SQL response: {e}") from e


def interpret(question: str, sql: str, result_preview: str) -> str:
    resp = _call(
        max_tokens=1200,
        system=_INTERPRET_SYSTEM,
        messages=[{"role": "user", "content":
                   f"Question: {question}\n\nSQL:\n{sql}\n\nResult:\n{result_preview}"}],
    )
    return _text(resp).strip()
