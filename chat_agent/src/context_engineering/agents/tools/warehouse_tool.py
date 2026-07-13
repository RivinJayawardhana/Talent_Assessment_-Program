"""Warehouse Tool — read-only text-to-SQL over a DuckDB star schema.

The analyst agent's single tool. Exposes ``dispatch(action, params)``: given a
natural-language question it builds a schema catalogue, asks the LLM for one SQL
statement, runs it against the Inside Airbnb DuckDB warehouse, and returns the
rows as text for the LLM to interpret.

Read-only by construction: the connection is opened read_only, and a guard
rejects anything that isn't a single SELECT before the database sees it.
"""

from __future__ import annotations

import os
import re
from typing import Any, Dict, Optional

import duckdb


class WarehouseTool:
    WRITE_ACTIONS: set = set()          # read-only: nothing to confirm
    CONFIRM_KEYS = ()

    # SQL that must never run from the assistant.
    _FORBIDDEN = (
        "insert", "update", "delete", "merge", "create", "drop", "alter",
        "truncate", "attach", "detach", "copy", "export", "import", "install",
        "load", "pragma", "set", "call", "vacuum", "checkpoint",
    )

    # Domain rules the model can't infer from column names. This is the
    # DATA_DICTIONARY distilled into a system prompt.
    _SEMANTICS = (
        "Dialect: DuckDB. Schemas: mart (query-ready views), warehouse (star "
        "schema), meta (audit trail). ALWAYS query mart.* views. "
        "IMPORTANT: mart.* views are DENORMALISED — answer from a SINGLE mart "
        "view with NO JOIN whenever possible. mart.listing_master alone already "
        "has city_slug, currency, room_type, property_category, ward, "
        "price_per_night, occupancy_rate, review_scores_rating, number_of_reviews, "
        "host_tenure_years and more — so most questions are just "
        "`SELECT ... FROM mart.listing_master WHERE ... GROUP BY ...` with no join. "
        "Do NOT introduce table aliases unless you actually join; if you use an "
        "alias, every column must reference an alias you DEFINED (no T2 without a "
        "`... AS T2`). Do NOT join to dimension tables and do NOT use any '*_key' "
        "columns; use only column names that appear in the TABLES list below, "
        "exactly as written. "
        "Rules: use price_per_night from mart views (average-monthly quotes "
        "already excluded); ALWAYS put currency in GROUP BY for any price "
        "aggregate (cities aren't converted); the calendar has no price — "
        "occupancy comes from mart.listing_occupancy; aggregate calendar only "
        "over is_in_canonical_window. Key views: mart.listing_master, "
        "mart.neighbourhood_agg, mart.outlier, mart.host_concentration. Return "
        "ONE read-only SELECT with a LIMIT <= 200 unless it is an aggregate."
    )

    def __init__(self, llm: Any = None, db_path: Optional[str] = None) -> None:
        self.llm = llm                  # a LangChain chat model (from llm_provider)
        self.db_path = db_path or os.getenv("WAREHOUSE_DB_PATH", "lake/ia.duckdb")

    # ── connection ────────────────────────────────────────────────
    def _con(self) -> duckdb.DuckDBPyConnection:
        # read_only: a write cannot execute even if the guard were bypassed.
        con = duckdb.connect(self.db_path, read_only=True)
        # Resolve unqualified table names (the model sometimes omits the schema,
        # writing `dim_city` instead of `warehouse.dim_city`). search_path lets
        # those resolve; mart first so query-ready views win on any name clash.
        try:
            con.execute("SET search_path='mart,warehouse,meta'")
        except Exception:  # noqa: BLE001 — non-fatal; qualified names still work
            pass
        return con

    # ── guard ─────────────────────────────────────────────────────
    def _guard(self, sql: str) -> str:
        body = re.sub(r"/\*.*?\*/", " ", re.sub(r"--[^\n]*", " ", sql), flags=re.DOTALL)
        body = body.strip().rstrip(";").strip()
        if ";" in body:
            raise ValueError("only a single statement is allowed")
        first = (body.split(None, 1)[0].lower() if body.split() else "")
        if first not in ("select", "with"):
            raise ValueError(f"only SELECT/WITH allowed, got '{first}'")
        for kw in self._FORBIDDEN:
            if re.search(rf"\b{kw}\b", body, re.IGNORECASE):
                raise ValueError(f"forbidden keyword '{kw}' — this tool is read-only")
        return sql

    # ── schema catalogue ──────────────────────────────────────────
    def _catalogue(self) -> str:
        rows = self._con().execute("""
            SELECT table_schema, table_name, column_name
            FROM information_schema.columns
            WHERE table_schema IN ('mart', 'warehouse', 'meta')
            ORDER BY table_schema, table_name, ordinal_position
        """).fetchall()
        out, cur, cols = [], None, []
        for sch, tbl, col in rows:
            if (sch, tbl) != cur:
                if cur:
                    out.append(f"{cur[0]}.{cur[1]}({', '.join(cols)})")
                cur, cols = (sch, tbl), []
            cols.append(col)
        if cur:
            out.append(f"{cur[0]}.{cur[1]}({', '.join(cols)})")
        return "\n".join(out)

    # ── available cities ──────────────────────────────────────────
    def _cities(self) -> str:
        """Distinct (city_slug, currency) so the model filters on real values.

        The warehouse is multi-city; without this the model may guess a city
        name's casing/spelling (e.g. 'Antwerp' vs the stored 'antwerp').
        """
        try:
            rows = self._con().execute(
                "SELECT DISTINCT city_slug, currency FROM mart.listing_master "
                "ORDER BY city_slug"
            ).fetchall()
        except Exception:  # noqa: BLE001 — non-fatal; just omit the hint
            return ""
        return ", ".join(f"{slug} ({cur})" for slug, cur in rows)

    # ── NL -> SQL ─────────────────────────────────────────────────
    def _to_sql(self, question: str, prior_error: Optional[str] = None) -> str:
        if self.llm is None:
            raise RuntimeError("no LLM configured for text-to-SQL")
        cities = self._cities()
        cities_line = (
            f"Available cities — filter city_slug on these EXACT values "
            f"(with each city's currency): {cities}\n\n" if cities else ""
        )
        prompt = (
            f"{self._SEMANTICS}\n\nTABLES:\n{self._catalogue()}\n\n"
            f"{cities_line}"
            f"Question: {question}\n\n"
        )
        if prior_error:
            prompt += (
                "A previous attempt failed with this database error:\n"
                f"{prior_error}\n"
                "Return corrected SQL that avoids it. Use ONLY columns that exist "
                "in the TABLES list above.\n\n"
            )
        prompt += "Return ONLY the SQL query, no prose, no code fences."
        raw = self.llm.invoke(prompt)
        text = getattr(raw, "content", str(raw)).strip()
        # strip ```sql fences if the model added them
        text = re.sub(r"^```(?:sql)?|```$", "", text, flags=re.IGNORECASE | re.MULTILINE).strip()
        return text

    # ── execution + formatting ────────────────────────────────────
    def _run(self, sql: str, limit_rows: int = 50) -> str:
        self._guard(sql)
        con = self._con()
        try:
            cur = con.execute(sql)
            cols = [d[0] for d in cur.description]
            rows = cur.fetchmany(limit_rows)
        finally:
            con.close()
        if not rows:
            return f"Query ran, 0 rows.\nSQL: {sql}"
        header = " | ".join(cols)
        body = "\n".join(" | ".join("" if v is None else str(v) for v in r) for r in rows)
        more = f"\n… (showing first {limit_rows})" if len(rows) == limit_rows else ""
        return f"SQL: {sql}\n\n{header}\n{body}{more}"

    # ── dispatch (the contract admin_agent_node calls) ────────────
    def dispatch(self, action: str, params: Dict[str, Any]) -> str:
        params = dict(params or {})
        try:
            if action in ("schema", "list_tables"):
                return "Warehouse tables:\n" + self._catalogue()
            if action == "sql" and params.get("sql"):
                return self._run(params["sql"])
            # default ("query" or anything else): treat params.question as NL
            question = params.get("question") or params.get("query") or ""
            if not question.strip():
                return ("Ask a data question, e.g. 'average price by room type per "
                        "city' or 'which neighbourhood has the highest occupancy'.")
            # Generate SQL and run it, with corrective retries: on any failure
            # (guard rejection or DB error) feed the error back so the model can
            # fix its own SQL. Small models often need 1-2 corrections.
            attempts = 3
            last_error: Optional[str] = None
            for _ in range(attempts):
                sql = self._to_sql(question, prior_error=last_error)
                try:
                    return self._run(sql)
                except Exception as e:  # noqa: BLE001 — feed back and retry
                    last_error = str(e)
            return f"Warehouse query failed after {attempts} attempts: {last_error}"
        except Exception as e:  # noqa: BLE001 — return the error as tool output for the agent to explain
            return f"Warehouse query failed: {e}"
