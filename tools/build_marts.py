"""Build the mart views against an already-loaded warehouse, once.

    python -m tools.build_marts                 # default: lake/ia.duckdb
    python -m tools.build_marts lake/ia_view.duckdb

Needed only to patch a warehouse that was loaded BEFORE the mart views were
added to warehouse.py. Going forward, refresh_marts creates them on every run.

Opens read-write, so nothing else may hold the file. Prints what it created --
or the real error, instead of failing silently inside a one-liner.
"""

from __future__ import annotations

import sys

import duckdb

from pipeline import warehouse

path = sys.argv[1] if len(sys.argv) > 1 else "lake/ia.duckdb"
print(f"opening {path} (read-write)")

con = duckdb.connect(path)
try:
    warehouse.build_marts(con)
    marts = [r[0] for r in con.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'mart' ORDER BY table_name").fetchall()]
    print(f"OK. mart views now present: {marts}")
    if "listing_master" not in marts:
        print("WARNING: listing_master missing -- build_marts ran but did not create it.")
finally:
    con.close()
