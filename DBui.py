
import duckdb
con = duckdb.connect("lake/ia_view.duckdb")          # read-write, on the COPY
con.execute("INSTALL ui; LOAD ui; CALL start_ui();")
input("UI at http://localhost:4213 — press Enter to stop\n")