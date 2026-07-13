"""Landing + raw zones.

Landing is immutable and content-addressed (sha256). Raw is Parquet, 1:1 with
the source rows, every column retained as UTF-8 string -- no casts, no drops.

[DQ-5] All-null columns survive into raw and staged. They are excluded at the
mart boundary via meta.column_availability, never here, because nullity is a
per-city property: `license` is 100% null in Albany and populated in New
Orleans. Dropping on observed nullity would make the warehouse schema a
function of which cities happen to have loaded.
"""

from __future__ import annotations

import gzip
import hashlib
import shutil
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from .schema_registry import FileSchema, classify_dir

CHUNK = 1 << 20


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(CHUNK):
            h.update(chunk)
    return h.hexdigest()


def count_line_hazards(path: Path) -> tuple[int, int]:
    """Return (LF byte count, bare-CR byte count).

    [DQ-6] Recorded ONLY so the divergence from n_records is visible in metadata.
    Never used to parse, slice, or validate the file.

    Two distinct hazards, and they are NOT the same number:
      * listings.csv -- 679 LF bytes for 490 records => 188 newlines embedded
        inside quoted `description` / `host_about` / `amenities` fields. `wc -l`,
        `split`, `head` all corrupt it.
      * reviews.csv  -- 29,047 LF bytes for 29,046 records => ZERO embedded LF,
        but 149 BARE CR bytes (no following LF) inside quoted `comments`. `wc -l`
        is happy; anything that treats a lone \\r as a terminator (Python text
        mode, old Mac-style readers) is not.
    """
    lf = cr = crlf = 0
    prev = b""
    with path.open("rb") as fh:
        while chunk := fh.read(CHUNK):
            window = prev + chunk
            lf += chunk.count(b"\n")
            cr += chunk.count(b"\r")
            crlf += window.count(b"\r\n")
            prev = chunk[-1:]
    return lf, cr - crlf


def count_physical_lines(path: Path) -> int:
    """LF-byte count -- i.e. exactly what `wc -l` reports."""
    return count_line_hazards(path)[0]


def read_csv_strict(path: Path) -> pl.DataFrame:
    """The ONLY sanctioned way to read a source CSV.

    [DQ-6] Fields carry embedded newlines inside quotes (listings.csv: 679
    physical lines / 490 records; reviews.csv: 29,196 / 29,046). A real CSV
    parser is mandatory. `infer_schema_length=0` forces every column to String
    so raw is a faithful, lossless copy -- typing happens in `clean`.

    [DQ-6] `listings.csv` also carries 188 newlines embedded inside quoted
    fields (679 LF bytes / 490 records) and `reviews.csv` carries 149 bare CR
    bytes inside quoted comments. See `count_line_hazards`.

    NOTE ON NULL COERCION -- deliberate, and the reason we do not use pandas here.
    `pandas.read_csv` applies a global `na_values` list that maps the literal
    strings "N/A", "n/a", "NA", "None", "null", "" (and 13 more) to NaN.
    Against this dataset that silently destroys real data: all 8 reviews whose
    text a guest actually typed as "N/A"/"n/a"/"NA" become null comments, and
    `host_verifications` -- which contains the literal 4-character string "None"
    in all 490 rows, a scraper serialisation artifact -- becomes
    indistinguishable from a genuinely empty column.

    So: NO global null list. Only a quoted empty field is null. Sentinel
    handling is per-column and explicit, in `transform.normalize_sentinels`.
    """
    return pl.read_csv(
        path,
        infer_schema_length=0,   # all columns -> String
        quote_char='"',
        null_values=None,        # <- no global coercion; see docstring
        missing_utf8_is_empty_string=False,
        try_parse_dates=False,
        truncate_ragged_lines=False,
        ignore_errors=False,
    )


@dataclass(frozen=True)
class DiscoveredScrape:
    city_slug: str
    scrape_id: int
    source_dir: Path
    files: dict[str, FileSchema]

    def as_dict(self) -> dict:
        """XCom-serialisable payload for .expand_kwargs()."""
        return {
            "city_slug": self.city_slug,
            "scrape_id": self.scrape_id,
            "source_dir": str(self.source_dir),
        }


def peek_scrape_id(listings_detailed: Path) -> int:
    """Read scrape_id from row 1 with a CSV parser. [DQ-1] [DQ-6]

    scrape_id lives only in the detailed listings file, which is the file the
    fingerprint router resolved -- not the one named `listings(detailed).csv`.
    """
    df = pl.read_csv(listings_detailed, n_rows=1, infer_schema_length=0)
    return int(df["scrape_id"][0])


def discover_scrapes(cfg, cities=None, *, fetch: bool = True) -> list[DiscoveredScrape]:
    """Enumerate every (city, scrape_id) available at source.

    A city declared with `source_url` is downloaded into the local cache first
    (idempotent -- an already-present file is not re-fetched). A city declared
    with `source_dir` is read in place. Either way, everything downstream sees
    a plain local directory.
    """
    out: list[DiscoveredScrape] = []
    for city in cities or cfg.cities:
        if city.is_remote and fetch:
            from .fetch import fetch_city_scrape
            fetch_city_scrape(cfg, city)

        src = cfg.resolve_source_dir(city)
        if not src.exists():
            continue
        files = classify_dir(src)                      # entity resolution, filename-blind
        scrape_id = peek_scrape_id(files["listings_detailed"].path)
        out.append(DiscoveredScrape(city.slug, scrape_id, src, files))
    return out


def land_file(cfg, city_slug: str, scrape_id: int, fs: FileSchema) -> tuple[Path, str, int]:
    """Copy to the immutable, content-addressed landing zone. Returns (uri, sha, bytes)."""
    sha = sha256_file(fs.path)
    dest_dir = cfg.landing_dir / f"city={city_slug}" / f"scrape_id={scrape_id}"
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / f"{sha}.csv.gz"

    if not dest.exists():                              # content-addressed => write once
        tmp = dest.with_suffix(".tmp")
        with fs.path.open("rb") as src_fh, gzip.open(tmp, "wb") as dst_fh:
            shutil.copyfileobj(src_fh, dst_fh, CHUNK)
        tmp.replace(dest)

    return dest, sha, fs.path.stat().st_size


def land_to_raw(cfg, city_slug: str, scrape_id: int, fs: FileSchema,
                *, airflow_run_id: str | None) -> tuple[Path, int, int, int]:
    """Write the raw Parquet partition. Returns (path, n_records, n_lf, n_bare_cr)."""
    df = read_csv_strict(fs.path)
    n_lines, n_bare_cr = count_line_hazards(fs.path)

    df = df.with_columns(
        pl.lit(datetime.now(timezone.utc).replace(tzinfo=None)).alias("_ingest_ts"),
        pl.lit(fs.source_filename).alias("_source_file"),      # recorded, not trusted
        pl.lit(sha256_file(fs.path)).alias("_source_sha256"),
        pl.lit(fs.schema_fingerprint).alias("_schema_fingerprint"),
        pl.int_range(pl.len(), dtype=pl.Int64).alias("_row_ordinal"),
        pl.lit(airflow_run_id or "local").alias("_airflow_run_id"),
    )

    out_dir = cfg.raw_dir / f"city={city_slug}" / f"scrape_id={scrape_id}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{fs.entity}.parquet"
    df.write_parquet(out_path)
    return out_path, df.height, n_lines, n_bare_cr


def read_raw(cfg, city_slug: str, scrape_id: int, entity: str) -> pl.DataFrame:
    path = cfg.raw_dir / f"city={city_slug}" / f"scrape_id={scrape_id}" / f"{entity}.parquet"
    return pl.read_parquet(path)


def write_staged(cfg, city_slug: str, scrape_id: int, name: str, df: pl.DataFrame) -> Path:
    out_dir = cfg.staged_dir / f"city={city_slug}" / f"scrape_id={scrape_id}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{name}.parquet"
    df.write_parquet(out_path)
    return out_path
