"""HTTP fetch of Inside Airbnb city drops.

Until now `source_dir` pointed at a local folder and nothing in the pipeline
touched the network. This module adds the `fetch_city_scrape` step the
architecture always described, so a city can be declared as a URL prefix
instead of a path.

Two deliberate choices:

1. **Downloaded files are given non-informative names.** The remote layout puts
   the DETAILED listings at `data/listings.csv.gz` and the SUMMARY listings at
   `visualisations/listings.csv` -- two different schemas, same basename. We
   write them as `data__listings.csv` and `visualisations__listings.csv` and
   let the fingerprint router decide what they are. The names carry no
   authority; they exist only so a human can find the file on disk. [DQ-1]

2. **The download cache is keyed on (city, scrape_date), and a completed file
   is never re-fetched.** Combined with the sha256 recorded in
   `meta.file_ingest`, a re-run costs one HEAD request per file, not 95 MB.
"""

from __future__ import annotations

import gzip
import hashlib
import shutil
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

CHUNK = 1 << 20
USER_AGENT = "inside-airbnb-pipeline/1.0 (+data-engineering; contact: data-eng@example.com)"

# (remote relative path, local filename). The local names are deliberately
# schema-agnostic -- see module docstring.
REMOTE_FILES: tuple[tuple[str, str], ...] = (
    ("data/listings.csv.gz",                  "data__listings.csv"),
    ("data/calendar.csv.gz",                  "data__calendar.csv"),
    ("data/reviews.csv.gz",                   "data__reviews.csv"),
    ("visualisations/listings.csv",           "visualisations__listings.csv"),
    ("visualisations/reviews.csv",            "visualisations__reviews.csv"),
    ("visualisations/neighbourhoods.csv",     "neighbourhoods.csv"),
    # not a CSV; read directly by tasks.load_geometries, so keep the exact name
    ("visualisations/neighbourhoods.geojson", "neighbourhoods.geojson"),
)


class FetchError(RuntimeError):
    pass


@dataclass(frozen=True)
class FetchResult:
    local_path: Path
    url: str
    bytes_downloaded: int
    from_cache: bool


def _request(url: str, method: str = "GET") -> urllib.request.Request:
    return urllib.request.Request(url, method=method, headers={"User-Agent": USER_AGENT})


def remote_size(url: str, *, timeout: int = 30) -> int:
    with urllib.request.urlopen(_request(url, "HEAD"), timeout=timeout) as r:
        return int(r.headers.get("Content-Length", 0))


def _download(url: str, dest: Path, *, decompress: bool, timeout: int = 300) -> int:
    """Stream to a temp file, decompress if needed, then atomically rename.

    The rename is what makes the cache safe: a partially downloaded file never
    has the final name, so an interrupted run cannot poison the next one.
    """
    tmp = dest.with_suffix(dest.suffix + ".part")
    n = 0
    try:
        with urllib.request.urlopen(_request(url), timeout=timeout) as resp:
            if resp.status != 200:
                raise FetchError(f"{url} -> HTTP {resp.status}")
            opener = gzip.GzipFile(fileobj=resp) if decompress else resp
            with tmp.open("wb") as out:
                while chunk := opener.read(CHUNK):
                    out.write(chunk)
                    n += len(chunk)
    except urllib.error.HTTPError as e:
        tmp.unlink(missing_ok=True)
        raise FetchError(f"{url} -> HTTP {e.code} {e.reason}") from e
    except urllib.error.URLError as e:
        tmp.unlink(missing_ok=True)
        raise FetchError(f"{url} -> {e.reason}") from e

    tmp.replace(dest)
    return n


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(CHUNK):
            h.update(chunk)
    return h.hexdigest()


def fetch_city_scrape(cfg, city, *, force: bool = False) -> Path:
    """Materialise a remote city drop into a local directory. Returns that dir.

    Idempotent: a file already present is left alone unless `force`.
    """
    if not city.source_url:
        raise FetchError(f"city {city.slug!r} has no source_url")
    if not city.scrape_date:
        raise FetchError(f"city {city.slug!r} has source_url but no scrape_date")

    base = city.source_url.rstrip("/") + "/" + city.scrape_date
    dest_dir = cfg.download_dir / f"city={city.slug}" / city.scrape_date
    dest_dir.mkdir(parents=True, exist_ok=True)

    for remote_rel, local_name in REMOTE_FILES:
        dest = dest_dir / local_name
        if dest.exists() and not force:
            continue
        url = f"{base}/{remote_rel}"
        _download(url, dest, decompress=remote_rel.endswith(".gz"))

    return dest_dir


def probe_city_scrape(city) -> list[tuple[str, int]]:
    """HEAD every remote file. Used by a freshness sensor / dry run."""
    base = city.source_url.rstrip("/") + "/" + city.scrape_date
    out = []
    for remote_rel, _ in REMOTE_FILES:
        url = f"{base}/{remote_rel}"
        out.append((remote_rel, remote_size(url)))
    return out
