"""Configuration loading. Multi-city support lives here and nowhere else. [DQ-7]"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class CityConfig:
    """A city's DECLARED identity.

    `currency` is a declaration, not an observation. The validation layer checks
    the data against it -- derived FROM the data it would agree with whatever it
    was handed.

    It is now the ONLY such declaration. `bbox` was removed, and with it the
    only rule able to tell two same-currency cities apart. See
    `validate.validate_city_identity` for what that costs.
    """
    slug: str
    name: str
    country: str
    currency: str
    timezone: str
    region: str | None = None
    expected_calendar_days: int = 365

    # exactly one of these two must be set
    source_dir: str | None = None      # local drop
    source_url: str | None = None      # https:// prefix, without the date segment
    scrape_date: str | None = None     # required with source_url, e.g. "2026-06-15"

    def __post_init__(self) -> None:
        if bool(self.source_dir) == bool(self.source_url):
            raise ValueError(
                f"city {self.slug!r}: set exactly one of source_dir / source_url")
        if self.source_url and not self.scrape_date:
            raise ValueError(f"city {self.slug!r}: source_url requires scrape_date")

    @property
    def is_remote(self) -> bool:
        return self.source_url is not None


@dataclass(frozen=True)
class PipelineConfig:
    landing_dir: Path
    raw_dir: Path
    staged_dir: Path
    warehouse_path: Path
    download_dir: Path
    reports_dir: Path = Path("lake/reports")
    approve_new_fingerprints: bool = False
    assert_dense_canonical_window: bool = True
    null_pct_drift_warn_pp: float = 20.0
    fk_orphan_max_pct: float = 5.0
    cities: list[CityConfig] = field(default_factory=list)

    def city(self, slug: str) -> CityConfig:
        for c in self.cities:
            if c.slug == slug:
                return c
        raise KeyError(f"city {slug!r} not in cities.yml")

    def resolve_source_dir(self, city: CityConfig) -> Path:
        """Local drop -> the configured path. Remote -> the download cache dir.

        Fetching happens in `ingest.discover_scrapes`, not here; by the time
        anything calls this the files are on disk either way.
        """
        if city.is_remote:
            return self.download_dir / f"city={city.slug}" / city.scrape_date
        p = Path(city.source_dir)
        return p if p.is_absolute() else (PROJECT_ROOT / p).resolve()


def _abs(root: Path, value: str) -> Path:
    p = Path(value)
    return p if p.is_absolute() else (root / p)


def load_config(path: str | Path | None = None, *, root: Path | None = None) -> PipelineConfig:
    root = root or PROJECT_ROOT
    path = Path(path) if path else root / "config" / "cities.yml"
    raw: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))

    p = raw.get("pipeline", {})
    return PipelineConfig(
        landing_dir=_abs(root, p.get("landing_dir", "lake/landing")),
        raw_dir=_abs(root, p.get("raw_dir", "lake/raw")),
        staged_dir=_abs(root, p.get("staged_dir", "lake/staged")),
        warehouse_path=_abs(root, p.get("warehouse_path", "lake/ia.duckdb")),
        download_dir=_abs(root, p.get("download_dir", "lake/downloads")),
        reports_dir=_abs(root, p.get("reports_dir", "lake/reports")),
        approve_new_fingerprints=bool(p.get("approve_new_fingerprints", False)),
        assert_dense_canonical_window=bool(p.get("assert_dense_canonical_window", True)),
        null_pct_drift_warn_pp=float(p.get("null_pct_drift_warn_pp", 20.0)),
        fk_orphan_max_pct=float(p.get("fk_orphan_max_pct", 5.0)),
        cities=[CityConfig(**c) for c in raw.get("cities", [])],
    )
