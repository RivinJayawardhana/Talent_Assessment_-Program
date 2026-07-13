"""Schema fingerprinting and entity resolution.

[DQ-1] The source files are mislabelled: `listings.csv` carries the 90-column
DETAILED schema and `listings(detailed).csv` carries the 19-column SUMMARY
schema. Filenames are therefore RECORDED as metadata and NEVER used to route.

We route on marker-column presence rather than column count. Column count is a
fragile discriminator: the Albany scrape has 90 detailed columns, the published
Inside Airbnb dictionary describes ~75, and older vintages differ again. A rule
like `ncols > 50 -> detailed` happens to work today and silently misroutes a
2023 scrape. `scrape_id` exists in every detailed vintage and in no summary
vintage, so presence beats arity.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path

import polars as pl


class UnknownSchemaError(RuntimeError):
    """Raised when a file matches no registered entity rule.

    Deliberately fatal: guessing is how mislabelled data reaches a warehouse.
    """


@dataclass(frozen=True)
class EntityRule:
    entity: str
    required: frozenset[str]
    forbidden: frozenset[str] = frozenset()

    def matches(self, columns: set[str]) -> bool:
        return self.required <= columns and not (self.forbidden & columns)


# Ordered most-specific first. The first match wins.
ENTITY_RULES: tuple[EntityRule, ...] = (
    EntityRule(
        "listings_detailed",
        required=frozenset({"id", "scrape_id", "last_scraped", "listing_url"}),
    ),
    EntityRule(
        "listings_summary",
        required=frozenset({"id", "name", "host_id", "room_type", "price"}),
        forbidden=frozenset({"scrape_id"}),
    ),
    EntityRule(
        "calendar",
        required=frozenset({"listing_id", "date", "available"}),
    ),
    EntityRule(
        "reviews_detailed",
        required=frozenset({"listing_id", "id", "date", "reviewer_id", "comments"}),
    ),
    EntityRule(
        "reviews_summary",
        required=frozenset({"listing_id", "date"}),
        forbidden=frozenset({"id", "comments", "available"}),
    ),
    EntityRule(
        "neighbourhoods",
        required=frozenset({"neighbourhood"}),
        forbidden=frozenset({"id", "listing_id"}),
    ),
)

# Entities the warehouse actually consumes. `*_summary` files are exact
# projections of their detailed counterparts (verified: reviews_summary is a
# row-for-row projection of reviews_detailed; listings_summary rounds price to
# whole dollars). We ingest them for lineage completeness but never load them.
CANONICAL_ENTITIES = ("listings_detailed", "calendar", "reviews_detailed", "neighbourhoods")
REDUNDANT_ENTITIES = ("listings_summary", "reviews_summary")


@dataclass(frozen=True)
class FileSchema:
    path: Path
    source_filename: str
    entity: str
    columns: tuple[str, ...]
    n_columns: int
    schema_fingerprint: str


def fingerprint(columns: list[str] | tuple[str, ...]) -> str:
    """Stable 12-hex-char digest of the column SET (order-insensitive)."""
    payload = ",".join(sorted(columns)).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:12]


def read_header(path: Path) -> tuple[str, ...]:
    """Read column names using a real CSV parser.

    [DQ-6] Fields contain embedded newlines inside quotes (listings.csv spans
    679 physical lines for 490 records). Never `head -1`, never `split`.
    """
    df = pl.read_csv(path, n_rows=1, infer_schema_length=0)
    return tuple(df.columns)


def resolve_entity(columns: tuple[str, ...]) -> str:
    colset = set(columns)
    for rule in ENTITY_RULES:
        if rule.matches(colset):
            return rule.entity
    raise UnknownSchemaError(
        f"No entity rule matches columns {sorted(colset)[:8]}… "
        f"({len(colset)} cols, fingerprint={fingerprint(columns)}). "
        "Register the fingerprint in meta_schema_registry before loading."
    )


def classify_file(path: Path) -> FileSchema:
    """Resolve one CSV to an entity by fingerprint, ignoring its filename."""
    columns = read_header(path)
    return FileSchema(
        path=path,
        source_filename=path.name,  # recorded, never trusted
        entity=resolve_entity(columns),
        columns=columns,
        n_columns=len(columns),
        schema_fingerprint=fingerprint(columns),
    )


def classify_dir(source_dir: Path) -> dict[str, FileSchema]:
    """Map every *.csv in a drop directory to its resolved entity.

    Raises on duplicate entities so a stray copy of a file cannot silently
    shadow the real one.
    """
    found: dict[str, FileSchema] = {}
    for csv_path in sorted(source_dir.glob("*.csv")):
        fs = classify_file(csv_path)
        if fs.entity in found:
            raise UnknownSchemaError(
                f"Two files resolve to entity {fs.entity!r}: "
                f"{found[fs.entity].source_filename!r} and {fs.source_filename!r}"
            )
        found[fs.entity] = fs

    missing = [e for e in CANONICAL_ENTITIES if e not in found]
    if missing:
        raise UnknownSchemaError(f"{source_dir}: missing required entities {missing}")
    return found
