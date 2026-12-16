"""The ``csv_glossary`` connector: a CSV glossary, one snippet per row.

The file needs a header row with ``term`` and ``definition`` columns;
``synonyms`` and ``tables`` are optional. A row's term becomes the snippet's
``display_name`` and (prefixed with ``term/``) its ``external_id``; its
definition becomes the body. ``synonyms`` and ``tables`` are semicolon-
separated inside their cell, and each table is linked as a RELATED_ASSETS UC
table by its full name. Every snippet carries the file's modification time as
its ``source_update_time``. A row without a term or a definition is skipped and
reported on the connector's ``skipped`` list, as is the second row with a term
already seen in the file.
"""

import csv
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from unitycatalog.knowledge.connectors.framework import (
    Connector,
    SnippetItem,
    clip_utf16,
    rfc3339_utc,
)

TERM = "term"
DEFINITION = "definition"
SYNONYMS = "synonyms"
TABLES = "tables"


@dataclass(frozen=True)
class GlossaryRow:
    """One CSV row, as a snippet item's content."""

    term: str
    definition: str
    synonyms: list[str]
    tables: list[str]


class CsvGlossaryConnector(Connector):
    """Every row of a CSV glossary file, as snippet items."""

    name = "csv_glossary"
    description = (
        "A CSV glossary file with term, definition, synonyms and tables columns: "
        "one snippet per row."
    )

    def __init__(self, path: str | Path | None = None) -> None:
        if path is None:
            raise ValueError("the path option is required: --option path=<file.csv>")
        self.path = Path(path)
        #: (external_id, reason) for every row left out, filled by items().
        self.skipped: list[tuple[str, str]] = []

    @classmethod
    def from_options(cls, path: str | None = None) -> "Connector":
        return cls(path)

    def items(self) -> list[SnippetItem]:
        self.skipped = []
        updated = rfc3339_utc(datetime.fromtimestamp(self.path.stat().st_mtime, UTC))
        return [row_item(row, updated) for row in read_rows(self.path, self.skipped)]


def read_rows(path: Path, skipped: list[tuple[str, str]]) -> list[GlossaryRow]:
    """The glossary's rows, in file order, skipping rows that cannot be a snippet.

    Header names match case- and whitespace-insensitively. Problems are
    appended to ``skipped`` as (term or row number, reason).
    """
    rows: list[GlossaryRow] = []
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        reader.fieldnames = [name.strip().lower() if name else name for name in reader.fieldnames]
        missing = {TERM, DEFINITION} - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"the CSV header is missing the columns {sorted(missing)}")
        seen: set[str] = set()
        for row in reader:
            where = f"row {reader.line_num}"
            term = (row.get(TERM) or "").strip()
            definition = (row.get(DEFINITION) or "").strip()
            if not term:
                skipped.append((where, "no term"))
                continue
            if not definition:
                skipped.append((f"term/{term}", "no definition"))
                continue
            if term in seen:
                skipped.append((f"term/{term}", f"duplicate of an earlier row ({where})"))
                continue
            seen.add(term)
            rows.append(
                GlossaryRow(
                    term=term,
                    definition=definition,
                    synonyms=_deduped(_split(row.get(SYNONYMS))),
                    tables=_deduped(_split(row.get(TABLES))),
                )
            )
    return rows


def row_item(row: GlossaryRow, updated: str) -> SnippetItem:
    return SnippetItem(
        external_id=f"term/{row.term}",
        display_name=clip_utf16(row.term),
        body=row.definition,
        synonyms=list(row.synonyms) if row.synonyms else None,
        asset_links=[
            {"category": "RELATED_ASSETS", "asset_type": "ASSET_TYPE_UC_TABLE", "asset_id": name}
            for name in row.tables
        ]
        or None,
        source_update_time=updated,
    )


def _split(cell: str | None) -> list[str]:
    """The values of a semicolon-separated cell, without empty parts."""
    if not cell:
        return []
    return [part.strip() for part in cell.split(";") if part.strip()]


def _deduped(values: list[str]) -> list[str]:
    """The values without repeats, keeping the first of each."""
    seen: set[str] = set()
    return [value for value in values if not (value in seen or seen.add(value))]
