"""Tests for the csv_glossary connector, with tmp files only."""

import os

import pytest

from unitycatalog.knowledge.connectors.csv_glossary import CsvGlossaryConnector
from unitycatalog.knowledge.connectors.framework import sync
from unitycatalog.knowledge.testing import FakeKnowledgeServer

GLOSSARY = """term,definition,synonyms,tables
Gross bookings,"The total value booked","gross bookings;total bookings",acme.sales.orders;acme.sales.payments
Net revenue,Revenue after refunds,,
Broken,,
,dangling term,,
Gross bookings,second meaning,,
Last term,a definition,,
"""


@pytest.fixture
def glossary(tmp_path):
    path = tmp_path / "glossary.csv"
    path.write_text(GLOSSARY, encoding="utf-8")
    os.utime(path, (1000000000, 1000000000))
    return path


def connector(path):
    return CsvGlossaryConnector.from_options(path=str(path))


def test_one_snippet_per_row(glossary):
    (item, *_) = connector(glossary).items()
    assert item.external_id == "term/Gross bookings"
    assert item.display_name == "Gross bookings"
    assert item.body == "The total value booked"
    assert item.synonyms == ["gross bookings", "total bookings"]
    assert item.asset_links == [
        {
            "category": "RELATED_ASSETS",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme.sales.orders",
        },
        {
            "category": "RELATED_ASSETS",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme.sales.payments",
        },
    ]


def test_rows_without_tables_have_no_links(glossary):
    items = {item.external_id: item for item in connector(glossary).items()}
    assert items["term/Net revenue"].asset_links is None
    assert items["term/Net revenue"].synonyms is None


def test_the_files_mtime_is_the_source_update_time(glossary):
    items = connector(glossary).items()
    assert items
    assert all(item.source_update_time == "2001-09-09T01:46:40Z" for item in items)


def test_rows_that_cannot_be_a_snippet_are_skipped_with_reasons(glossary):
    csv_connector = connector(glossary)
    items = csv_connector.items()
    assert [item.external_id for item in items] == [
        "term/Gross bookings",
        "term/Net revenue",
        "term/Last term",
    ]
    assert csv_connector.skipped == [
        ("term/Broken", "no definition"),
        ("row 5", "no term"),
        ("term/Gross bookings", "duplicate of an earlier row (row 6)"),
    ]


def test_a_missing_header_column_is_an_error(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("term,synonyms\nx,y\n")
    with pytest.raises(ValueError, match="missing the columns"):
        connector(path).items()


def test_a_bom_and_padded_semicolon_cells_are_handled(tmp_path):
    path = tmp_path / "bom.csv"
    path.write_bytes(
        "﻿term,definition,synonyms,tables\nGross bookings,Total, one;two ,a.b.c\n".encode()
    )
    (item, *_) = connector(path).items()
    assert item.external_id == "term/Gross bookings"
    assert item.synonyms == ["one", "two"]
    assert [link["asset_id"] for link in item.asset_links] == ["a.b.c"]


def test_the_path_option_is_required():
    with pytest.raises(ValueError, match="path option is required"):
        CsvGlossaryConnector.from_options()
    missing = CsvGlossaryConnector.from_options(path="/no/such/file.csv")
    with pytest.raises(OSError):
        missing.items()


def test_rows_sync_through_the_framework(glossary):
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Glossary")["name"]
    summary = sync(client, source, connector(glossary))
    assert summary.counts["CREATED"] == 3
    assert sorted(fake.source_snippets(source)) == [
        "term/Gross bookings",
        "term/Last term",
        "term/Net revenue",
    ]


def test_headers_match_case_and_whitespace_insensitively(tmp_path):
    path = tmp_path / "glossary.csv"
    path.write_text(' Term , DEFINITION, Synonyms , Tables\nX,"Y","one; one","a.b.c; a.b.c"\n')
    (item, *_) = connector(path).items()
    assert item.external_id == "term/X"
    assert item.body == "Y"
    # Synonyms and tables are deduplicated, keeping the first of each.
    assert item.synonyms == ["one"]
    assert [link["asset_id"] for link in item.asset_links] == ["a.b.c"]
