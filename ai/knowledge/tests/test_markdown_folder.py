"""Tests for the markdown_folder connector, with tmp folders and the repo's wiki."""

import os
from pathlib import Path

import pytest

from unitycatalog.knowledge.connectors.framework import SnippetItem, sync
from unitycatalog.knowledge.connectors.markdown_folder import (
    MarkdownFolderConnector,
    read_document,
    read_documents,
)
from unitycatalog.knowledge.testing import FakeKnowledgeServer

WIKI_PAGE = """+++
title = "Orders to customers"
tables = ["acme.sales.orders", "acme.sales.customers"]
synonyms = ["order join"]
updated = 2026-11-30T00:00:00Z
+++

# Orders to customers

The preamble text names no table.

## Join rule

Join through `acme.sales.orders.customer_id`; also see `sales.link` and `not a table`.

## Care

Never join `acme.sales.refunds` here.
"""


@pytest.fixture
def wiki(tmp_path):
    (tmp_path / "joins").mkdir()
    page = tmp_path / "joins" / "orders-to-customers.md"
    page.write_text(WIKI_PAGE)
    return tmp_path, page


def connector(root, **options):
    return MarkdownFolderConnector.from_options(root=str(root), **options)


def test_one_snippet_per_section(wiki):
    root, _ = wiki
    items = connector(root).items()
    assert [(item.external_id, item.display_name) for item in items] == [
        ("joins/orders-to-customers", "Orders to customers"),
        ("joins/orders-to-customers#Join rule", "Join rule"),
        ("joins/orders-to-customers#Care", "Care"),
    ]
    preamble, join_rule, care = items
    assert preamble.body == "The preamble text names no table."
    # A section snippet opens with its document title and heading as context.
    assert join_rule.body == (
        "Orders to customers > Join rule\n\n"
        "Join through `acme.sales.orders.customer_id`; also see `sales.link` and `not a table`."
    )
    assert care.body == "Orders to customers > Care\n\nNever join `acme.sales.refunds` here."


def test_front_matter_tables_and_backticked_full_names_are_linked(wiki):
    root, _ = wiki
    _, join_rule, care = connector(root).items()
    assert join_rule.asset_links == [
        {
            "category": "RELATED_ASSETS",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme.sales.orders",
        },
        {
            "category": "RELATED_ASSETS",
            "asset_type": "ASSET_TYPE_UC_TABLE",
            "asset_id": "acme.sales.customers",
        },
    ]
    # The front-matter tables apply to every snippet; a backticked full name adds its own.
    assert [link["asset_id"] for link in care.asset_links] == [
        "acme.sales.orders",
        "acme.sales.customers",
        "acme.sales.refunds",
    ]


def test_a_document_without_sections_is_one_snippet(tmp_path):
    (tmp_path / "notes.md").write_text("A bare page with `a.b.c` in it.\n")
    (item,) = connector(tmp_path).items()
    assert item.external_id == "notes"
    assert item.display_name == "notes"  # the file stem, with no heading
    assert item.body == "A bare page with `a.b.c` in it."
    assert [link["asset_id"] for link in item.asset_links] == ["a.b.c"]


def test_display_name_comes_from_the_title_the_heading_or_the_stem(tmp_path):
    (tmp_path / "a.md").write_text('+++\ntitle = "From front matter"\n+++\n\nBody.\n')
    (tmp_path / "b.md").write_text("# From the heading\n\nBody.\n")
    (tmp_path / "c.md").write_text("Body.\n")
    items = {item.external_id: item.display_name for item in connector(tmp_path).items()}
    assert items == {
        "a": "From front matter",
        "b": "From the heading",
        "c": "c",
    }


def test_synonyms_and_updated_are_carried(wiki):
    root, page = wiki
    (item, *_) = connector(root).items()
    assert item.synonyms == ["order join"]
    assert item.source_update_time == "2026-11-30T00:00:00Z"


def test_the_files_mtime_is_used_without_an_updated_key(tmp_path):
    page = tmp_path / "p.md"
    page.write_text("Body.\n")
    os.utime(page, (1000000000, 1000000000))
    (item, *_) = connector(tmp_path).items()
    assert item.source_update_time == "2001-09-09T01:46:40Z"


def test_base_url_adds_a_source_link(wiki):
    root, _ = wiki
    items = connector(root, base_url="https://wiki.example/pages/").items()
    doc_url = "https://wiki.example/pages/joins/orders-to-customers"
    for item in items:
        # Every section of the document comes from that one page.
        assert item.asset_links[0] == {
            "category": "SOURCE",
            "asset_type": "ASSET_TYPE_EXTERNAL_URL",
            "asset_id": doc_url,
        }


def test_without_base_url_there_is_no_url_link(wiki):
    root, _ = wiki
    assert all(
        link["asset_type"] != "ASSET_TYPE_EXTERNAL_URL"
        for item in connector(root).items()
        for link in item.asset_links
    )


def test_a_repeated_heading_gets_a_unique_external_id(tmp_path):
    (tmp_path / "p.md").write_text("## Same\n\ntext\n\n## Same\n\nmore\n")
    items = connector(tmp_path).items()
    assert [item.external_id for item in items] == ["p#Same", "p#Same (2)"]


def test_unknown_front_matter_keys_are_ignored(tmp_path):
    # A wiki export may carry anything; only the known keys are read or
    # validated, and headline is one of the known ones (it names the page).
    (tmp_path / "p.md").write_text(
        '+++\nkind = "JOIN_HINT"\ncardinality = "MANY_TO_ONE"\n'
        'headline = "The old title"\n+++\n\nBody.\n'
    )
    (item, *_) = connector(tmp_path).items()
    assert item.display_name == "The old title"
    assert item.body == "Body."


def test_invalid_front_matter_is_skipped_with_a_reason(tmp_path):
    (tmp_path / "unclosed.md").write_text("+++\ntitle = 'x'\n")
    (tmp_path / "bad-toml.md").write_text("+++\ntitle =\n+++\n\nBody.\n")
    (tmp_path / "bad-tables.md").write_text('+++\ntables = "one"\n+++\n\nBody.\n')
    (tmp_path / "bad-updated.md").write_text("+++\nupdated = 'not a time'\n+++\n\nBody.\n")
    connector_instance = connector(tmp_path)
    assert connector_instance.items() == []
    assert [external_id for external_id, _ in connector_instance.skipped] == [
        "bad-tables",
        "bad-toml",
        "bad-updated",
        "unclosed",
    ]
    assert all(
        reason.startswith("cannot read the document:") for _, reason in connector_instance.skipped
    )


def test_symlinks_are_skipped(wiki):
    root, _ = wiki
    (root / "linked.md").symlink_to(root / "joins" / "orders-to-customers.md")
    connector_instance = connector(root)
    assert len(connector_instance.items()) == 3
    assert ("linked", "symlink skipped") in connector_instance.skipped


def test_the_root_option_is_required():
    with pytest.raises(ValueError, match="root option is required"):
        MarkdownFolderConnector.from_options()
    with pytest.raises(ValueError, match="not a folder"):
        MarkdownFolderConnector.from_options(root="/no/such/folder")


def test_deeper_headings_stay_in_their_section(tmp_path):
    (tmp_path / "p.md").write_text(
        "## Section\n\nText.\n\n### Deeper\n\nMore `a.b.c`.\n\n## Next\n\nEnd.\n"
    )
    items = {item.external_id: item for item in connector(tmp_path).items()}
    assert set(items) == {"p#Section", "p#Next"}
    # The context is the document title and the section heading; the deeper
    # heading stays in the body and is not part of the path.
    assert items["p#Section"].body == ("p > Section\n\nText.\n\n### Deeper\n\nMore `a.b.c`.")


def test_document_items_syncs_through_the_framework(wiki):
    root, _ = wiki
    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Wiki")["name"]
    summary = sync(client, source, connector(root))
    assert summary.counts["CREATED"] == 3
    assert sorted(fake.source_snippets(source)) == [
        "joins/orders-to-customers",
        "joins/orders-to-customers#Care",
        "joins/orders-to-customers#Join rule",
    ]


def test_read_document_normalizes_the_updated_time(tmp_path):
    page = tmp_path / "p.md"
    page.write_text('+++\nupdated = "2026-11-30T05:00:00+05:00"\n+++\n\nBody.\n')
    assert read_document(page, "p").updated == "2026-11-30T00:00:00Z"


def test_items_are_snippet_items(wiki):
    root, _ = wiki
    assert all(isinstance(item, SnippetItem) for item in connector(root).items())


# M5: headings inside code fences, BOMs, and what counts as a backticked table.


def test_a_heading_inside_a_code_fence_is_not_a_section(tmp_path):
    (tmp_path / "p.md").write_text(
        "## Real section\n\nExample:\n\n```sql\nSELECT 1\n## Not a heading\n```\n\nAfter.\n"
    )
    items = {item.external_id: item for item in connector(tmp_path).items()}
    assert set(items) == {"p#Real section"}
    assert "## Not a heading" in items["p#Real section"].body


def test_a_bom_does_not_break_the_front_matter(tmp_path):
    (tmp_path / "p.md").write_bytes("﻿+++\ntitle = 'Bombed'\n+++\n\nBody.\n".encode("utf-8"))
    (item, *_) = connector(tmp_path).items()
    assert item.display_name == "Bombed"
    assert item.body == "Body."


def test_all_numeric_dotted_names_are_not_tables(tmp_path):
    (tmp_path / "p.md").write_text("Use `v1.2.3` and `1.2.3`, not `a.b.c`.\n")
    (item, *_) = connector(tmp_path).items()
    assert [link["asset_id"] for link in item.asset_links] == ["a.b.c"]


def test_backtick_table_linking_can_be_turned_off(tmp_path):
    (tmp_path / "p.md").write_text("Use `a.b.c` freely.\n")
    on = MarkdownFolderConnector.from_options(root=str(tmp_path))
    off = MarkdownFolderConnector.from_options(root=str(tmp_path), backtick_tables="false")
    assert [link["asset_id"] for link in on.items()[0].asset_links] == ["a.b.c"]
    assert off.items()[0].asset_links is None
    with pytest.raises(ValueError, match="backtick_tables"):
        MarkdownFolderConnector.from_options(root=str(tmp_path), backtick_tables="maybe")


# The wiki's titles, SQL and joins stay in the snippets.


def test_title_headline_and_stem_fallback(tmp_path):
    (tmp_path / "a.md").write_text('+++\ntitle = "From title"\n+++\n\nBody.\n')
    (tmp_path / "b.md").write_text('+++\nheadline = "From headline"\n+++\n\nBody.\n')
    (tmp_path / "c.md").write_text("# From heading\n\nBody.\n")
    (tmp_path / "d.md").write_text("Body.\n")
    items = {item.external_id: item.display_name for item in connector(tmp_path).items()}
    assert items == {
        "a": "From title",
        "b": "From headline",
        "c": "From heading",
        "d": "d",
    }


def test_sql_front_matter_renders_as_a_fenced_block(tmp_path):
    page = (
        '+++\nheadline = "Net revenue"\ntables = ["a.b.c"]\n\n'
        '[sql]\nalias = "net_revenue"\nexpression = """\n'
        "SELECT SUM(amount)\n  FROM a.b.c\n" + '"""' + "\n+++\n\nThe prose definition.\n"
    )
    (tmp_path / "metric.md").write_text(page)
    (item, *_) = connector(tmp_path).items()
    assert item.display_name == "Net revenue"
    assert item.body == (
        "The prose definition.\n\n`net_revenue`:\n\n```sql\nSELECT SUM(amount)\n  FROM a.b.c\n```"
    )


def test_sql_front_matter_accepts_a_plain_string(tmp_path):
    (tmp_path / "rule.md").write_text(
        '+++\nheadline = "Completed orders only"\n[sql]\n'
        "expression = \"status = 'COMPLETED'\"\n+++\n\nProse.\n"
    )
    (item, *_) = connector(tmp_path).items()
    assert item.body == "Prose.\n\n```sql\nstatus = 'COMPLETED'\n```"


def test_join_front_matter_renders_keys_as_a_condition(tmp_path):
    (tmp_path / "join.md").write_text(
        '+++\nheadline = "Refunds to orders"\n\n'
        '[join]\nleft = "a.b.refunds"\nright = "a.b.orders"\n'
        'keys = [{ left = "order_id", right = "order_id" }]\n'
        'cardinality = "MANY_TO_ONE"\n+++\n\nProse.\n'
    )
    (item, *_) = connector(tmp_path).items()
    condition = "a.b.refunds.order_id = a.b.orders.order_id"
    assert item.body == (
        f"Prose.\n\nJoin a.b.refunds to a.b.orders (MANY_TO_ONE) on {condition}.\n\n"
        f"```sql\na.b.refunds JOIN a.b.orders ON {condition}\n```"
    )


def test_join_front_matter_accepts_an_explicit_condition(tmp_path):
    (tmp_path / "join.md").write_text(
        '+++\nheadline = "Join"\n[join]\nleft = "a.b.l"\nright = "a.b.r"\n'
        'condition = "l.x = r.y AND l.z > 0"\n+++\n\nProse.\n'
    )
    (item, *_) = connector(tmp_path).items()
    assert "on l.x = r.y AND l.z > 0." in item.body
    assert "```sql\na.b.l JOIN a.b.r ON l.x = r.y AND l.z > 0\n```" in item.body


def test_join_front_matter_without_keys_or_condition_renders_nothing(tmp_path):
    (tmp_path / "join.md").write_text(
        '+++\nheadline = "Join"\n[join]\nleft = "a.b.l"\nright = "a.b.r"\n+++\n\nProse.\n'
    )
    connector_instance = connector(tmp_path)
    (item, *_) = connector_instance.items()
    assert item.body == "Prose."
    assert connector_instance.skipped == [
        ("join", "join front matter has no keys and no condition")
    ]


def test_a_doc_without_assets_yields_a_linkless_snippet(tmp_path):
    (tmp_path / "policy.md").write_text(
        "+++\nheadline = 'Travel policy'\nupdated = 2026-11-30T00:00:00Z\n+++\n\nEconomy only.\n"
    )
    (item, *_) = connector(tmp_path).items()
    assert item.external_id == "policy"
    assert item.display_name == "Travel policy"
    assert item.asset_links is None


def test_a_front_matter_only_doc_yields_its_title_snippet(tmp_path):
    (tmp_path / "only.md").write_text(
        '+++\nheadline = "Only front matter"\n[sql]\nexpression = "1 = 1"\n+++\n'
    )
    (item, *_) = connector(tmp_path).items()
    assert item.display_name == "Only front matter"
    assert item.body == "```sql\n1 = 1\n```"


def test_the_empty_preamble_still_carries_the_front_matter_blocks(tmp_path):
    (tmp_path / "p.md").write_text(
        '+++\nheadline = "H"\n[sql]\nexpression = "1 = 1"\n+++\n\n## Section\n\nText.\n'
    )
    items = connector(tmp_path).items()
    assert [item.external_id for item in items] == ["p", "p#Section"]
    assert items[0].body == "```sql\n1 = 1\n```"


# The real wiki, read from the repository (stack-free).


DEMO_WIKI = Path(__file__).resolve().parents[3] / "examples" / "knowledge-demo" / "wiki"


def test_every_acme_wiki_page_yields_snippets_with_its_knowledge():
    """The 15-page acme wiki keeps every headline, SQL expression and join
    condition, with no repeated external_id, and net-revenue's expression
    names the test-accounts rule with its URL."""
    connector_instance = MarkdownFolderConnector(
        root=DEMO_WIKI, base_url="https://wiki.acme.example"
    )
    items = connector_instance.items()
    assert len(list(DEMO_WIKI.rglob("*.md"))) == 15
    assert len(items) >= 15
    ids = [item.external_id for item in items]
    assert len(set(ids)) == len(ids)
    assert not connector_instance.skipped
    headlines = {
        doc.front_matter["headline"]
        for doc in read_documents(DEMO_WIKI, [])
        if doc.front_matter.get("headline")
    }
    names = {item.display_name for item in items}
    assert headlines <= names
    fenced = "\n```".join(item.body or "" for item in items)
    net_revenue = next(item for item in items if item.external_id == "metrics/net-revenue")
    # The reference is listed in a footer; the body itself stays verbatim.
    assert net_revenue.body.endswith(
        "- rules/test-accounts: Test accounts (https://wiki.acme.example/rules/test-accounts)"
    )
    assert "<test accounts filter from rules/test-accounts, on c>" in net_revenue.body
    for doc in read_documents(DEMO_WIKI, []):
        sql = doc.front_matter.get("sql")
        if isinstance(sql, dict) and sql.get("expression"):
            # Every expression is kept verbatim.
            assert sql["expression"].strip() in fenced
        if isinstance(sql, str) and sql.strip():
            assert sql.strip() in fenced
        join = doc.front_matter.get("join")
        if isinstance(join, dict) and join.get("keys"):
            for pair in join["keys"]:
                condition = f"{join['left']}.{pair['left']} = {join['right']}.{pair['right']}"
                assert condition in fenced


def test_the_document_url_encodes_spaces(tmp_path):
    """Ported from the deleted wiki-connector tests: a page whose path has a
    space gets a percent-encoded URL, not a broken one."""
    (tmp_path / "order notes.md").write_text("+++\nheadline = 'H'\n+++\n\nBody.\n")
    items = MarkdownFolderConnector.from_options(
        root=str(tmp_path), base_url="https://wiki.example/pages"
    ).items()
    (item, *_) = items
    assert item.asset_links[0]["asset_id"] == "https://wiki.example/pages/order%20notes"


# Section context, and references to other documents.


def test_a_bare_path_reference_is_listed_in_a_footer_verbatim(tmp_path):
    (tmp_path / "rules").mkdir()
    (tmp_path / "rules" / "test-accounts.md").write_text(
        "+++\nheadline = 'Test accounts'\n+++,\n\nExclude these.\n".replace("+++,", "+++")
    )
    (tmp_path / "metrics").mkdir()
    (tmp_path / "metrics" / "net-revenue.md").write_text(
        "+++\nheadline = 'Net revenue'\n\n"
        '[sql]\nexpression = "x < <test accounts filter from rules/test-accounts, on c>"\n'
        "+++\n\nUse rules/test-accounts.md and `acme.sales.orders`.\n"
    )
    with_url = MarkdownFolderConnector.from_options(
        root=str(tmp_path), base_url="https://wiki.acme.example"
    )
    (item, *_) = with_url.items()
    # The body is verbatim: it starts with the document body and every path
    # stays as written, including inside the [sql] block.
    doc_body = "Use rules/test-accounts.md and `acme.sales.orders`."
    assert item.body.startswith(doc_body)
    assert "<test accounts filter from rules/test-accounts, on c>" in item.body
    assert item.body.endswith(
        "- metrics/net-revenue: Net revenue\n"
        if False
        else "- rules/test-accounts: Test accounts (https://wiki.acme.example/rules/test-accounts)"
    )
    # Without a base_url: the title, no URL (the [sql] block sits between the
    # prose and the footer).
    (item, *_) = connector(tmp_path).items()
    assert item.body.startswith(doc_body)
    assert item.body.endswith("- rules/test-accounts: Test accounts")


def test_a_reference_to_no_document_leaves_the_body_unchanged(tmp_path):
    (tmp_path / "page.md").write_text(
        "See rules/no-such-rule and docs/other.md, but also `a.b.c`.\n"
    )
    (item, *_) = connector(tmp_path).items()
    assert item.body == "See rules/no-such-rule and docs/other.md, but also `a.b.c`."


def test_a_markdown_link_is_left_byte_identical_and_adds_no_footer(tmp_path):
    """A Markdown link to another document is not rewritten and contributes
    no footer line, so no snippet depends on the target's title."""
    (tmp_path / "metrics").mkdir()
    (tmp_path / "metrics" / "net-revenue.md").write_text(
        "+++\nheadline = 'Net revenue'\n+++,\n\nDefinition.\n".replace("+++,", "+++")
    )
    (tmp_path / "metrics" / "refund-rate.md").write_text(
        "Refunds over revenue; see [Net revenue](/metrics/net-revenue).\n"
    )
    items = {item.external_id: item for item in connector(tmp_path).items()}
    assert items["metrics/refund-rate"].body == (
        "Refunds over revenue; see [Net revenue](/metrics/net-revenue)."
    )
    # The linked document itself carries no footer either.
    assert items["metrics/net-revenue"].body == "Definition."


def test_editing_a_linked_document_changes_only_its_own_snippet(tmp_path):
    """Churn: with B linking to A by a Markdown link, editing A's title or
    body changes only A's snippet."""
    (tmp_path / "metrics").mkdir()
    page_a = tmp_path / "metrics" / "net-revenue.md"
    page_a.write_text("+++\nheadline = 'Net revenue'\n+++,\n\nDefinition.\n".replace("+++,", "+++"))
    (tmp_path / "metrics" / "refund-rate.md").write_text(
        "Refunds over revenue; see [Net revenue](/metrics/net-revenue).\n"
    )
    before = {i.external_id: (i.display_name, i.body) for i in connector(tmp_path).items()}

    # A headline edit changes only A.
    page_a.write_text(
        "+++\nheadline = 'Revenue, net'\n+++,\n\nDefinition.\n".replace("+++,", "+++")
    )
    after_title = {i.external_id: (i.display_name, i.body) for i in connector(tmp_path).items()}
    assert after_title["metrics/net-revenue"] != before["metrics/net-revenue"]
    assert after_title["metrics/refund-rate"] == before["metrics/refund-rate"]

    # A body edit changes only A.
    page_a.write_text(
        "+++\nheadline = 'Revenue, net'\n+++,\n\nA longer definition.\n".replace("+++,", "+++")
    )
    after_body = {i.external_id: (i.display_name, i.body) for i in connector(tmp_path).items()}
    assert after_body["metrics/net-revenue"] != after_title["metrics/net-revenue"]
    assert after_body["metrics/refund-rate"] == before["metrics/refund-rate"]


# The real wiki, read from the repository (stack-free).


DEMO_WIKI = Path(__file__).resolve().parents[3] / "examples" / "knowledge-demo" / "wiki"
