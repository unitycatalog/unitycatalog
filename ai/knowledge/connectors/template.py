"""A connector template: copy this file to write a connector of your own.

This is not part of the package; it lives next to CONTRIBUTING-connectors.md
so it can be copied. A connector turns one body of content into snippet items:

1. Copy the file into your package and rename the class (and `name`).
2. Fill in `items()`: read your content and yield one SnippetItem per snippet.
3. Keep the external_id stable across runs (see the guide's section on it).
4. Copy the test at the bottom, adapted to your content.
5. Register the connector in the entry-point group, as the guide describes.
"""

from datetime import UTC, datetime
from pathlib import Path

from unitycatalog.knowledge.connectors.framework import (
    Connector,
    SnippetItem,
    rfc3339_utc,
)


class TemplateConnector(Connector):
    """One snippet per line of a plain text file."""

    name = "template"
    description = "A template connector: one snippet per line of a text file."

    def __init__(self, path: str | Path | None = None) -> None:
        if path is None:
            # Say what the option should be; the CLI prints this and exits 2.
            raise ValueError("the path option is required: --option path=<file>")
        self.path = Path(path)
        #: (external_id, reason) for every line left out, filled by items().
        # The CLI prints this after a sync, so a skipped line is never silent.
        self.skipped: list[tuple[str, str]] = []

    @classmethod
    def from_options(cls, path: str | None = None) -> "Connector":
        # The CLI passes every --option key=value here, as strings.
        return cls(path)

    def items(self) -> list[SnippetItem]:
        self.skipped = []
        # The file's modification time is an honest fallback source_update_time.
        updated = rfc3339_utc(datetime.fromtimestamp(self.path.stat().st_mtime, UTC))
        items: list[SnippetItem] = []
        for number, line in enumerate(self.path.read_text(encoding="utf-8").splitlines(), 1):
            text = line.strip()
            if not text:
                continue
            if len(text) > 200:
                self.skipped.append((f"line/{number}", "the line is over 200 units"))
                continue
            # external_id must be stable, and unique within one sync: the line
            # number is stable only if lines never change place, so prefer a key
            # from the content itself when one exists.
            items.append(
                SnippetItem(
                    external_id=f"line/{number}",
                    display_name=text,
                    body=text,
                    # Link UC tables by full name, as RELATED_ASSETS; the
                    # server fills in the metastore scope. Omit asset_links
                    # when the snippet names no assets.
                    source_update_time=updated,
                )
            )
        return items


# The test, adapted from the guide (no server is needed). The walkthrough test
# in tests/test_contributing_walkthrough.py runs this string as written, with
# this module importable as ``template``, so it cannot drift from the code.

EXAMPLE_TEST = """
from unitycatalog.knowledge.connectors.framework import sync
from unitycatalog.knowledge.testing import FakeKnowledgeServer
from template import TemplateConnector  # or your package's import


def test_publishes_one_snippet_per_line(tmp_path):
    path = tmp_path / "lines.txt"
    # An empty line makes no snippet, so "Second line" is line/3, not line/2.
    path.write_text("First line\\n\\nSecond line\\n" + "x" * 201 + "\\n")
    connector = TemplateConnector.from_options(path=str(path))
    items = connector.items()
    assert [item.external_id for item in items] == ["line/1", "line/3"]
    assert connector.skipped == [("line/4", "the line is over 200 units")]

    fake = FakeKnowledgeServer()
    client = fake.client()
    source = client.create_source("Template content")["name"]
    summary = sync(client, source, TemplateConnector.from_options(path=str(path)))
    assert summary.counts["CREATED"] == 2
"""
