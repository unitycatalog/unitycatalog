"""The ``markdown_folder`` connector: a folder of Markdown files, one snippet per section.

Each ``.md`` file under the root is a document, such as one page of a wiki
export. Its TOML front matter (between ``+++`` lines) may carry a ``title``
(the document's display name, with ``headline`` as the older spelling), a
``headline`` of its own, ``tables`` (UC table full names), ``synonyms``,
``updated`` (an RFC 3339 time), a ``[sql]`` table (``alias`` and
``expression``, or a plain string) and a ``[join]`` table (``left``, ``right``,
``keys``, ``cardinality``, and an explicit ``condition`` or ``on``); other
keys are ignored, so an export may carry whatever it carries.

Each level-2 section (a ``##`` heading, outside fenced code blocks) becomes one
snippet, and the preamble before the first section becomes one snippet named
after the document's title — the snippet that also carries the ``[sql]`` and
``[join]`` renderings, each as a fenced ``sql`` code block. A document with no
sections is that one snippet, with or without body text.

Every snippet of a document links the document's front-matter tables, plus the
UC table full names backticked in that snippet's own text (a name whose parts
are all numbers is not a table; pass ``backtick_tables=false`` to turn the
reading off), as RELATED_ASSETS; with a ``base_url`` option, each snippet also
links the document's URL as SOURCE. A document that names no asset still
yields its snippets, with no links. A file whose front matter cannot be read is
skipped and reported on the connector's ``skipped`` list, not merged.

A section snippet opens with its context - ``Document title › Section
heading`` - as the first line of its body, so a snippet read alone still knows
where it came from (deeper headings stay in the body; they are not part of the
path). The body itself is kept verbatim, and after every document is read,
each bare path in a snippet that names another document under the root -
``rules/test-accounts``, with or without ``.md`` - is listed once in a footer
line at the end of the body, as that document's title and URL (its title
without a ``base_url``). Markdown links are left untouched and contribute no
footer line, so no snippet's content depends on another document's title; a
snippet without references carries no footer, and the external_ids stay
stable, so a re-run REPLACES the earlier snippets instead of duplicating them.
"""

import os
import re
import tomllib
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote

from unitycatalog.knowledge.connectors.framework import (
    Connector,
    SnippetItem,
    clip_utf16,
    rfc3339_utc,
)

_FENCE = "+++"
_SECTION = "## "
# A backticked three-part UC table name, as `catalog.schema.table`.
_BACKTICKED_FULL_NAME = re.compile(r"`([\w$@-]+\.[\w$@-]+\.[\w$@-]+)`")


@dataclass(frozen=True)
class MarkdownDoc:
    """One document, read from one file.

    Attributes:
        external_id: the path under the root without ``.md``, ``/``-separated.
        title: front matter ``title``, else ``headline``, else the first
            ``# `` heading, else the file stem.
        body: the Markdown after the front matter, stripped.
        front_matter: the parsed TOML front matter.
        updated: RFC 3339 UTC: front matter ``updated``, else the file's mtime.
    """

    external_id: str
    title: str
    body: str
    front_matter: dict
    updated: str


class MarkdownFolderConnector(Connector):
    """Every section of every Markdown file under a folder, as snippet items."""

    name = "markdown_folder"
    description = (
        "A folder of Markdown files (for example a wiki export): one snippet per "
        "section, with UC tables from front matter or from backticked full names."
    )

    def __init__(
        self,
        root: str | Path | None = None,
        *,
        base_url: str | None = None,
        backtick_tables: bool = True,
    ) -> None:
        if root is None:
            raise ValueError("the root option is required: --option root=<folder>")
        self.root = Path(root)
        if not self.root.is_dir():
            raise ValueError(f"the root is not a folder: {self.root}")
        self.base_url = base_url
        self.backtick_tables = backtick_tables
        #: (external_id, reason) for every document left out, filled by items().
        self.skipped: list[tuple[str, str]] = []

    @classmethod
    def from_options(
        cls,
        root: str | None = None,
        base_url: str | None = None,
        backtick_tables: str = "true",
    ) -> "Connector":
        return cls(root, base_url=base_url, backtick_tables=_flag(backtick_tables))

    def items(self) -> list[SnippetItem]:
        self.skipped = []
        docs = read_documents(self.root, self.skipped)
        # Titles are known only after every document is read, so references
        # resolve in a second pass over the assembled snippets.
        titles = {doc.external_id: doc.title for doc in docs}
        snippets: list[SnippetItem] = []
        for doc in docs:
            snippets.extend(document_items(doc, self.base_url, self, self.skipped))
        return [
            replace(snippet, body=_with_reference_footer(snippet.body, titles, self.base_url))
            for snippet in snippets
        ]


def read_documents(root: Path, skipped: list[tuple[str, str]]) -> list[MarkdownDoc]:
    """Every readable document under ``root``, sorted by external_id.

    Problems are appended to ``skipped`` as (external_id, reason); symlinked
    directories and files are skipped, as is any file that is not ``.md``.
    """
    docs: list[MarkdownDoc] = []
    for directory, dirs, files in os.walk(root, followlinks=False):
        parent = Path(directory)
        for name in sorted(dirs):
            path = parent / name
            if path.is_symlink():
                dirs.remove(name)
                skipped.append((path.relative_to(root).as_posix(), "symlink skipped"))
        for name in sorted(files):
            path = parent / name
            if path.suffix != ".md":
                continue
            external_id = path.relative_to(root).with_suffix("").as_posix()
            if path.is_symlink():
                skipped.append((external_id, "symlink skipped"))
                continue
            try:
                docs.append(read_document(path, external_id))
            except (ValueError, OSError, UnicodeDecodeError) as error:
                skipped.append((external_id, f"cannot read the document: {error}"))
    docs.sort(key=lambda doc: doc.external_id)
    return docs


def read_document(path: Path, external_id: str) -> MarkdownDoc:
    front_matter, body = _split_front_matter(path.read_text(encoding="utf-8-sig"))
    _check_front_matter(front_matter)
    title = (
        front_matter.get("title")
        or front_matter.get("headline")
        or _first_heading(body)
        or path.stem
    )
    if "updated" in front_matter:
        updated = _updated(front_matter["updated"])
    else:
        updated = rfc3339_utc(datetime.fromtimestamp(path.stat().st_mtime, UTC))
    return MarkdownDoc(
        external_id=external_id,
        title=title,
        body=body,
        front_matter=front_matter,
        updated=updated,
    )


def document_items(
    doc: MarkdownDoc,
    base_url: str | None,
    reader: "MarkdownFolderConnector | None" = None,
    skipped: list[tuple[str, str]] | None = None,
) -> list[SnippetItem]:
    """One snippet per section of ``doc``, the title snippet first.

    The title snippet carries the document's display name, its preamble text
    and the ``[sql]`` and ``[join]`` renderings. A section's ``external_id`` is
    the document's followed by ``#`` and the heading; a repeated heading gets
    `` (2)``, `` (3)`` and so on. Front-matter tables and synonyms apply to
    every snippet; backticked full names are read from each snippet's own text.
    """
    url = None
    if base_url:
        url = base_url.rstrip("/") + "/" + quote(doc.external_id, safe="/")
    synonyms = _strings(doc.front_matter, "synonyms")
    tables = _strings(doc.front_matter, "tables")
    read_backticks = reader is None or reader.backtick_tables
    problems = [] if skipped is None else skipped
    blocks = _front_matter_blocks(doc, problems)
    sections = _sections(doc.body)
    if blocks and sections and sections[0][0] is not None:
        # The title snippet carries the blocks, so it exists even when the
        # preamble before the first section is empty.
        sections.insert(0, (None, ""))
    taken: set[str] = set()
    snippets = []
    for heading, text in sections:
        if heading is None:
            external_id, display_name = doc.external_id, doc.title
            text = "\n\n".join(part for part in (text, blocks) if part)
        else:
            external_id, display_name = f"{doc.external_id}#{heading}", heading
            # A snippet read alone still knows where it came from.
            context = " > ".join(part for part in (doc.title, heading) if part)
            text = f"{context}\n\n{text}" if text else context
        suffix = 2
        base_id = external_id
        while external_id in taken:
            external_id = f"{base_id} ({suffix})"
            suffix += 1
        taken.add(external_id)
        snippets.append(
            SnippetItem(
                external_id=external_id,
                display_name=clip_utf16(display_name),
                body=text or None,
                synonyms=list(synonyms) if synonyms else None,
                asset_links=_links(url, tables, text, read_backticks) or None,
                source_update_time=doc.updated,
            )
        )
    return snippets


def _front_matter_blocks(doc: MarkdownDoc, skipped: list[tuple[str, str]]) -> str:
    """The ``[sql]`` and ``[join]`` front matter as fenced sql blocks.

    A ``[sql]`` table renders its expression verbatim, with the alias as a
    lead-in line when there is one; a plain string is the expression. A
    ``[join]`` renders one join sentence plus the join SQL when the join has a
    condition — its explicit ``condition``/``on``, or its keys joined with AND;
    a join without either renders nothing and is recorded.
    """
    blocks = []
    sql = doc.front_matter.get("sql")
    if isinstance(sql, dict):
        expression = sql.get("expression")
        alias = sql.get("alias")
        if isinstance(expression, str) and expression.strip():
            lead_in = f"`{alias}`:\n\n" if alias else ""
            blocks.append(f"{lead_in}```sql\n{expression.strip()}\n```")
    elif isinstance(sql, str) and sql.strip():
        blocks.append(f"```sql\n{sql.strip()}\n```")
    join = doc.front_matter.get("join")
    if isinstance(join, dict):
        rendered = _join_block(join)
        if rendered:
            blocks.append(rendered)
        else:
            skipped.append((doc.external_id, "join front matter has no keys and no condition"))
    return "\n\n".join(blocks)


def _join_block(join: dict) -> str:
    """The join as a one-line description plus its SQL, or '' without a condition."""
    left, right = join.get("left", ""), join.get("right", "")
    condition = _join_condition(join)
    if not condition:
        return ""
    cardinality = join.get("cardinality")
    what = f"Join {left} to {right}"
    if cardinality:
        what += f" ({cardinality})"
    return f"{what} on {condition}.\n\n```sql\n{left} JOIN {right} ON {condition}\n```"


def _join_condition(join: dict) -> str:
    """The join's condition: its explicit ``condition`` or ``on``, else its
    keys joined with AND as ``left.key = right.key``."""
    explicit = join.get("condition") or join.get("on")
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip()
    keys = join.get("keys")
    if not isinstance(keys, list):
        return ""
    parts = [
        f"{join.get('left', '')}.{pair.get('left', '')} = "
        f"{join.get('right', '')}.{pair.get('right', '')}"
        for pair in keys
        if isinstance(pair, dict)
    ]
    return " AND ".join(parts)


def _with_reference_footer(
    body: str | None, titles: dict[str, str], base_url: str | None
) -> str | None:
    """The body kept verbatim, followed by one footer line per bare document
    path it names: ``- path: Title (url)`` with a ``base_url``, or ``- path:
    Title`` without one. Nothing is appended when the body names no document,
    so a snippet without references is unchanged."""
    if not body:
        return body
    references = _bare_references(body, titles)
    if not references:
        return body
    lines = []
    for external_id in references:
        title = titles[external_id]
        if base_url:
            url = base_url.rstrip("/") + "/" + quote(external_id, safe="/")
            lines.append(f"- {external_id}: {title} ({url})")
        else:
            lines.append(f"- {external_id}: {title}")
    return body + "\n\n" + "\n".join(lines)


def _bare_references(text: str, titles: dict[str, str]) -> list[str]:
    """The documents a snippet's body names by a bare path, in first-appearance
    order, without duplicates.

    Only paths with a "/" are references (a bare file stem would match prose
    that merely names a document), with or without ``.md``; Markdown link
    targets are not bare references, and their own text is left untouched."""
    paths = [external_id for external_id in titles if "/" in external_id]
    references = sorted([path + ".md" for path in paths] + paths, key=len, reverse=True)
    if not references:
        return []
    pattern = re.compile("|".join(re.escape(reference) for reference in references))
    link_targets = [
        (match.start(2), match.end(2)) for match in re.finditer(r"\[([^\]]*)\]\(([^)]*)\)", text)
    ]
    named: list[str] = []
    for match in pattern.finditer(text):
        if any(start <= match.start() < end for start, end in link_targets):
            continue
        external_id = match.group(0).removesuffix(".md")
        if external_id not in named:
            named.append(external_id)
    return named


def _links(
    url: str | None, tables: list[str], text: str | None, read_backticks: bool = True
) -> list[dict]:
    """The snippet's links: the document URL as SOURCE, every table as
    RELATED_ASSETS, front-matter tables first, backticked names after."""
    links: list[dict] = []
    if url:
        links.append(
            {
                "category": "SOURCE",
                "asset_type": "ASSET_TYPE_EXTERNAL_URL",
                "asset_id": url,
            }
        )
    backticked = (
        [name for name in _BACKTICKED_FULL_NAME.findall(text or "") if _is_table_name(name)]
        if read_backticks
        else []
    )
    for name in [tables, sorted(backticked)]:
        for full_name in name:
            links.append(
                {
                    "category": "RELATED_ASSETS",
                    "asset_type": "ASSET_TYPE_UC_TABLE",
                    "asset_id": full_name,
                }
            )
    return _deduped(links)


def _deduped(links: list[dict]) -> list[dict]:
    seen: set[tuple[str, str]] = set()
    unique = []
    for link in links:
        key = (link["asset_type"], link["asset_id"])
        if key not in seen:
            seen.add(key)
            unique.append(link)
    return unique


def _sections(body: str) -> list[tuple[str | None, str]]:
    """The document's (heading, text) sections, the preamble first.

    The preamble's heading is None and its leading ``# `` title line is dropped;
    an empty preamble is kept when the document has no sections, so a document
    is never without its title snippet. Anything under a deeper heading stays
    in its section, and a ``##`` inside a fenced code block is not a heading.
    """
    sections: list[tuple[str | None, list[str]]] = [(None, [])]
    fenced = False
    for line in body.splitlines():
        if line.lstrip(" ").startswith("```"):
            fenced = not fenced
            sections[-1][1].append(line)
        elif not fenced and line.startswith(_SECTION):
            sections.append((line[len(_SECTION) :].strip().rstrip("#").strip(), []))
        else:
            sections[-1][1].append(line)
    rendered = []
    for heading, lines in sections:
        if heading is None:
            lines = lines[1:] if lines and lines[0].startswith("# ") else lines
            if not lines and len(sections) > 1:
                continue
        rendered.append((heading, "\n".join(lines).strip()))
    return rendered


def _split_front_matter(text: str) -> tuple[dict, str]:
    lines = text.splitlines(keepends=True)
    if not lines or lines[0].rstrip() != _FENCE:
        return {}, text.strip()
    try:
        close = next(i for i in range(1, len(lines)) if lines[i].rstrip() == _FENCE)
    except StopIteration:
        raise ValueError("the front matter is not closed by +++") from None
    try:
        front_matter = tomllib.loads("".join(lines[1:close]))
    except tomllib.TOMLDecodeError as error:
        raise ValueError(f"the front matter is not valid TOML: {error}") from None
    return front_matter, "".join(lines[close + 1 :]).strip()


def _check_front_matter(front_matter: dict) -> None:
    for key in ("title", "headline"):
        if not isinstance(front_matter.get(key, ""), str):
            raise ValueError(f"{key} must be a string")
    _strings(front_matter, "tables")
    _strings(front_matter, "synonyms")
    if "updated" in front_matter:
        _updated(front_matter["updated"])


def _strings(front_matter: dict, key: str) -> list[str]:
    values = front_matter.get(key, [])
    if not isinstance(values, list) or not all(isinstance(value, str) for value in values):
        raise ValueError(f"{key} must be a list of strings")
    return values


def _updated(value: object) -> str:
    """Normalizes a TOML datetime or an RFC 3339 string with an offset to UTC."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            raise ValueError("updated must be an RFC 3339 time with an offset") from None
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("updated must be an RFC 3339 time with an offset")
    return rfc3339_utc(value)


def _first_heading(body: str) -> str | None:
    for line in body.splitlines():
        if line.startswith("# "):
            return line[2:].strip()
    return None


def _is_table_name(name: str) -> bool:
    """A backticked name is a table only when all three of its parts name
    something (none is all numbers), so ``v1.2.3`` and ``1.2.3`` are not."""
    parts = name.split(".")
    return len(parts) == 3 and not any(re.fullmatch(r"\d+", part) for part in parts)


def _flag(value: str) -> bool:
    if str(value).strip().lower() in ("true", "1", "yes"):
        return True
    if str(value).strip().lower() in ("false", "0", "no"):
        return False
    raise ValueError(f"backtick_tables must be true or false, got: {value!r}")
