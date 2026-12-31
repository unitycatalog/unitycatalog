"""A walkthrough of CONTRIBUTING-connectors.md: its examples must run as written.

The guide is the connector author's contract, so every code block it shows is
compiled, and its Testing example and the template's embedded test are executed
against the real framework and the FakeKnowledgeServer. If the guide or the
template drifts from the code, these tests fail; fix the doc, not the test.
"""

import importlib.util
import re
import sys
from dataclasses import fields
from pathlib import Path

from unitycatalog.knowledge import cli
from unitycatalog.knowledge.connectors.framework import (
    Connector,
    SnippetItem,
    iter_connectors,
)

KNOWLEDGE = Path(__file__).resolve().parents[1]  # the ai/knowledge directory
GUIDE = KNOWLEDGE / "CONTRIBUTING-connectors.md"
TEMPLATE = KNOWLEDGE / "connectors" / "template.py"
PYPROJECT = KNOWLEDGE / "pyproject.toml"


def python_blocks(text: str) -> list[str]:
    return re.findall(r"```python\n(.*?)```", text, flags=re.S)


def load_template():
    spec = importlib.util.spec_from_file_location("template", TEMPLATE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class MyConnector(Connector):
    """The guide's example connector, built as the template shows: one
    snippet per non-empty line of every .txt file under the root."""

    name = "my_connector"
    description = "one snippet per line of every text file under a folder"

    def __init__(self, root):
        self.root = Path(root)

    def items(self):
        return [
            SnippetItem(f"{path.name}#{number}", line.strip(), body=line.strip())
            for path in sorted(self.root.glob("*.txt"))
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
            if line.strip()
        ]


def test_every_python_block_in_the_guide_compiles():
    blocks = python_blocks(GUIDE.read_text(encoding="utf-8"))
    assert len(blocks) >= 1
    for block in blocks:
        compile(block, GUIDE.name, "exec")


def test_the_guides_testing_example_publishes_as_written(tmp_path):
    """Executes the guide's Testing code block verbatim, as a contributor
    would, with the example connector built as the template shows."""
    block = python_blocks(GUIDE.read_text(encoding="utf-8"))[0]
    namespace: dict = {}
    exec(block, namespace)  # the guide's own imports resolve against the package
    namespace["test_my_connector_publishes"](tmp_path, MyConnector)


def test_the_guides_decision_replay_runs_as_written():
    """An out-of-order snapshot keeps the newer rule but can drop omitted rules."""
    _, replay = python_blocks(GUIDE.read_text(encoding="utf-8"))
    namespace: dict = {}
    exec(replay, namespace)
    namespace["test_decision_replay"]()


def test_the_templates_embedded_test_passes_as_written(tmp_path, monkeypatch):
    """The template's EXAMPLE_TEST runs unchanged, with the copied module
    importable under the name its import line uses."""
    template = load_template()
    monkeypatch.setitem(sys.modules, "template", template)
    namespace: dict = {"__name__": "template_test"}
    exec(template.EXAMPLE_TEST, namespace)
    namespace["test_publishes_one_snippet_per_line"](tmp_path)


def test_the_guides_snippet_item_table_matches_the_dataclass():
    """Every field the guide documents is a real SnippetItem field, in order."""
    text = GUIDE.read_text(encoding="utf-8")
    rows = re.findall(r"^\| `(\w+)` \|", text, flags=re.M)
    assert rows == [field.name for field in fields(SnippetItem)]


def test_the_guide_names_the_registered_connectors_and_the_cli_lists_them(capsys):
    """The guide's `connectors list` claim: the entry-point group holds the
    bundled connectors, and the CLI prints them."""
    assert [name for name, _ in iter_connectors()] == ["csv_glossary", "markdown_folder"]
    group = '[project.entry-points."unitycatalog.knowledge.connectors"]'
    pyproject = PYPROJECT.read_text(encoding="utf-8")
    assert group in pyproject
    assert 'markdown_folder = "unitycatalog.knowledge.connectors.markdown_folder' in pyproject
    assert 'csv_glossary = "unitycatalog.knowledge.connectors.csv_glossary' in pyproject
    assert cli.main(["connectors", "list"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert [line.split("\t")[0] for line in out] == ["csv_glossary", "markdown_folder"]


def test_the_guide_names_the_entry_point_group_and_the_cli_command():
    """The guide's registering and CLI sections name what the package ships."""
    text = GUIDE.read_text(encoding="utf-8")
    assert "unitycatalog.knowledge.connectors" in text
    assert "uc-knowledge connectors list" in text
    assert "uc-knowledge sync my_connector --source sources/<id>" in text
    scripts = re.search(r"\[project.scripts\]\n(.*?)\n\n", PYPROJECT.read_text(), re.S).group(1)
    assert 'uc-knowledge = "unitycatalog.knowledge.cli:main"' in scripts
