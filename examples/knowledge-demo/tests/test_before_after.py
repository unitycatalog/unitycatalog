"""Checks for the eval's before-and-after table against the latest baseline results."""

import json
from pathlib import Path

import pytest
import run_eval


def _run(answer, correct=True):
    return {"answer": answer, "sql": None, "correct": correct, "searched": None}


def _question(qid, gold, answers, majority):
    return {
        "id": qid,
        "kind": "money",
        "gold": gold,
        "runs": [_run(answer) for answer in answers],
        "majority": majority,
    }


def _report(arm, questions, mean, backend="claude-cli"):
    return {
        "arm": arm,
        "backend": backend,
        "model": "sonnet",
        "resolved_models": [],
        "runs_per_question": len(questions[0]["runs"]) if questions else 0,
        "uri": "http://localhost:8080",
        "questions": questions,
        "mean_per_run_accuracy": mean,
        "ontology_search_share": None,
    }


@pytest.mark.knowledge_loop
def test_before_after_lines_table_and_accuracy_lines():
    baseline = _report(
        "baseline",
        [
            _question("q1", 47849.65, [47849.65], True),
            _question("q2", 64630.94, [8125677], False),
        ],
        0.5,
    )
    knowledge = _report(
        "knowledge",
        [
            _question("q1", 47849.65, [47849.65], True),
            _question("q2", 64630.94, [64630.94], True),
            _question("q3", 146237.88, [146237.88], True),  # absent from the baseline file
        ],
        1.0,
    )
    lines = run_eval.before_after_lines(baseline, knowledge, Path("baseline-20261211T000000Z.json"))
    # The header names the baseline file, its backend and its runs per question; then
    # one row per question of this arm's report, in its order: id, gold, both arms'
    # answers and correct/WRONG, with "-" for a question the baseline lacks; then
    # both accuracy lines, and no backend note when the backends match.
    assert lines == [
        "comparison against baseline-20261211T000000Z.json"
        " (baseline backend claude-cli, runs per question 1)",
        "",
        "| question | gold | baseline answer | baseline | knowledge answer | knowledge |",
        "| --- | --- | --- | --- | --- | --- |",
        "| q1 | 47849.65 | 47849.65 | correct | 47849.65 | correct |",
        "| q2 | 64630.94 | 8125677 | WRONG | 64630.94 | correct |",
        "| q3 | 146237.88 | - | - | 146237.88 | correct |",
        "",
        "baseline: 1/2 correct (mean per-run accuracy 0.500)",
        "knowledge: 3/3 correct (mean per-run accuracy 1.000)",
    ]


@pytest.mark.knowledge_loop
def test_before_after_lines_notes_a_different_backend():
    baseline = _report("baseline", [_question("q1", 1, [1], True)], 1.0, backend="scripted")
    knowledge = _report("knowledge", [_question("q1", 1, [1], True)], 1.0)
    lines = run_eval.before_after_lines(baseline, knowledge, Path("baseline-x.json"))
    assert lines[-1] == "note: the baseline ran on backend scripted, this run on claude-cli"


@pytest.mark.knowledge_loop
def test_latest_baseline_picks_newest_and_ignores_knowledge_files(tmp_path):
    for name in (
        "baseline-20261211T010101Z.json",
        "baseline-20261211T020202Z.json",
        "knowledge-20261211T030303Z.json",
        "knowledge-nohint-20261211T040404Z.json",
    ):
        (tmp_path / name).write_text("{}")
    assert run_eval.latest_baseline(tmp_path) == tmp_path / "baseline-20261211T020202Z.json"
    empty = tmp_path / "empty"
    empty.mkdir()
    assert run_eval.latest_baseline(empty) is None
    assert run_eval.latest_baseline(tmp_path / "missing") is None


def _write_baseline(tmp_path, name, backend):
    report = _report("baseline", [_question("q1", 1, [1], True)], 1.0, backend=backend)
    (tmp_path / name).write_text(json.dumps(report))


@pytest.mark.knowledge_loop
def test_latest_baseline_prefers_the_newest_from_the_same_backend(tmp_path):
    # A newer scripted test run must not become the baseline for a real model run.
    _write_baseline(tmp_path, "baseline-20261211T010101Z.json", "claude-cli")
    _write_baseline(tmp_path, "baseline-20261211T020202Z.json", "scripted")
    assert run_eval.latest_baseline(tmp_path, "claude-cli") == (
        tmp_path / "baseline-20261211T010101Z.json"
    )
    assert run_eval.latest_baseline(tmp_path) == tmp_path / "baseline-20261211T020202Z.json"
    # An unreadable file never matches the backend, but stays a fallback candidate.
    (tmp_path / "baseline-20261211T030303Z.json").write_text("{ not json")
    assert run_eval.latest_baseline(tmp_path, "claude-cli") == (
        tmp_path / "baseline-20261211T010101Z.json"
    )
    assert run_eval.latest_baseline(tmp_path) == tmp_path / "baseline-20261211T030303Z.json"


@pytest.mark.knowledge_loop
def test_comparison_lines_prefers_a_baseline_from_the_same_backend(tmp_path):
    _write_baseline(tmp_path, "baseline-20261211T010101Z.json", "claude-cli")
    _write_baseline(tmp_path, "baseline-20261211T020202Z.json", "scripted")
    report = _report("knowledge", [_question("q1", 1, [1], True)], 1.0)
    lines = run_eval.comparison_lines("knowledge", tmp_path, report)
    assert lines[0].startswith("comparison against baseline-20261211T010101Z.json")
    assert not any("note:" in line for line in lines)


@pytest.mark.knowledge_loop
def test_comparison_lines_falls_back_to_the_newest_baseline_of_any_backend(tmp_path):
    _write_baseline(tmp_path, "baseline-20261211T010101Z.json", "scripted")
    report = _report("knowledge", [_question("q1", 1, [1], True)], 1.0)
    lines = run_eval.comparison_lines("knowledge", tmp_path, report)
    assert lines[0].startswith("comparison against baseline-20261211T010101Z.json")
    assert lines[-1] == "note: the baseline ran on backend scripted, this run on claude-cli"


@pytest.mark.knowledge_loop
def test_comparison_lines_without_a_baseline_says_how_to_make_one(tmp_path):
    report = _report("knowledge", [_question("q1", 1, [1], True)], 1.0)
    assert run_eval.comparison_lines("knowledge", tmp_path, report) == [
        "no baseline results in eval/results/ yet;"
        " run ./run_demo.sh eval baseline first for the before-and-after table"
    ]
    # the baseline arm prints no comparison
    assert run_eval.comparison_lines("baseline", tmp_path, report) == []


@pytest.mark.knowledge_loop
def test_comparison_lines_reads_the_latest_baseline_file(tmp_path):
    (tmp_path / "baseline-20261211T010101Z.json").write_text(
        json.dumps(_report("baseline", [_question("q1", 1, [1], True)], 1.0))
    )
    report = _report("knowledge", [_question("q1", 1, [1], True)], 1.0)
    lines = run_eval.comparison_lines("knowledge", tmp_path, report)
    assert "| q1 | 1 | 1 | correct | 1 | correct |" in lines
    assert "baseline: 1/1 correct (mean per-run accuracy 1.000)" in lines


@pytest.mark.knowledge_loop
def test_comparison_lines_reports_an_unreadable_baseline(tmp_path):
    (tmp_path / "baseline-20261211T010101Z.json").write_text("{ not json")
    report = _report("knowledge", [_question("q1", 1, [1], True)], 1.0)
    lines = run_eval.comparison_lines("knowledge", tmp_path, report)
    assert lines == [
        "could not read the latest baseline results (baseline-20261211T010101Z.json);"
        " no before-and-after table"
    ]


@pytest.mark.knowledge_loop
def test_most_common_answer_breaks_ties_by_the_earliest_run():
    assert run_eval.most_common_answer([_run(1), _run(2), _run(2), _run(1)]) == 1
    assert run_eval.most_common_answer([_run(2), _run(1), _run(1), _run(2)]) == 2
    assert run_eval.most_common_answer([_run(1), _run(1), _run(2)]) == 1
    assert run_eval.most_common_answer([_run(None, correct=False)]) is None
    assert run_eval.most_common_answer([]) is None
