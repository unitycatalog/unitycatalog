"""Checks for the eval's answer parsing, scoring tolerances and question text."""

import json
import re
import subprocess
import time
from pathlib import Path

import pytest
import run_eval

QUESTIONS_PATH = Path(__file__).resolve().parents[1] / "eval" / "questions.toml"


@pytest.mark.knowledge_loop
def test_default_mcp_config_shares_knowledge_config():
    assert run_eval.default_mcp_config("baseline").name == "baseline.json"
    assert run_eval.default_mcp_config("knowledge").name == "knowledge.json"
    # knowledge-nohint runs the knowledge arm's server; only its prompt differs.
    assert run_eval.default_mcp_config("knowledge-nohint").name == "knowledge.json"


@pytest.mark.knowledge_loop
def test_parse_answer_takes_last_answer_line():
    reply = (
        "Net revenue is the completed sum minus refunds.\n"
        'ANSWER: {"answer": 1.0, "sql": "SELECT 1"}\n'
        'ANSWER: {"answer": 2.5, "sql": "SELECT 2"}'
    )
    assert run_eval.parse_answer(reply) == (2.5, "SELECT 2")


@pytest.mark.knowledge_loop
def test_parse_answer_missing_returns_none():
    assert run_eval.parse_answer("No answer line here.") == (None, None)
    assert run_eval.parse_answer("ANSWER: not json") == (None, None)
    assert run_eval.parse_answer("") == (None, None)


@pytest.mark.knowledge_loop
def test_parse_answer_ignores_non_object_json():
    assert run_eval.parse_answer('ANSWER: [47849.65, "SELECT 1"]') == (None, None)
    assert run_eval.parse_answer("ANSWER: 47849.65") == (None, None)
    assert run_eval.parse_answer('ANSWER: "47849.65"') == (None, None)


@pytest.mark.knowledge_loop
@pytest.mark.parametrize(
    "expected,actual,kind,correct",
    [
        # money: within 0.01 absolute or 0.5% relative
        (100.0, 100.0, "money", True),
        (100.0, 100.01, "money", True),
        (100.0, 99.99, "money", True),
        (100.0, 100.02, "money", True),  # within 0.5% relative
        (100.0, 100.5, "money", True),  # exactly 0.5% relative
        (100.0, 100.51, "money", False),
        (100.0, 99.49, "money", False),
        (100.0, "100.00", "money", True),
        (100.0, None, "money", False),
        (100.0, "about 100", "money", False),
        # percent: within 0.05 absolute
        (4.25, 4.25, "percent", True),
        (4.25, 4.3, "percent", True),
        (4.25, 4.2, "percent", True),
        (4.25, 4.31, "percent", False),
        (4.25, 4.19, "percent", False),
        (4.25, None, "percent", False),
        # count: exactly equal
        (35, 35, "count", True),
        (35, 35.0, "count", True),
        (35, 36, "count", False),
        (35, 35.5, "count", False),
        (35, None, "count", False),
        # text: equal after trimming, lowercasing and stripping quotes
        ("web", "web", "text", True),
        ("web", "  Web  ", "text", True),
        ("web", '"web"', "text", True),
        ("web", "'web'", "text", True),
        ("web", "partner", "text", False),
        ("web", None, "text", False),
    ],
)
def test_tolerances_by_kind(expected, actual, kind, correct):
    assert run_eval.is_correct(expected, actual, kind) is correct


@pytest.mark.knowledge_loop
def test_majority_over_runs():
    assert run_eval.majority([True]) is True
    assert run_eval.majority([True, True, False]) is True
    assert run_eval.majority([True, False, False]) is False
    assert run_eval.majority([True, False]) is False  # a tie is not a majority
    assert run_eval.majority([]) is False


@pytest.fixture(scope="session")
def gold(tmp_path_factory):
    import generate_retail
    from sql_tool import SqlEngine

    data = generate_retail.generate_retail(tmp_path_factory.mktemp("scoring-gold"), seed=42)
    tables = {f"acme.sales.{name}": path for name, path in data.items()}
    questions = run_eval.load_questions(QUESTIONS_PATH)
    return questions, run_eval.gold_answers(questions, SqlEngine.from_paths(tables))


@pytest.mark.knowledge_loop
def test_question_text_holds_no_gold(gold):
    questions, answers = gold
    for question in questions:
        assert "(" not in question.question, question.id
        for digit_sequence in re.findall(r"\d+", question.question):
            gold_value = answers[question.id]
            if isinstance(gold_value, (int, float)):
                assert int(digit_sequence) != gold_value, (question.id, digit_sequence)


def _stream(lines: list[dict]) -> str:
    return "\n".join(json.dumps(event) for event in lines)


@pytest.mark.knowledge_loop
def test_read_stream_counts_ontology_search():
    result = {
        "type": "result",
        "result": "ANSWER: ...",
        "is_error": False,
        "modelUsage": {"m1": {"outputTokens": 10}, "m2": {"outputTokens": 90}},
    }
    with_search = [
        {"type": "system", "subtype": "init"},
        {
            "type": "assistant",
            "message": {"content": [{"type": "tool_use", "name": "mcp__uc__ontology_search"}]},
        },
        {
            "type": "assistant",
            "message": {"content": [{"type": "tool_use", "name": "mcp__sql__run_sql"}]},
        },
        result,
    ]
    assert run_eval._read_stream(_stream(with_search)) == ("ANSWER: ...", True, "m2")
    without_search = [
        {"type": "system", "subtype": "init"},
        {
            "type": "assistant",
            "message": {"content": [{"type": "tool_use", "name": "mcp__sql__run_sql"}]},
        },
        result,
    ]
    assert run_eval._read_stream(_stream(without_search)) == ("ANSWER: ...", False, "m2")


@pytest.mark.knowledge_loop
def test_read_stream_stream_holding_no_result_is_none():
    assert run_eval._read_stream('{"type": "system", "subtype": "init"}') == (None, False, None)


@pytest.mark.knowledge_loop
def test_ask_safely_counts_failures_as_wrong_runs(monkeypatch):
    def boom(args, question, mcp_config):
        raise RuntimeError("budget overrun")

    monkeypatch.setattr(run_eval, "_ask", boom)
    args = type("Args", (), {"backend": "claude-cli"})()
    assert run_eval._ask_safely(args, "q", Path("/tmp/x.json"))[0] is None
    assert "budget overrun" in run_eval._ask_safely(args, "q", Path("/tmp/x.json"))[1]

    def slow(args, question, mcp_config):
        raise subprocess.TimeoutExpired(cmd="claude", timeout=run_eval.RUN_TIMEOUT_SECONDS)

    monkeypatch.setattr(run_eval, "_ask", slow)
    failure = run_eval._ask_safely(args, "q", Path("/tmp/x.json"))[1]
    assert failure == f"timed out after {run_eval.RUN_TIMEOUT_SECONDS}s"


@pytest.mark.knowledge_loop
def test_search_share_ignores_runs_that_do_not_expose_tool_calls():
    results = [{"runs": [{"searched": True}, {"searched": False}, {"searched": None}]}]
    assert run_eval._ontology_search_share(results) == 0.5
    assert run_eval._ontology_search_share([{"runs": [{"searched": None}]}]) is None


@pytest.mark.knowledge_loop
def test_read_stream_skips_lines_that_are_not_json_objects():
    stream = _stream([{"type": "system", "subtype": "init"}])
    noisy = f"INFO: some log noise\n{stream}\n[WARNING] not json either\n"
    assert run_eval._read_stream(noisy) == (None, False, None)


@pytest.mark.knowledge_loop
def test_timeout_kills_the_whole_process_group(tmp_path):
    # `sleep 300 &` stands in for the MCP server a timed-out CLI would orphan.
    script = 'echo $$ > "$1/pids"; sleep 300 & echo $! >> "$1/pids"; wait'
    command = ["sh", "-c", script, "sh", str(tmp_path)]
    with pytest.raises(subprocess.TimeoutExpired):
        run_eval._communicate_or_kill(command, str(tmp_path), 1)
    pids = [int(line) for line in (tmp_path / "pids").read_text().split()]
    assert len(pids) == 2
    deadline = time.monotonic() + 5
    while True:
        alive = [pid for pid in pids if Path(f"/proc/{pid}").exists()]
        if not alive or time.monotonic() > deadline:
            break
        time.sleep(0.1)
    assert alive == []


@pytest.mark.knowledge_loop
def test_kill_process_group_kills_a_term_ignoring_grandchild(tmp_path):
    # The leader dies on TERM; a grandchild that traps TERM away must not
    # outlive it — the KILL after the TERM wait is what stops it.
    script = 'echo $$ > "$1/pids"; (trap "" TERM; exec sleep 300) & echo $! >> "$1/pids"; wait'
    process = subprocess.Popen(["sh", "-c", script, "sh", str(tmp_path)], start_new_session=True)
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            reported = (
                (tmp_path / "pids").read_text().split() if (tmp_path / "pids").exists() else []
            )
            if len(reported) == 2:
                break
            time.sleep(0.1)
        else:
            raise AssertionError("the test process never reported both pids")
        pids = [int(line) for line in reported]
        run_eval._kill_process_group(process)
        deadline = time.monotonic() + 5
        while True:
            alive = [pid for pid in pids if Path(f"/proc/{pid}").exists()]
            if not alive or time.monotonic() > deadline:
                break
            time.sleep(0.1)
        assert alive == []
    finally:
        run_eval._kill_process_group(process)
