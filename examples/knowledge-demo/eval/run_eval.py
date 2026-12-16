"""The knowledge demo's eval: ask the demo questions, score the replies.

Each question is asked to Claude once per run through the MCP config for its
arm (baseline or knowledge; knowledge-nohint shares knowledge's config, only
its prompt line differs); a question counts for an arm when a majority of its
runs are correct. Gold answers come from the gold SQL in questions.toml, run
against the loaded catalog at eval time. The report shows per-question
results, the mean per-run accuracy, and the share of runs that called
ontology_search. A failed run (budget overrun, timeout, CLI error) counts as
a wrong run with its reason recorded, so one bad run cannot abort the eval.

Without a model, the ``gold`` backend answers each question by running its
gold SQL through ``SqlEngine``, and ``scripted --replies FILE`` runs the SQL
that FILE gives for each question id. Both print the same ``ANSWER:`` line
that a model's reply ends with, so the scorer and the report are tested
without a model.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import subprocess
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

logger = logging.getLogger(__name__)

DEMO_DIR = Path(__file__).resolve().parents[1]
QUESTIONS_PATH = DEMO_DIR / "eval" / "questions.toml"
RESULTS_DIR = DEMO_DIR / "eval" / "results"
# The pinned claude-sonnet-4-5 was rejected by the CLI's account; `sonnet` is
# the CLI's default sonnet alias (a Claude Sonnet model). The eval report
# records the model each run actually resolved to.
DEFAULT_MODEL = "sonnet"
KNOWLEDGE_TOOL = "mcp__uc__ontology_search"
ANSWER_PREFIX = "ANSWER: "
RUN_TIMEOUT_SECONDS = 600

Arm = Literal["baseline", "knowledge", "knowledge-nohint"]

KNOWLEDGE_LINES: dict[str, str] = {
    "baseline": "",
    "knowledge": (
        "Before writing SQL for a business metric or term, look it up with"
        " ontology_search and ontology_get_asset_info and follow the definitions you find."
    ),
    "knowledge-nohint": "",
}

# knowledge-nohint runs the knowledge arm's MCP server; only the prompt differs.
MCP_CONFIG_ARMS: dict[Arm, str] = {
    "baseline": "baseline",
    "knowledge": "knowledge",
    "knowledge-nohint": "knowledge",
}

SYSTEM_PROMPT_TEMPLATE = """You are a data analyst at Acme. The data runs through 2026-11-30; treat that as the reporting date
unless the question gives another. Answer the question about Acme's data in Unity Catalog. Use the tools
to inspect tables and run SQL (DuckDB; tables are acme.sales.<table>).
{KNOWLEDGE_LINE}
End your reply with exactly one line:
ANSWER: {"answer": <number or string>, "sql": "<the final SQL you ran>"}
Round money to 2 decimals and percentages to 2 decimals, and give them as plain numbers, such as 4.25.
For a category, give exactly the stored value, such as web."""


def system_prompt(arm: Arm) -> str:
    """The pinned eval prompt with the arm's knowledge line."""
    return SYSTEM_PROMPT_TEMPLATE.replace("{KNOWLEDGE_LINE}", KNOWLEDGE_LINES[arm])


def default_mcp_config(arm: Arm) -> Path:
    """The arm's MCP config under .data/mcp; knowledge-nohint shares knowledge's."""
    return DEMO_DIR / ".data" / "mcp" / f"{MCP_CONFIG_ARMS[arm]}.json"


@dataclass(frozen=True)
class Question:
    id: str
    question: str
    gold_sql: str
    kind: Literal["money", "percent", "count", "text"]


def load_questions(path: Path) -> list[Question]:
    """Read the questions file; each [[question]] table holds id, kind, question, gold_sql."""
    with open(path, "rb") as handle:
        raw = tomllib.load(handle)
    return [
        Question(
            id=item["id"],
            question=item["question"],
            gold_sql=item["gold_sql"],
            kind=item["kind"],
        )
        for item in raw["question"]
    ]


def gold_answers(questions: list[Question], engine) -> dict[str, float | str]:
    """Run every question's gold SQL; money and percent round to 2 decimals."""
    answers: dict[str, float | str] = {}
    for question in questions:
        result = engine.query(question.gold_sql)
        if "error" in result:
            raise RuntimeError(f"gold SQL failed for {question.id}: {result['error']}")
        answers[question.id] = _answer_value(result["rows"][0][0], question.kind)
    return answers


def _answer_value(value, kind: str) -> float | int | str:
    """A raw SQL value in the shape a reply reports: money and percent round to 2 decimals."""
    if kind == "text":
        return str(value)
    if kind == "count":
        return int(value)
    return round(float(value), 2)


def answer_reply(answer: float | int | str, sql: str) -> str:
    """The ``ANSWER:`` line a reply ends with, so a backend without a model scores identically."""
    return ANSWER_PREFIX + json.dumps({"answer": answer, "sql": sql})


def load_replies(path: Path) -> dict[str, str]:
    """The scripted backend's replies: a TOML file with one ``sql`` per question id."""
    with open(path, "rb") as handle:
        raw = tomllib.load(handle)
    return {question_id: table["sql"] for question_id, table in raw.items()}


def parse_answer(reply: str) -> tuple[float | str | None, str | None]:
    """Parse the last ``ANSWER:`` line into (answer, sql); (None, None) when absent or malformed."""
    for line in reversed(reply.splitlines()):
        if line.strip().startswith(ANSWER_PREFIX):
            try:
                payload = json.loads(line.strip()[len(ANSWER_PREFIX) :])
            except json.JSONDecodeError:
                return None, None
            if not isinstance(payload, dict):
                return None, None
            return payload.get("answer"), payload.get("sql")
    return None, None


def is_correct(expected: float | str, actual: float | str | None, kind: str) -> bool:
    """Score one answer against its gold value under the kind's tolerance."""
    if actual is None:
        return False
    if kind == "text":
        return _normalize_text(expected) == _normalize_text(actual)
    try:
        number = float(actual)
    except (TypeError, ValueError):
        return False
    expected_number = float(expected)
    difference = abs(number - expected_number)
    if kind == "count":
        return number == expected_number
    if kind == "money":
        return difference <= 0.01 or difference <= 0.005 * abs(expected_number)
    if kind == "percent":
        return difference <= 0.05
    raise ValueError(f"unknown kind: {kind}")


def _normalize_text(value: float | str) -> str:
    return str(value).strip().lower().strip("'\"")


def majority(correct: list[bool]) -> bool:
    """A question counts for an arm when more than half of its runs are correct."""
    return bool(correct) and sum(correct) > len(correct) / 2


def run_claude_cli(question: str, mcp_config: Path, system_prompt: str, model: str) -> str:
    """Ask Claude Code the question through the arm's MCP config; returns the reply."""
    return _run_claude_cli_detail(question, mcp_config, system_prompt, model)[0]


def run_anthropic(question: str, arm: str, uri: str, model: str) -> str:
    """Ask the Messages API through an MCP connector to the demo server (optional backend)."""
    return _run_anthropic_detail(question, arm, uri, model)[0]


def _run_claude_cli_detail(
    question: str, mcp_config: Path, system_prompt: str, model: str
) -> tuple[str, bool, str | None]:
    """Run the pinned command in a fresh empty directory.

    The only deviation from the pinned command is `--output-format
    stream-json --verbose` in place of `json` (R8): stream-json reports the
    tool calls, so the ontology_search share is measurable. Returns (reply,
    called_search, main model).
    """
    command = [
        "claude",
        "-p",
        question,
        "--output-format",
        "stream-json",
        "--verbose",
        "--model",
        model,
        "--strict-mcp-config",
        "--mcp-config",
        str(Path(mcp_config).resolve()),
        "--tools",
        "",
        "--allowedTools",
        "mcp__sql__*",
        "mcp__uc__ontology_search",
        "mcp__uc__ontology_get_asset_info",
        "--disallowedTools",
        "mcp__uc__ontology_create_page",
        "mcp__uc__ontology_submit_feedback",
        "mcp__uc__ontology_list_domains",
        "--append-system-prompt",
        system_prompt,
        "--disable-slash-commands",
        "--setting-sources",
        "project",
        "--no-session-persistence",
        "--max-budget-usd",
        "0.50",
    ]
    with tempfile.TemporaryDirectory(prefix="knowledge-eval-") as work_dir:
        returncode, stdout, stderr = _communicate_or_kill(command, work_dir, RUN_TIMEOUT_SECONDS)
    if returncode != 0:
        raise RuntimeError(f"claude CLI failed (exit {returncode}): {stderr[-2000:]}")
    reply, called_search, main_model = _read_stream(stdout)
    if reply is None:
        raise RuntimeError("claude CLI stream held no result event")
    return reply, called_search, main_model


def _communicate_or_kill(command: list[str], cwd: str, timeout: int) -> tuple[int, str, str]:
    """Run a command in its own session and return (exit code, stdout, stderr).

    On timeout the whole process group is stopped — TERM, a short wait, then
    KILL — so the CLI's MCP-server children are not orphaned; the timeout then
    propagates.
    """
    process = subprocess.Popen(
        command,
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        _kill_process_group(process)
        # Drain and close the pipes; the partial output of a timed-out run is
        # dropped, the caller records only the timeout reason.
        process.communicate(timeout=5)
        raise
    return process.returncode, stdout, stderr


def _kill_process_group(process: subprocess.Popen) -> None:
    """Stop the command and everything it started: TERM the group, then KILL.

    The KILL is unconditional: a grandchild that ignores TERM outlives a
    leader that dies on it, so surviving the TERM wait does not mean the group
    is empty.
    """
    try:
        group = os.getpgid(process.pid)
    except ProcessLookupError:
        return
    for signal_type in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(group, signal_type)
        except ProcessLookupError:
            return
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
    process.wait()


def _read_stream(stream: str) -> tuple[str | None, bool, str | None]:
    """Read a claude stream-json transcript into (reply, called_search, main model).

    The main model is the modelUsage entry with the most output tokens. Lines
    that are not JSON objects (log noise) are logged and skipped.
    """
    reply = None
    called_search = False
    output_tokens: dict[str, int] = {}
    for line in stream.splitlines():
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            logger.warning("skipping a non-JSON stream line: %.200s", line)
            continue
        if not isinstance(event, dict):
            logger.warning("skipping a non-object stream line: %.200s", line)
            continue
        if event.get("type") == "assistant":
            blocks = event.get("message", {}).get("content", [])
            called_search = called_search or any(
                block.get("type") == "tool_use" and block.get("name") == KNOWLEDGE_TOOL
                for block in blocks
            )
        elif event.get("type") == "result":
            if event.get("is_error"):
                raise RuntimeError(f"claude CLI run errored: {event.get('result')}")
            reply = event.get("result")
            for model, usage in (event.get("modelUsage") or {}).items():
                output_tokens[model] = usage.get("outputTokens") or 0
    main_model = (
        max(output_tokens, key=lambda model: output_tokens[model]) if output_tokens else None
    )
    return reply, called_search, main_model


def _run_anthropic_detail(
    question: str, arm: str, uri: str, model: str, *, engine=None, sql_client=None
) -> tuple[str, bool | None, str | None]:
    """Run local SQL tools and, for knowledge arms, the remote ontology connector."""
    import anthropic
    from mcp_config import ONTOLOGY_PATH
    from sql_server import TOOLS, _call
    from unitycatalog.knowledge.client import KnowledgeClient

    agent_token = os.environ.get("UC_AGENT_TOKEN", os.environ.get("UC_ANALYST_TOKEN", ""))
    sql_client = sql_client or KnowledgeClient(uri, agent_token or None)
    owns_engine = engine is None
    if owns_engine:
        from sql_tool import SqlEngine

        engine = SqlEngine(sql_client, "acme")
    tools = [
        {
            "name": tool["name"],
            "description": tool["description"],
            "input_schema": tool["inputSchema"],
        }
        for tool in TOOLS
    ]
    options = {}
    if arm != "baseline":
        server = {"type": "url", "url": uri.rstrip("/") + ONTOLOGY_PATH, "name": "uc"}
        if agent_token:
            server["authorization_token"] = agent_token
        options = {"betas": ["mcp-client-2025-11-20"], "mcp_servers": [server]}
        tools.append(
            {
                "type": "mcp_toolset",
                "mcp_server_name": "uc",
                "default_config": {"enabled": False},
                "configs": {
                    "ontology_search": {"enabled": True},
                    "ontology_get_asset_info": {"enabled": True},
                },
            }
        )
    messages = [{"role": "user", "content": question}]
    called_search = False
    client = anthropic.Anthropic()
    try:
        for _ in range(50):
            response = client.beta.messages.create(
                model=model,
                max_tokens=4096,
                system=system_prompt(arm),
                tools=tools,
                messages=messages,
                **options,
            )
            called_search |= any(
                block.type == "mcp_tool_use" and block.name == "ontology_search"
                for block in response.content
            )
            if response.stop_reason in ("max_tokens", "refusal"):
                raise RuntimeError(f"model stopped with {response.stop_reason}")
            calls = [block for block in response.content if block.type == "tool_use"]
            if response.stop_reason == "pause_turn":
                messages.append({"role": "assistant", "content": response.content})
                continue
            if not calls:
                reply = "".join(block.text for block in response.content if block.type == "text")
                return reply, called_search, response.model
            messages.append({"role": "assistant", "content": response.content})
            results = []
            for block in calls:
                try:
                    result = _call(sql_client, engine, block.name, block.input)
                except Exception as exc:
                    result = {"error": str(exc)}
                results.append(
                    {
                        "type": "tool_result",
                        "tool_use_id": block.id,
                        "content": json.dumps(result),
                        "is_error": "error" in result,
                    }
                )
            messages.append({"role": "user", "content": results})
        raise RuntimeError("tool-call limit exceeded")
    finally:
        if owns_engine:
            engine.close()


def showcase_loaded(client) -> bool:
    """The showcase creates the operations domain, absent from the standard demo."""
    return any(domain.get("name") == "domains/operations" for domain in client.list_domains())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="run_eval", description=__doc__)
    parser.add_argument(
        "--arm", required=True, choices=("baseline", "knowledge", "knowledge-nohint")
    )
    parser.add_argument(
        "--backend",
        choices=("claude-cli", "anthropic", "gold", "scripted"),
        default="claude-cli",
    )
    parser.add_argument(
        "--replies",
        type=Path,
        default=None,
        help="the scripted backend's TOML of question id to SQL (required with --backend scripted)",
    )
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--mcp-config", type=Path, default=None)
    parser.add_argument("--uri", default="http://localhost:8080")
    parser.add_argument("--questions", type=Path, default=QUESTIONS_PATH)
    parser.add_argument(
        "--allow-showcase",
        action="store_true",
        help="allow evaluation against a stack with showcase knowledge",
    )
    args = parser.parse_args(argv)

    from sql_tool import SqlEngine
    from unitycatalog.knowledge.client import KnowledgeClient

    client = KnowledgeClient(args.uri, os.environ.get("UC_TOKEN"))
    if showcase_loaded(client):
        message = "showcase knowledge is present and can affect ontology search"
        logger.warning("%s", message)
        if not args.allow_showcase:
            parser.error("use a clean stack or pass --allow-showcase")
        logger.warning("proceeding because --allow-showcase was supplied")
    questions = load_questions(args.questions)
    engine = SqlEngine(client, "acme")
    gold = gold_answers(questions, engine)
    mcp_config = args.mcp_config or default_mcp_config(args.arm)
    if args.backend == "scripted" and args.replies is None:
        parser.error("--replies is required with --backend scripted")
    replies = load_replies(args.replies) if args.backend == "scripted" else None

    results = []
    models = set()
    for question in questions:
        runs = []
        for index in range(args.runs):
            run, failure = _ask_safely(
                args, question, mcp_config, engine=engine, gold=gold, replies=replies
            )
            if run is None:
                runs.append(
                    {
                        "answer": None,
                        "sql": None,
                        "correct": False,
                        "searched": None,
                        "error": failure,
                    }
                )
                _out(f"{question.id} run {index + 1}: FAILED ({failure})")
                continue
            reply, called_search, model = run
            if model:
                models.add(model)
            answer, sql = parse_answer(reply)
            correct = is_correct(gold[question.id], answer, question.kind)
            runs.append(
                {
                    "answer": answer,
                    "sql": sql,
                    "correct": correct,
                    "searched": called_search,
                }
            )
            state = "ok" if correct else "WRONG"
            _out(f"{question.id} run {index + 1}: {state} (answer: {answer!r})")
        results.append(
            {
                "id": question.id,
                "kind": question.kind,
                "gold": gold[question.id],
                "runs": runs,
                "majority": majority([run["correct"] for run in runs]),
            }
        )

    correct_runs = sum(run["correct"] for record in results for run in record["runs"])
    total_runs = sum(len(record["runs"]) for record in results)
    report = {
        "arm": args.arm,
        "backend": args.backend,
        "model": args.model,
        "resolved_models": sorted(models),
        "runs_per_question": args.runs,
        "uri": args.uri,
        "questions": results,
        "mean_per_run_accuracy": correct_runs / total_runs if total_runs else 0.0,
        "ontology_search_share": _ontology_search_share(results),
    }
    _print_report(report)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = RESULTS_DIR / f"{args.arm}-{stamp}.json"
    path.write_text(json.dumps(report, indent=2))
    _out(f"results written to {path}")
    for line in comparison_lines(args.arm, RESULTS_DIR, report):
        _out(line)
    return 0


def _ask(
    args,
    question: Question,
    mcp_config: Path,
    *,
    engine=None,
    gold: dict | None = None,
    replies: dict[str, str] | None = None,
) -> tuple[str, bool | None, str | None]:
    """One run of one question: returns (reply, called_search, model) with None
    when not exposed. The model-free backends expose no tool calls, so their
    called_search is None.
    """
    if args.backend == "anthropic":
        return _run_anthropic_detail(question.question, args.arm, args.uri, args.model)
    if args.backend == "claude-cli":
        return _run_claude_cli_detail(
            question.question, mcp_config, system_prompt(args.arm), args.model
        )
    if args.backend == "gold":
        return answer_reply(gold[question.id], question.gold_sql), None, "gold"
    return _scripted_run(question, engine, replies), None, "scripted"


def _scripted_run(question: Question, engine, replies: dict[str, str]) -> str:
    """The scripted backend: run the replies file's SQL for this question."""
    if question.id not in replies:
        raise RuntimeError(f"the replies file has no SQL for {question.id}")
    sql = replies[question.id]
    result = engine.query(sql)
    if "error" in result:
        raise RuntimeError(f"scripted SQL failed for {question.id}: {result['error']}")
    return answer_reply(_answer_value(result["rows"][0][0], question.kind), sql)


def _ask_safely(
    args, question: Question, mcp_config: Path, *, engine=None, gold=None, replies=None
) -> tuple[tuple[str, bool | None, str | None] | None, str | None]:
    """One guarded run: returns ((reply, called_search, model), failure reason).

    The detail is None when the run failed; the failure counts as a wrong run
    instead of aborting the eval.
    """
    # The model-free backends need the extras; the model backends take none.
    extras = (
        {"engine": engine, "gold": gold, "replies": replies}
        if args.backend in ("gold", "scripted")
        else {}
    )
    try:
        detail = _ask(args, question, mcp_config, **extras)
    except subprocess.TimeoutExpired:
        return None, f"timed out after {RUN_TIMEOUT_SECONDS}s"
    except Exception as error:  # one bad run must not abort the eval
        return None, f"{type(error).__name__}: {str(error)[-400:]}"
    return detail, None


def _out(line: str) -> None:
    sys.stdout.write(line + "\n")


def _ontology_search_share(results: list[dict]) -> float | None:
    """The share of exposed runs that called ontology_search; None when none expose it."""
    searched = [
        run["searched"]
        for record in results
        for run in record["runs"]
        if run["searched"] is not None
    ]
    if not searched:
        return None
    return sum(searched) / len(searched)


def _print_report(report: dict) -> None:
    _out(f"arm={report['arm']} backend={report['backend']} model={report['model']}")
    if report["resolved_models"]:
        _out(f"resolved models: {', '.join(report['resolved_models'])}")
    for record in report["questions"]:
        answers = ", ".join(str(run["answer"]) for run in record["runs"])
        state = "correct" if record["majority"] else "WRONG"
        _out(f"{record['id']} {record['kind']:8} gold={record['gold']} [{answers}] {state}")
    _out(f"mean per-run accuracy: {report['mean_per_run_accuracy']:.3f}")
    share = report["ontology_search_share"]
    shown = "n/a (no run exposed tool calls)" if share is None else f"{share:.0%}"
    _out(f"runs that called {KNOWLEDGE_TOOL}: {shown}")


def latest_baseline(results_dir: Path, backend: str | None = None) -> Path | None:
    """The newest ``baseline-*.json`` in results_dir; None when there is none.

    With a backend, the newest whose recorded backend matches — so a model run
    compares against a model baseline, not a model-free test run — and, when none
    matches, the newest of any backend. Knowledge-arm files are never picked, the
    file names carry a UTC stamp (so the newest is the last by name), and a file
    that cannot be read or parsed simply does not match the backend.
    """
    if not results_dir.is_dir():
        return None
    baselines = sorted(results_dir.glob("baseline-*.json"))
    if backend is None:
        return baselines[-1] if baselines else None
    matching = [path for path in baselines if _backend_of(path) == backend]
    return (matching or baselines)[-1] if baselines else None


def _backend_of(path: Path) -> str | None:
    """The file's recorded backend, or None when it cannot be read or parsed."""
    try:
        return json.loads(path.read_text())["backend"]
    except (OSError, ValueError, KeyError, TypeError):
        return None


def most_common_answer(runs: list[dict]) -> object:
    """The answer the most runs gave; a tie goes to the earliest run among the tied."""
    counts: dict[object, int] = {}
    first: dict[object, int] = {}
    for index, run in enumerate(runs):
        answer = run["answer"]
        if answer not in first:
            first[answer] = index
            counts[answer] = 0
        counts[answer] += 1
    if not counts:
        return None
    return max(counts, key=lambda answer: (counts[answer], -first[answer]))


def before_after_lines(baseline: dict, report: dict, baseline_path: Path) -> list[str]:
    """The before-and-after table and both accuracy lines, from two result reports.

    One row per question of this arm's report, in its order; a question the baseline
    file lacks shows ``-`` in its baseline cells. Each arm's answer is the most
    common among its runs, and correct/WRONG is the record's majority flag, so
    nothing is re-scored.
    """
    arm = report["arm"]
    from_baseline = {record["id"]: record for record in baseline["questions"]}
    lines = [
        f"comparison against {baseline_path.name} (baseline backend {baseline['backend']},"
        f" runs per question {baseline['runs_per_question']})",
        "",
        f"| question | gold | baseline answer | baseline | {arm} answer | {arm} |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for record in report["questions"]:
        earlier = from_baseline.get(record["id"])
        lines.append(
            "| {} | {} | {} | {} | {} | {} |".format(
                record["id"],
                record["gold"],
                "-" if earlier is None else _show(most_common_answer(earlier["runs"])),
                "-" if earlier is None else ("correct" if earlier["majority"] else "WRONG"),
                _show(most_common_answer(record["runs"])),
                "correct" if record["majority"] else "WRONG",
            )
        )
    lines.append("")
    lines.append(_accuracy_line("baseline", baseline))
    lines.append(_accuracy_line(arm, report))
    if baseline["backend"] != report["backend"]:
        lines.append(
            f"note: the baseline ran on backend {baseline['backend']},"
            f" this run on {report['backend']}"
        )
    return lines


def comparison_lines(arm: str, results_dir: Path, report: dict) -> list[str]:
    """The before-and-after output for one arm's just-written report; [] for baseline.

    A knowledge arm with no baseline results yet says how to make one; a latest
    baseline file that cannot be read or parsed is reported in one line without
    failing the eval, whose own results are already written. The baseline file is
    the newest from this run's backend, falling back to the newest of any backend.
    """
    if arm == "baseline":
        return []
    path = latest_baseline(results_dir, report["backend"])
    if path is None:
        return [
            "no baseline results in eval/results/ yet;"
            " run ./run_demo.sh eval baseline first for the before-and-after table"
        ]
    try:
        baseline = json.loads(path.read_text())
        return before_after_lines(baseline, report, path)
    except (OSError, ValueError, KeyError, TypeError):
        return [
            f"could not read the latest baseline results ({path.name}); no before-and-after table"
        ]


def _accuracy_line(name: str, report: dict) -> str:
    correct = sum(record["majority"] for record in report["questions"])
    total = len(report["questions"])
    return f"{name}: {correct}/{total} correct (mean per-run accuracy {report['mean_per_run_accuracy']:.3f})"


def _show(answer: object) -> str:
    return "-" if answer is None else str(answer)


if __name__ == "__main__":
    sys.exit(main())
