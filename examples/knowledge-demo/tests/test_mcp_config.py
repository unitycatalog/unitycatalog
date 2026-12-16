"""The demo keeps SQL local and connects knowledge arms to the server."""

import json
from io import StringIO
from pathlib import Path

import mcp_config
import pytest
import sql_server

pytestmark = pytest.mark.knowledge_loop


def test_arm_configs_separate_sql_and_ontology():
    baseline = mcp_config.make_config("baseline", "http://localhost:9000/", "token", "/python")
    knowledge = mcp_config.make_config("knowledge", "http://localhost:9000/", "token", "/python")
    assert set(baseline["mcpServers"]) == {"sql"}
    assert set(knowledge["mcpServers"]) == {"sql", "uc"}
    assert knowledge["mcpServers"]["uc"] == {
        "type": "http",
        "url": "http://localhost:9000/api/2.1/unity-catalog/mcp/ontology",
        "headers": {"Authorization": "Bearer token"},
    }
    assert (
        "headers"
        not in mcp_config.make_config("knowledge", "http://localhost:9000", "", "/python")[
            "mcpServers"
        ]["uc"]
    )
    assert Path(baseline["mcpServers"]["sql"]["args"][0]).name == "sql_server.py"


def test_stdio_server_protocol_and_sql_calls():
    class Engine:
        def query(self, sql):
            return {"rows": [[1]]} if sql == "SELECT 1" else {"error": "Only SELECT"}

    class Client:
        def list_tables(self, catalog, schema):
            return [{"catalog_name": catalog, "schema_name": schema, "name": "t"}]

        def get_table(self, full_name):
            return {"catalog_name": "acme", "schema_name": "sales", "name": "t", "columns": []}

    requests = [
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2025-06-18"},
        },
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "run_sql", "arguments": {"sql": "SELECT 1"}},
        },
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "run_sql", "arguments": {"sql": "DROP TABLE t"}},
        },
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {"name": "unknown", "arguments": {}},
        },
    ]
    output = StringIO()
    sql_server.serve(
        StringIO("\n".join(map(json.dumps, requests)) + "\n"), output, Client(), Engine()
    )
    responses = [json.loads(line) for line in output.getvalue().splitlines()]
    assert [r["id"] for r in responses] == [1, 2, 3, 4, 5]
    assert responses[0]["result"]["protocolVersion"] == "2025-06-18"
    assert {t["name"] for t in responses[1]["result"]["tools"]} == {
        "run_sql",
        "list_tables",
        "describe_table",
    }
    assert json.loads(responses[2]["result"]["content"][0]["text"])["rows"] == [[1]]
    assert responses[3]["result"]["isError"] is True
    assert responses[4]["error"]["code"] == -32602


def test_cli_allows_sql_and_ontology_tools(monkeypatch, tmp_path):
    import run_eval

    def capture(command, cwd, timeout):
        assert command[command.index("--allowedTools") + 1] == "mcp__sql__*"
        allowed = command[command.index("--allowedTools") + 1 : command.index("--disallowedTools")]
        disallowed = command[
            command.index("--disallowedTools") + 1 : command.index("--append-system-prompt")
        ]
        assert allowed == [
            "mcp__sql__*",
            "mcp__uc__ontology_search",
            "mcp__uc__ontology_get_asset_info",
        ]
        assert disallowed == [
            "mcp__uc__ontology_create_page",
            "mcp__uc__ontology_submit_feedback",
            "mcp__uc__ontology_list_domains",
        ]
        return 0, '{"type":"result","result":"ok"}', ""

    monkeypatch.setattr(run_eval, "_communicate_or_kill", capture)
    assert (
        run_eval._run_claude_cli_detail("question", tmp_path / "config", "prompt", "model")[0]
        == "ok"
    )


def test_api_backend_keeps_sql_local_and_enables_ontology_only_for_knowledge(monkeypatch):
    import sys
    from types import SimpleNamespace as NS

    import run_eval

    calls = []

    class Messages:
        def create(self, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                return NS(
                    content=[
                        NS(type="tool_use", id="call-1", name="run_sql", input={"sql": "SELECT 1"})
                    ],
                    model="model",
                    stop_reason="tool_use",
                )
            return NS(content=[NS(type="text", text="done")], model="model", stop_reason="end_turn")

    monkeypatch.setitem(
        sys.modules, "anthropic", NS(Anthropic=lambda: NS(beta=NS(messages=Messages())))
    )
    monkeypatch.setenv("UC_TOKEN", "admin-secret")
    monkeypatch.setenv("UC_AGENT_TOKEN", "secret")
    engine = NS(query=lambda sql: {"rows": [[1]]})
    reply, searched, _ = run_eval._run_anthropic_detail(
        "q", "knowledge", "https://uc.example", "model", engine=engine, sql_client=object()
    )
    assert reply == "done"
    assert searched is False
    assert calls[0]["mcp_servers"] == [
        {
            "type": "url",
            "url": "https://uc.example/api/2.1/unity-catalog/mcp/ontology",
            "name": "uc",
            "authorization_token": "secret",
        }
    ]
    assert any(t.get("name") == "run_sql" for t in calls[0]["tools"])
    toolset = next(t for t in calls[0]["tools"] if t.get("mcp_server_name") == "uc")
    assert toolset["default_config"] == {"enabled": False}
    assert toolset["configs"] == {
        "ontology_search": {"enabled": True},
        "ontology_get_asset_info": {"enabled": True},
    }
    assert json.loads(calls[1]["messages"][-1]["content"][0]["content"])["rows"] == [[1]]
    calls.clear()
    run_eval._run_anthropic_detail(
        "q", "baseline", "https://uc.example", "model", engine=engine, sql_client=object()
    )
    assert "mcp_servers" not in calls[0]
    assert all(t.get("mcp_server_name") != "uc" for t in calls[0]["tools"])


def test_stdio_server_rejects_bad_messages_and_invalid_tool_arguments():
    requests = [
        "{bad json",
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "run_sql", "arguments": {}},
            }
        ),
        json.dumps({"jsonrpc": "2.0", "id": 2, "method": "unknown"}),
    ]
    output = StringIO()
    sql_server.serve(StringIO("\n".join(requests) + "\n"), output, object(), object())
    responses = [json.loads(line) for line in output.getvalue().splitlines()]
    assert responses[0]["error"]["code"] == -32700
    assert responses[1]["error"]["code"] == -32602
    assert responses[2]["error"]["code"] == -32601


def test_write_configs_restricts_permissions_even_for_existing_file(tmp_path):
    path = tmp_path / "baseline.json"
    path.write_text("old")
    path.chmod(0o644)
    mcp_config.write_configs(tmp_path, "http://localhost:9000", "secret", "/python")
    assert path.stat().st_mode & 0o777 == 0o600
    assert json.loads(path.read_text())["mcpServers"]["sql"]["env"]["UC_TOKEN"] == "secret"
    assert (tmp_path / "knowledge.json").stat().st_mode & 0o777 == 0o600


def test_config_permissions_are_restricted_before_existing_file_is_truncated(tmp_path, monkeypatch):
    path = tmp_path / "baseline.json"
    path.write_text("old")
    path.chmod(0o644)
    original = mcp_config.os.fchmod
    observed = []

    def chmod(fd, mode):
        observed.append(path.read_text())
        return original(fd, mode)

    monkeypatch.setattr(mcp_config.os, "fchmod", chmod)
    mcp_config.write_configs(tmp_path, "http://localhost:9000", "secret", "/python")
    assert observed[0] == "old"


def test_api_backend_continues_paused_server_tools_and_rejects_truncation(monkeypatch):
    import sys
    from types import SimpleNamespace as NS

    import pytest
    import run_eval

    responses = [
        NS(content=[NS(type="text", text="working")], model="model", stop_reason="pause_turn"),
        NS(content=[NS(type="text", text="done")], model="model", stop_reason="end_turn"),
    ]
    calls = []

    class Messages:
        def create(self, **kwargs):
            calls.append(kwargs["messages"][:])
            return responses.pop(0)

    monkeypatch.setitem(
        sys.modules, "anthropic", NS(Anthropic=lambda: NS(beta=NS(messages=Messages())))
    )
    assert (
        run_eval._run_anthropic_detail(
            "q", "baseline", "https://uc.example", "model", engine=object(), sql_client=object()
        )[0]
        == "done"
    )
    assert calls[1][-1]["role"] == "assistant"
    responses.append(
        NS(content=[NS(type="text", text="partial")], model="model", stop_reason="max_tokens")
    )
    with pytest.raises(RuntimeError, match="max_tokens"):
        run_eval._run_anthropic_detail(
            "q", "baseline", "https://uc.example", "model", engine=object(), sql_client=object()
        )


def test_stdio_versions_ping_and_invalid_requests():
    requests = [
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2025-03-26"},
        },
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "initialize",
            "params": {"protocolVersion": "unsupported"},
        },
        {"jsonrpc": "2.0", "id": 3, "method": "ping"},
        {"jsonrpc": "1.0", "id": 4, "method": "ping"},
        {"jsonrpc": "2.0", "id": 5},
    ]
    output = StringIO()
    sql_server.serve(
        StringIO("\n\n" + "\n".join(map(json.dumps, requests)) + "\n"), output, object(), object()
    )
    responses = [json.loads(line) for line in output.getvalue().splitlines()]
    assert [r["id"] for r in responses] == [1, 2, 3, 4, 5]
    assert responses[0]["result"]["protocolVersion"] == "2025-03-26"
    assert responses[1]["result"]["protocolVersion"] == "2025-06-18"
    assert responses[2]["result"] == {}
    assert responses[3]["error"]["code"] == -32600
    assert responses[4]["error"]["code"] == -32600


def test_config_refuses_symlink(tmp_path):
    target = tmp_path / "victim"
    target.write_text("unchanged")
    (tmp_path / "baseline.json").symlink_to(target)
    with pytest.raises(OSError):
        mcp_config.write_configs(tmp_path, "http://localhost:9000", "secret", "/python")
    assert target.read_text() == "unchanged"


def test_showcase_guard_checks_domains():
    import run_eval

    class Catalog:
        def __init__(self, domains):
            self.domains = domains

        def list_domains(self):
            return iter({"name": name} for name in self.domains)

    assert not run_eval.showcase_loaded(Catalog(["domains/finance", "domains/marketing"]))
    assert run_eval.showcase_loaded(Catalog(["domains/operations"]))


def test_system_prompt_is_the_pinned_prompt():
    import run_eval

    assert (
        run_eval.SYSTEM_PROMPT_TEMPLATE
        == """You are a data analyst at Acme. The data runs through 2026-11-30; treat that as the reporting date
unless the question gives another. Answer the question about Acme's data in Unity Catalog. Use the tools
to inspect tables and run SQL (DuckDB; tables are acme.sales.<table>).
{KNOWLEDGE_LINE}
End your reply with exactly one line:
ANSWER: {"answer": <number or string>, "sql": "<the final SQL you ran>"}
Round money to 2 decimals and percentages to 2 decimals, and give them as plain numbers, such as 4.25.
For a category, give exactly the stored value, such as web."""
    )
    assert run_eval.KNOWLEDGE_LINES["knowledge"] == (
        "Before writing SQL for a business metric or term, look it up with ontology_search and ontology_get_asset_info and follow the definitions you find."
    )
    assert "The SQL dialect is DuckDB." in next(
        t["description"] for t in sql_server.TOOLS if t["name"] == "run_sql"
    )


@pytest.fixture
def catalog_client():
    class FakeClient:
        def list_tables(self, catalog, schema):
            return [
                {
                    "catalog_name": catalog,
                    "schema_name": schema,
                    "name": "orders",
                    "comment": "Orders",
                }
            ]

        def get_table(self, full_name):
            catalog, schema, name = full_name.split(".")
            return {
                "catalog_name": catalog,
                "schema_name": schema,
                "name": name,
                "comment": "Orders",
                "columns": [{"name": "id", "type_text": "BIGINT", "comment": "key"}],
            }

    return FakeClient()


@pytest.fixture
def sql_engine(tmp_path):
    import duckdb
    from sql_tool import SqlEngine

    path = tmp_path / "orders"
    path.mkdir()
    duckdb.sql("SELECT i FROM range(3) t(i)").write_parquet(str(path / "part-0.parquet"))
    engine = SqlEngine.from_paths({"acme.sales.orders": path})
    yield engine
    engine.close()


def test_list_tables_returns_full_names_and_comments(catalog_client, sql_engine):
    assert sql_server._call(
        catalog_client, sql_engine, "list_tables", {"catalog": "acme", "schema": "sales"}
    ) == {"tables": [{"full_name": "acme.sales.orders", "comment": "Orders"}]}


def test_table_infos_without_full_name_are_composed(catalog_client, sql_engine):
    listed = sql_server._call(
        catalog_client, sql_engine, "list_tables", {"catalog": "acme", "schema": "sales"}
    )
    described = sql_server._call(
        catalog_client, sql_engine, "describe_table", {"full_name": "acme.sales.orders"}
    )
    assert listed["tables"][0]["full_name"] == "acme.sales.orders"
    assert described["full_name"] == "acme.sales.orders"


def test_describe_table_without_knowledge_has_no_knowledge_key(catalog_client, sql_engine):
    described = sql_server._call(
        catalog_client, sql_engine, "describe_table", {"full_name": "acme.sales.orders"}
    )
    assert described == {
        "full_name": "acme.sales.orders",
        "comment": "Orders",
        "columns": [{"name": "id", "type": "BIGINT", "comment": "key"}],
    }


def test_api_error_becomes_error_result(catalog_client, sql_engine):
    from unitycatalog.knowledge.errors import KnowledgeApiError

    def fail(full_name):
        raise KnowledgeApiError(403, "PERMISSION_DENIED", "no")

    catalog_client.get_table = fail
    request = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "describe_table", "arguments": {"full_name": "acme.sales.orders"}},
    }
    output = StringIO()
    sql_server.serve(StringIO(json.dumps(request) + "\n"), output, catalog_client, sql_engine)
    result = json.loads(output.getvalue())["result"]
    assert result["isError"] is True
    assert "PERMISSION_DENIED" in json.loads(result["content"][0]["text"])["error"]


def test_run_sql_reads_the_loaded_table(catalog_client, sql_engine):
    result = sql_server._call(
        catalog_client,
        sql_engine,
        "run_sql",
        {"sql": "SELECT count(*) AS c FROM acme.sales.orders"},
    )
    assert result["rows"] == [[3]]
    assert result["truncated"] is False


def test_api_backend_creates_agent_engine_with_agent_not_gold_token(monkeypatch):
    import sys
    from types import SimpleNamespace as NS

    import run_eval
    import sql_tool
    import unitycatalog.knowledge.client as client_module

    received = []

    class Client:
        def __init__(self, uri, token):
            received.append((uri, token))

    class Engine:
        def __init__(self, client, catalog):
            assert isinstance(client, Client)
            received.append(catalog)

        def close(self):
            received.append("closed")

    class Messages:
        def create(self, **kwargs):
            return NS(content=[NS(type="text", text="ok")], model="model", stop_reason="end_turn")

    monkeypatch.setenv("UC_TOKEN", "admin-token")
    monkeypatch.setenv("UC_AGENT_TOKEN", "analyst-token")
    monkeypatch.setattr(client_module, "KnowledgeClient", Client)
    monkeypatch.setattr(sql_tool, "SqlEngine", Engine)
    monkeypatch.setitem(
        sys.modules, "anthropic", NS(Anthropic=lambda: NS(beta=NS(messages=Messages())))
    )
    assert run_eval._run_anthropic_detail("q", "baseline", "https://uc.example", "model")[0] == "ok"
    assert received == [("https://uc.example", "analyst-token"), "acme", "closed"]


def test_showcase_guard_rejects_and_override_warns(monkeypatch, caplog):
    import run_eval
    import sql_tool
    import unitycatalog.knowledge.client as client_module

    class Client:
        def __init__(self, uri, token):
            pass

        def list_domains(self):
            return iter([{"name": "domains/operations"}])

    class ReachedEngine(Exception):
        pass

    monkeypatch.setattr(client_module, "KnowledgeClient", Client)
    monkeypatch.setattr(run_eval, "load_questions", lambda path: [])

    def stop(*args):
        raise ReachedEngine()

    monkeypatch.setattr(sql_tool, "SqlEngine", stop)
    with pytest.raises(SystemExit) as error:
        run_eval.main(["--arm", "knowledge"])
    assert error.value.code == 2
    with pytest.raises(ReachedEngine):
        run_eval.main(["--arm", "knowledge", "--allow-showcase"])
    assert "showcase knowledge is present" in caplog.text


def test_stdio_transport_diverts_non_protocol_stdout():
    import os
    import subprocess
    import sys

    script = """import os,sys
import sql_server
class FakeClient:
    def __init__(self,*args): pass
class FakeEngine:
    def __init__(self,*args):
        os.write(1, b"native noise\\n")
        print("python noise")
    def close(self): pass
sql_server.KnowledgeClient=FakeClient
sql_server.SqlEngine=FakeEngine
sys.argv=["sql_server.py","--uri","unused"]
sql_server.main()
"""
    request = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}) + "\n"
    env = dict(os.environ, PYTHONPATH=str(Path(sql_server.__file__).parent))
    result = subprocess.run(
        [sys.executable, "-c", script],
        input=request,
        text=True,
        capture_output=True,
        env=env,
        timeout=20,
        check=True,
    )
    assert json.loads(result.stdout) == {"jsonrpc": "2.0", "id": 1, "result": {}}
    assert "native noise" in result.stderr and "python noise" in result.stderr


def test_open_mode_config_does_not_inherit_gold_token():
    config = mcp_config.make_config("knowledge", "http://localhost:9000", "", "/python")
    assert config["mcpServers"]["sql"]["env"]["UC_TOKEN"] == ""
    assert "headers" not in config["mcpServers"]["uc"]
