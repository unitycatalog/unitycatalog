"""Minimal stdio MCP server for the demo's read-only SQL and catalog tools."""

import argparse
import json
import os
import sys

from sql_tool import SqlEngine, table_full_name
from unitycatalog.knowledge.client import KnowledgeClient


def _tool(name, description, properties, required):
    return {
        "name": name,
        "description": description,
        "inputSchema": {"type": "object", "properties": properties, "required": required},
    }


TOOLS = [
    _tool(
        "run_sql",
        "Run a read-only SQL query against the demo tables. The SQL dialect is DuckDB.",
        {"sql": {"type": "string"}},
        ["sql"],
    ),
    _tool(
        "list_tables",
        "List tables in a catalog and schema.",
        {"catalog": {"type": "string"}, "schema": {"type": "string"}},
        ["catalog", "schema"],
    ),
    _tool(
        "describe_table",
        "Describe a table and its columns.",
        {"full_name": {"type": "string"}},
        ["full_name"],
    ),
]


def _call(client, engine, name, args):
    if name == "run_sql":
        return engine.query(args["sql"])
    if name == "list_tables":
        return {
            "tables": [
                {"full_name": table_full_name(t), "comment": t.get("comment")}
                for t in client.list_tables(args["catalog"], args["schema"])
            ]
        }
    if name == "describe_table":
        table = client.get_table(args["full_name"])
        return {
            "full_name": table_full_name(table),
            "comment": table.get("comment"),
            "columns": [
                {"name": c["name"], "type": c["type_text"], "comment": c.get("comment")}
                for c in table.get("columns", [])
            ],
        }
    raise ValueError("Unknown tool")


def serve(source, sink, client, engine):
    for line in source:
        if not line.strip():
            continue
        request_id = None
        try:
            request = json.loads(line)
            if isinstance(request, dict):
                request_id = request.get("id")
            if (
                not isinstance(request, dict)
                or request.get("jsonrpc") != "2.0"
                or not isinstance(request.get("method"), str)
            ):
                raise ValueError("Invalid request")
            method = request["method"]
            if "id" not in request:
                continue
            response = {"jsonrpc": "2.0", "id": request_id}
            params = request.get("params") or {}
            if method == "initialize":
                version = params.get("protocolVersion")
                response["result"] = {
                    "protocolVersion": version
                    if version in ("2025-06-18", "2025-03-26")
                    else "2025-06-18",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "demo-sql", "version": "1.0"},
                }
            elif method == "ping":
                response["result"] = {}
            elif method == "tools/list":
                response["result"] = {"tools": TOOLS}
            elif method == "tools/call":
                name = params.get("name")
                tool = next((item for item in TOOLS if item["name"] == name), None)
                arguments = params.get("arguments", {})
                if tool is None:
                    response["error"] = {"code": -32602, "message": "Unknown tool"}
                elif not isinstance(arguments, dict) or any(
                    not isinstance(arguments.get(key), str)
                    for key in tool["inputSchema"]["required"]
                ):
                    response["error"] = {"code": -32602, "message": "Invalid arguments"}
                else:
                    try:
                        result = _call(client, engine, name, arguments)
                    except Exception as exc:
                        result = {"error": str(exc)}
                    response["result"] = {
                        "content": [{"type": "text", "text": json.dumps(result)}],
                        "isError": "error" in result,
                    }
            else:
                response["error"] = {"code": -32601, "message": "Method not found"}
        except json.JSONDecodeError:
            response = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": "Parse error"},
            }
        except (ValueError, KeyError, TypeError, AttributeError):
            response = {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {"code": -32600, "message": "Invalid request"},
            }
        sink.write(json.dumps(response) + "\n")
        sink.flush()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--uri", required=True)
    parser.add_argument("--catalog", default="acme")
    args = parser.parse_args()
    transport = os.fdopen(os.dup(sys.stdout.fileno()), "w", buffering=1)
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    sys.stdout = sys.stderr
    try:
        client = KnowledgeClient(args.uri, os.environ.get("UC_TOKEN"))
        engine = SqlEngine(client, args.catalog)
        try:
            serve(sys.stdin, transport, client, engine)
        finally:
            engine.close()
    finally:
        transport.close()


if __name__ == "__main__":
    main()
