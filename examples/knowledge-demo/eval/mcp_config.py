"""Write isolated MCP configurations for the demo's eval arms."""

import json
import os
import sys
from pathlib import Path

ONTOLOGY_PATH = "/api/2.1/unity-catalog/mcp/ontology"


def make_config(arm: str, uri: str, token: str, python: str) -> dict:
    """The baseline receives only SQL; knowledge arms also receive ontology."""
    sql = {
        "command": python,
        "args": [str(Path(__file__).with_name("sql_server.py")), "--uri", uri],
        # Explicitly clear any inherited gold token in open mode.
        "env": {"UC_TOKEN": token},
    }
    servers = {"sql": sql}
    if arm != "baseline":
        ontology = {"type": "http", "url": uri.rstrip("/") + ONTOLOGY_PATH}
        if token:
            ontology["headers"] = {"Authorization": f"Bearer {token}"}
        servers["uc"] = ontology
    return {"mcpServers": servers}


def write_configs(directory: Path, uri: str, token: str, python: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for arm in ("baseline", "knowledge"):
        path = directory / f"{arm}.json"
        # Configs carry a bearer token, so create them owner-only from the start.
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        os.fchmod(fd, 0o600)
        os.ftruncate(fd, 0)
        with os.fdopen(fd, "w") as out:
            json.dump(make_config(arm, uri, token, python), out, indent=2)
            out.write("\n")


if __name__ == "__main__":
    write_configs(Path(sys.argv[1]), sys.argv[2], os.environ.get("UC_TOKEN", ""), sys.executable)
