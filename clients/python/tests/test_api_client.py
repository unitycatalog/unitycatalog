import ast
import asyncio
import importlib
import inspect
import json
import pkgutil
import signal
import subprocess
import sys
from unittest.mock import Mock

import pytest

import conftest

import unitycatalog.client.delta.api as delta_api
import unitycatalog.client.delta.models as delta_models
from unitycatalog.client import ApiClient, CatalogsApi, Configuration
from unitycatalog.client.delta.api import DeltaTablesApi
from unitycatalog.client.delta.models.delta_commit import DeltaCommit
from unitycatalog.client.delta.models.delta_create_table_request import DeltaCreateTableRequest
from unitycatalog.client.delta.models.delta_load_table_response import DeltaLoadTableResponse
from unitycatalog.client.delta.models.delta_update_table_request import DeltaUpdateTableRequest
from unitycatalog.client.models.delta_commit import DeltaCommit as UcDeltaCommit


def test_api_client_created_outside_event_loop_can_send_requests():
    api_client = ApiClient(
        Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
    )

    async def list_catalog_names():
        try:
            response = await CatalogsApi(api_client).list_catalogs()
            return [catalog.name for catalog in response.catalogs]
        finally:
            await api_client.close()

    assert "unity" in asyncio.run(list_catalog_names())


def test_api_client_that_never_sent_a_request_can_be_closed():
    api_client = ApiClient(
        Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
    )

    asyncio.run(api_client.close())


def test_api_client_with_retries_creates_and_closes_retry_client_lazily():
    api_client = ApiClient(
        Configuration(host="http://localhost:8080/api/2.1/unity-catalog", retries=3)
    )
    rest_client = api_client.rest_client
    assert rest_client.pool_manager is None
    assert rest_client.retry_client is None

    async def list_catalogs_then_close():
        try:
            await CatalogsApi(api_client).list_catalogs()
            assert rest_client.pool_manager is not None
            assert rest_client.retry_client is not None
        finally:
            await api_client.close()

    asyncio.run(list_catalogs_then_close())
    assert rest_client.pool_manager.closed


def test_api_client_created_outside_event_loop_can_send_delta_requests():
    api_client = ApiClient(
        Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
    )

    async def load_numbers_column_names():
        try:
            response = await DeltaTablesApi(api_client).load_table("unity", "default", "numbers")
            return {field.name for field in response.metadata.columns.fields}
        finally:
            await api_client.close()

    assert asyncio.run(load_numbers_column_names()) == {"as_int", "as_double"}


def test_api_client_deserializes_delta_responses_with_delta_models():
    assert DeltaCommit is not UcDeltaCommit
    commit = {
        "version": 3,
        "timestamp": 1700000000000,
        "file-name": "00000000000000000003.uuid.json",
        "file-size": 512,
        "file-modification-timestamp": 1700000000001,
    }
    response = {
        "metadata": {
            "etag": "1",
            "table-type": "MANAGED",
            "table-uuid": "6a1e7ed8-0d43-4ae3-8a27-3e5e0a3fb6c1",
            "location": "file:///tmp/numbers",
            "created-time": 1700000000000,
            "updated-time": 1700000000000,
            "columns": {
                "type": "struct",
                "fields": [
                    {
                        "name": "id",
                        "type": "long",
                        "nullable": False,
                        "metadata": {"comment": "c", "delta.columnMapping.id": 1},
                    }
                ],
            },
            "properties": {},
        },
        "commits": [commit],
    }
    api_client = ApiClient(
        Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
    )

    table = api_client.deserialize(json.dumps(response), "DeltaLoadTableResponse", "application/json")

    assert isinstance(table, DeltaLoadTableResponse)
    assert [type(c) for c in table.commits] == [DeltaCommit]
    assert table.commits[0].to_dict() == commit
    assert table.metadata.columns.fields[0].type.to_dict() == "long"
    assert table.metadata.columns.fields[0].metadata.to_dict() == {
        "comment": "c",
        "delta.columnMapping.id": 1,
    }
    assert table.metadata.columns.to_dict() == response["metadata"]["columns"]


def _delta_api_response_types():
    for module_info in pkgutil.iter_modules(delta_api.__path__):
        module = importlib.import_module(f"{delta_api.__name__}.{module_info.name}")
        for node in ast.walk(ast.parse(inspect.getsource(module))):
            if isinstance(node, ast.AnnAssign) and getattr(node.target, "id", None) == "_response_types_map":
                yield from (value.value for value in node.value.values if value.value is not None)


def test_every_delta_api_response_type_resolves_to_its_delta_model():
    response_types = set(_delta_api_response_types())
    assert "DeltaLoadTableResponse" in response_types
    api_client = ApiClient(
        Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
    )

    resolved = {name: api_client._lookup_model(name) for name in response_types}

    assert resolved == {name: getattr(delta_models, name) for name in response_types}


def test_lookup_model_raises_for_an_unknown_name():
    api_client = ApiClient(
        Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
    )

    with pytest.raises(AttributeError, match="no model named 'NoSuchModel'"):
        api_client._lookup_model("NoSuchModel")


STRUCT_COLUMNS = {
    "type": "struct",
    "fields": [
        {
            "name": "id",
            "type": "long",
            "nullable": False,
            "metadata": {"comment": "c", "delta.columnMapping.id": 1},
        },
        {
            "name": "price",
            "type": "decimal(10,2)",
            "nullable": True,
            "metadata": {},
        },
        {
            "name": "points",
            "type": {
                "type": "array",
                "element-type": {
                    "type": "struct",
                    "fields": [
                        {"name": "x", "type": "double", "nullable": True, "metadata": {"comment": "x"}},
                    ],
                },
                "contains-null": True,
            },
            "nullable": True,
            "metadata": {},
        },
        {
            "name": "tags",
            "type": {
                "type": "map",
                "key-type": "string",
                "value-type": "string",
                "value-contains-null": True,
            },
            "nullable": True,
            "metadata": {},
        },
    ],
}


def test_api_client_serializes_delta_requests_with_struct_columns():
    request = {
        "name": "t",
        "location": "s3://bucket/t",
        "table-type": "MANAGED",
        "columns": STRUCT_COLUMNS,
        "protocol": {"min-reader-version": 3, "min-writer-version": 7},
        "properties": {"delta.enableDeletionVectors": "true"},
        "last-commit-timestamp-ms": 1,
    }
    api_client = ApiClient(
        Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
    )

    body = api_client.sanitize_for_serialization(DeltaCreateTableRequest.from_dict(request))

    assert body == request


ASSERT_TABLE_UUID = {"type": "assert-table-uuid", "uuid": "6a1e7ed8-0d43-4ae3-8a27-3e5e0a3fb6c1"}


@pytest.mark.parametrize(
    "requirement",
    [ASSERT_TABLE_UUID, {"type": "assert-etag", "etag": "7"}],
    ids=lambda requirement: requirement["type"],
)
def test_api_client_serializes_each_delta_update_requirement(requirement):
    request = {
        "requirements": [requirement],
        "updates": [{"action": "set-table-comment", "comment": "c"}],
    }
    api_client = ApiClient(
        Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
    )

    body = api_client.sanitize_for_serialization(DeltaUpdateTableRequest.from_dict(request))

    assert body == request


@pytest.mark.parametrize(
    "update",
    [
        {"action": "set-columns", "columns": STRUCT_COLUMNS},
        {"action": "set-properties", "updates": {"delta.appendOnly": "true"}},
        {"action": "remove-properties", "removals": ["delta.appendOnly"]},
        {"action": "set-table-comment", "comment": "c"},
        {
            "action": "add-commit",
            "commit": {
                "version": 3,
                "timestamp": 1700000000000,
                "file-name": "00000000000000000003.uuid.json",
                "file-size": 512,
                "file-modification-timestamp": 1700000000001,
            },
            "uniform": {
                "iceberg": {
                    "metadata-location": "s3://bucket/t/metadata/v1.metadata.json",
                    "converted-delta-version": 3,
                    "converted-delta-timestamp": 1700000000000,
                }
            },
        },
        {"action": "set-latest-backfilled-version", "latest-published-version": 2},
        {
            "action": "set-protocol",
            "protocol": {
                "min-reader-version": 3,
                "min-writer-version": 7,
                "reader-features": ["columnMapping"],
                "writer-features": ["columnMapping"],
            },
        },
        {
            "action": "set-domain-metadata",
            "updates": {
                "delta.clustering": {"clusteringColumns": [["id"]]},
                "delta.rowTracking": {"rowIdHighWaterMark": 10},
            },
        },
        {"action": "remove-domain-metadata", "domains": ["delta.clustering"]},
        {"action": "set-partition-columns", "partition-columns": ["id"]},
        {"action": "update-metadata-snapshot-version", "last-commit-version": 3, "last-commit-timestamp-ms": 1},
        # Falsy values must be sent, not dropped.
        pytest.param({"action": "set-properties", "updates": {}}, id="set-properties-empty"),
        pytest.param({"action": "remove-properties", "removals": []}, id="remove-properties-empty"),
        pytest.param({"action": "set-table-comment", "comment": ""}, id="set-table-comment-empty"),
        pytest.param(
            {"action": "set-latest-backfilled-version", "latest-published-version": 0},
            id="set-latest-backfilled-version-zero",
        ),
        pytest.param(
            {"action": "update-metadata-snapshot-version", "last-commit-version": 0, "last-commit-timestamp-ms": 0},
            id="update-metadata-snapshot-version-zero",
        ),
        # An unset Optional field is left out, not sent as null.
        pytest.param(
            {
                "action": "add-commit",
                "commit": {
                    "version": 0,
                    "timestamp": 1700000000000,
                    "file-name": "00000000000000000000.uuid.json",
                    "file-size": 512,
                    "file-modification-timestamp": 1700000000001,
                },
            },
            id="add-commit-without-uniform",
        ),
    ],
    ids=lambda update: update["action"],
)
def test_api_client_serializes_each_delta_update_action(update):
    request = {"requirements": [ASSERT_TABLE_UUID], "updates": [update]}
    api_client = ApiClient(
        Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
    )

    body = api_client.sanitize_for_serialization(DeltaUpdateTableRequest.from_dict(request))

    assert body == request


@pytest.mark.parametrize(
    "columns",
    [
        pytest.param("long", id="primitive"),
        pytest.param({"type": "array", "element-type": "long", "contains-null": True}, id="array"),
        pytest.param({"type": "struct"}, id="struct-without-fields"),
    ],
)
def test_delta_update_table_request_rejects_a_malformed_set_columns_update(columns):
    request = {"requirements": [ASSERT_TABLE_UUID], "updates": [{"action": "set-columns", "columns": columns}]}

    with pytest.raises(ValueError, match="Expected a struct type with 'fields'"):
        DeltaUpdateTableRequest.from_dict(request)


def test_uc_server_keeps_generated_credentials_out_of_checkout(uc_server, etc_conf_before_server):
    # The server must write its signing keys into the fixture's own folder; the checkout's
    # etc/conf, including any files already there, stays as it was before startup.
    assert (uc_server / "private_key.der").exists()
    assert (uc_server / "public_key.der").exists()

    assert conftest.snapshot_etc_conf() == etc_conf_before_server


def test_uc_server_fixture_fails_when_the_port_is_taken(uc_server):
    # uc_server already holds the port, so a second launch must fail instead of reporting the
    # first server as its own.
    fixture = inspect.unwrap(conftest.uc_server)
    with pytest.raises(Exception, match="^Port 8080 is already in use by another process$"):
        next(fixture(etc_conf_before_server={}))


def test_uc_server_fixture_ignores_a_listener_that_appears_after_the_port_check(
        monkeypatch, uc_server):
    # Another server answers on the port once the port check is past, while our child never starts
    # serving. The session's uc_server plays that other server. The fixture only polls its own
    # observability port, so it must not report ready on that server's answer, and the failed
    # nested run must leave the session server's log in place.
    log_path = uc_server / "server_log.txt"
    size_before = log_path.stat().st_size
    child = "import time\ntime.sleep(60)\n"
    real_popen = subprocess.Popen
    monkeypatch.setattr(conftest, "port_is_taken", lambda port: False)
    monkeypatch.setattr(conftest, "STARTUP_POLL_SECONDS", 0.01)
    monkeypatch.setattr(
        conftest.subprocess, "Popen",
        lambda args, **kwargs: real_popen([sys.executable, "-c", child], **kwargs))
    fixture = inspect.unwrap(conftest.uc_server)
    with pytest.raises(Exception, match="took too long"):
        next(fixture(etc_conf_before_server={}))

    assert log_path.stat().st_size >= size_before


@pytest.mark.parametrize(
    "name",
    ["UC_SERVER_TOKEN_SIGNING_PRIVATE_KEY_FILE", "server.token-signing-private-key-file"],
)
def test_uc_server_fixture_forces_generated_key_mode(monkeypatch, name):
    # A signing key file named in the developer's shell or in server.properties would make the
    # server sign with that key and write no private_key.der into the fixture's own folder. The
    # launched environment sets the exact-name entry to an empty string, which wins over both.
    monkeypatch.setenv(name, "/keys/developer-key.pem")
    monkeypatch.setattr(conftest, "port_is_taken", lambda port: False)
    monkeypatch.setattr(conftest, "STARTUP_POLL_SECONDS", 0.01)
    launched_env = {}
    real_popen = subprocess.Popen

    def fake_popen(args, **kwargs):
        launched_env.update(kwargs["env"])
        return real_popen([sys.executable, "-c", "import time\ntime.sleep(60)\n"], **kwargs)

    monkeypatch.setattr(conftest.subprocess, "Popen", fake_popen)
    fixture = inspect.unwrap(conftest.uc_server)
    with pytest.raises(Exception, match="took too long"):
        next(fixture(etc_conf_before_server={}))

    assert launched_env["server.token-signing-private-key-file"] == ""
    assert "UC_SERVER_TOKEN_SIGNING_PRIVATE_KEY_FILE" not in launched_env


def test_uc_server_fixture_reports_early_exit(monkeypatch):
    # A child that exits at once makes the fixture fail with the child's output in the message.
    child = "import sys\nprint('startup failed')\nsys.exit(3)\n"
    real_popen = subprocess.Popen
    monkeypatch.setattr(conftest, "port_is_taken", lambda port: False)
    monkeypatch.setattr(conftest, "STARTUP_POLL_SECONDS", 0.01)
    monkeypatch.setattr(
        conftest.subprocess, "Popen",
        lambda args, **kwargs: real_popen([sys.executable, "-c", child], **kwargs))
    fixture = inspect.unwrap(conftest.uc_server)
    with pytest.raises(Exception, match=r"^Server exited with code 3\. Log:\nstartup failed\n$"):
        next(fixture(etc_conf_before_server={}))


def test_uc_server_fixture_stops_and_reaps_its_server_on_teardown(monkeypatch):
    # Closing the fixture sends SIGTERM to the server's process group and waits for it before the
    # configuration folder is removed.
    children = []
    real_popen = subprocess.Popen

    def fake_popen(args, **kwargs):
        children.append(real_popen([sys.executable, "-c", "import time\ntime.sleep(60)\n"], **kwargs))
        return children[0]

    monkeypatch.setattr(conftest, "port_is_taken", lambda port: False)
    monkeypatch.setattr(conftest.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(conftest.requests, "get", lambda url, timeout: Mock(status_code=200))
    generator = inspect.unwrap(conftest.uc_server)(etc_conf_before_server={})
    conf_dir = next(generator)
    assert conf_dir.is_dir()

    generator.close()

    assert children[0].returncode == -signal.SIGTERM
    assert not conf_dir.exists()
