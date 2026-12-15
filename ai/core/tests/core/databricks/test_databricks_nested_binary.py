import asyncio
import json
from unittest.mock import MagicMock, patch

import pytest
from databricks.sdk.service.sql import StatementState

from unitycatalog.ai.core.databricks import (
    DatabricksFunctionClient,
    get_execute_function_sql_command,
    get_execute_function_sql_stmt,
)
from unitycatalog.ai.test_utils.function_utils import generate_function_info_with_params

ARRAY_OF_BINARY = (
    "array<binary>",
    {"type": "array", "elementType": "binary", "containsNull": True},
)
MAP_OF_BINARY = (
    "map<string,binary>",
    {"type": "map", "keyType": "string", "valueType": "binary", "valueContainsNull": True},
)
MAP_WITH_BINARY_KEYS = (
    "map<binary,int>",
    {"type": "map", "keyType": "binary", "valueType": "integer", "valueContainsNull": True},
)
ARRAY_OF_STRUCT = (
    "array<struct<b:binary,tags:map<string,binary>>>",
    {
        "type": "array",
        "elementType": {
            "type": "struct",
            "fields": [
                {"name": "b", "type": "binary", "nullable": True, "metadata": {}},
                {"name": "tags", "type": MAP_OF_BINARY[1], "nullable": True, "metadata": {}},
            ],
        },
        "containsNull": True,
    },
)
ARRAY_OF_ARRAY = (
    "array<array<binary>>",
    {"type": "array", "elementType": ARRAY_OF_BINARY[1], "containsNull": True},
)


def sent_json(build_sql, function_info, value):
    """Returns the JSON text that the SQL built by `build_sql` passes to `from_json`."""
    param = function_info.input_params.parameters[0]
    sql = build_sql(function_info, {param.name: value})
    if build_sql is get_execute_function_sql_command:
        prefix = "from_json('"
        start = sql.sql_query.index(prefix) + len(prefix)
        end = sql.sql_query.rindex(f"', '{param.type_text}')")
        return sql.sql_query[start:end]
    return next(p.value for p in sql.parameters if p.name == param.name)


BUILDERS = pytest.mark.parametrize(
    "build_sql",
    [get_execute_function_sql_command, get_execute_function_sql_stmt],
    ids=["serverless", "warehouse"],
)


@BUILDERS
@pytest.mark.parametrize(
    ("param_type", "value", "expected"),
    [
        (ARRAY_OF_BINARY, [b"hi", b"\xff\x00", None], ["aGk=", "/wA=", None]),
        (ARRAY_OF_BINARY, (b"hi", bytearray(b"\xff\x00")), ["aGk=", "/wA="]),
        (MAP_OF_BINARY, {"a": b"hi"}, {"a": "aGk="}),
        (MAP_WITH_BINARY_KEYS, {b"hi": 1}, {"aGk=": 1}),
        (
            ARRAY_OF_STRUCT,
            [{"b": b"\xff\x00", "tags": {"t": bytearray(b"hi")}}, {"b": None, "tags": {}}],
            [{"b": "/wA=", "tags": {"t": "aGk="}}, {"b": None, "tags": {}}],
        ),
        # The base64 text that tool calls send is passed as it is, not encoded again.
        (ARRAY_OF_BINARY, ["aGk=", "/wA="], ["aGk=", "/wA="]),
        (MAP_WITH_BINARY_KEYS, {"aGk=": 1}, {"aGk=": 1}),
        (
            ARRAY_OF_STRUCT,
            [{"b": "/wA=", "tags": {"t": "aGk="}}],
            [{"b": "/wA=", "tags": {"t": "aGk="}}],
        ),
    ],
)
def test_nested_bytes_are_sent_as_base64_text(build_sql, param_type, value, expected):
    function_info = generate_function_info_with_params({"x": param_type})

    assert json.loads(sent_json(build_sql, function_info, value)) == expected


@BUILDERS
def test_shared_nested_value_is_not_a_circular_reference(build_sql):
    function_info = generate_function_info_with_params({"x": ARRAY_OF_ARRAY})
    shared = [b"hi"]

    assert json.loads(sent_json(build_sql, function_info, [shared, shared])) == [
        ["aGk="],
        ["aGk="],
    ]


def _circular_list():
    value = [b"hi"]
    value.append(value)
    return value


def _circular_dict():
    value = {"t": b"hi"}
    value["self"] = value
    return value


@BUILDERS
@pytest.mark.parametrize(
    ("param_type", "value", "match"),
    [
        (MAP_WITH_BINARY_KEYS, {b"hi": 1, "aGk=": 2}, r"b'hi'.*'aGk='"),
        (MAP_WITH_BINARY_KEYS, {"aGk=": 2, b"hi": 1}, r"'aGk='.*b'hi'"),
        (ARRAY_OF_ARRAY, _circular_list(), "Circular reference detected"),
        (MAP_OF_BINARY, _circular_dict(), "Circular reference detected"),
    ],
    ids=["bytes-key-first", "text-key-first", "circular-list", "circular-dict"],
)
def test_nested_bytes_that_cannot_be_sent_raise(build_sql, param_type, value, match):
    function_info = generate_function_info_with_params({"x": param_type})

    with pytest.raises(ValueError, match=match):
        sent_json(build_sql, function_info, value)


def _blobs_function_info():
    return generate_function_info_with_params({"blobs": ARRAY_OF_STRUCT})


BLOBS = [{"b": b"\xff\x00", "tags": {"t": b"hi"}}]
SENT_BLOBS = '[{"b": "/wA=", "tags": {"t": "aGk="}}]'


def test_execute_function_serverless_sends_nested_bytes_as_base64():
    workspace_client = MagicMock()
    with patch.object(DatabricksFunctionClient, "set_spark_session"):
        client = DatabricksFunctionClient(client=workspace_client)
        client.spark = MagicMock()
        client.spark.sql.return_value.collect.return_value = [["ok"]]
        client.get_function = MagicMock(return_value=_blobs_function_info())

        result = client.execute_function("catalog.schema.test", {"blobs": BLOBS})

    assert result.value == "ok"
    sql_query = client.spark.sql.call_args.kwargs["sqlQuery"]
    assert f"from_json('{SENT_BLOBS}', '{ARRAY_OF_STRUCT[0]}')" in sql_query


def _warehouse_client():
    workspace_client = MagicMock()
    response = workspace_client.statement_execution.execute_statement.return_value
    response.status.state = StatementState.SUCCEEDED
    response.manifest.truncated = False
    response.result.data_array = [["ok"]]
    client = DatabricksFunctionClient(client=workspace_client, warehouse_id="wh-1")
    client.get_function = MagicMock(return_value=_blobs_function_info())
    return client, workspace_client


def _sent_warehouse_blobs(workspace_client):
    parameters = workspace_client.statement_execution.execute_statement.call_args.kwargs[
        "parameters"
    ]
    return next(p.value for p in parameters if p.name == "blobs")


def test_execute_function_warehouse_sends_nested_bytes_as_base64():
    client, workspace_client = _warehouse_client()

    result = client.execute_function("catalog.schema.test", {"blobs": BLOBS})

    assert result.value == "ok"
    assert _sent_warehouse_blobs(workspace_client) == SENT_BLOBS


def test_autogen_tool_sends_decoded_nested_binary_as_base64():
    toolkit_module = pytest.importorskip("unitycatalog.ai.autogen.toolkit")
    from autogen_core import CancellationToken

    client, workspace_client = _warehouse_client()
    tool = toolkit_module.UCFunctionToolkit(
        function_names=["catalog.schema.test"], client=client
    ).tools[0]

    asyncio.run(
        tool.run_json({"blobs": [{"b": "/wA=", "tags": {"t": "aGk="}}]}, CancellationToken())
    )

    assert _sent_warehouse_blobs(workspace_client) == SENT_BLOBS
