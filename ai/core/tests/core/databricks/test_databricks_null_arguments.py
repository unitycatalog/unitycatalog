from unittest.mock import MagicMock, patch

import pytest
from databricks.sdk.service.sql import StatementState

from unitycatalog.ai.core.databricks import DatabricksFunctionClient
from unitycatalog.ai.test_utils.function_utils import generate_function_info_with_params

ARRAY = {"type": "array", "elementType": "string", "containsNull": True}
MAP = {
    "type": "map",
    "keyType": "string",
    "valueType": "string",
    "valueContainsNull": True,
}
STRUCT = {
    "type": "struct",
    "fields": [{"name": "f", "type": "string", "nullable": True, "metadata": {}}],
}
PARAM_TYPES = [
    ("string", "string"),
    ("int", "int"),
    ("decimal(10,2)", "decimal(10,2)"),
    ("date", "date"),
    ("timestamp", "timestamp"),
    ("timestamp_ntz", "timestamp_ntz"),
    ("interval day to second", "interval day to second"),
    ("binary", "binary"),
    ("variant", "variant"),
    ("array<string>", ARRAY),
    ("map<string,string>", MAP),
    ("struct<f:string>", STRUCT),
]


def _null_default_function_info(params):
    function_info = generate_function_info_with_params(params)
    for param in function_info.input_params.parameters:
        param.parameter_default = "NULL"
    return function_info


def _serverless_call(function_info, arguments):
    with patch.object(DatabricksFunctionClient, "set_spark_session"):
        client = DatabricksFunctionClient(client=MagicMock())
        client.spark = MagicMock()
        client.spark.sql.return_value.collect.return_value = [["ok"]]
        client.get_function = MagicMock(return_value=function_info)
        result = client.execute_function("catalog.schema.test", arguments)
    assert result.error is None
    call = client.spark.sql.call_args.kwargs
    return call["sqlQuery"], call["args"] or {}


def _warehouse_call(function_info, arguments):
    workspace_client = MagicMock()
    execute_statement = workspace_client.statement_execution.execute_statement
    execute_statement.return_value.status.state = StatementState.SUCCEEDED
    execute_statement.return_value.result.data_array = [["ok"]]
    client = DatabricksFunctionClient(client=workspace_client, warehouse_id="wh-1")
    client.get_function = MagicMock(return_value=function_info)
    result = client.execute_function("catalog.schema.test", arguments)
    assert result.error is None
    call = execute_statement.call_args.kwargs
    values = {p.name: p.value for p in call["parameters"] if p.name != "function_name"}
    return call["statement"], values


CALLS = pytest.mark.parametrize(
    ("call", "function"),
    [
        (_serverless_call, "SELECT `catalog`.`schema`.`test`"),
        (_warehouse_call, "SELECT IDENTIFIER(:function_name)"),
    ],
    ids=["serverless", "warehouse"],
)


@CALLS
@pytest.mark.parametrize("param_type", PARAM_TYPES, ids=[text for text, _ in PARAM_TYPES])
def test_none_argument_is_sent_as_sql_null(call, function, param_type):
    function_info = _null_default_function_info({"x": param_type})

    assert call(function_info, {"x": None}) == (f"{function}(NULL)", {})


@CALLS
def test_none_argument_after_an_omitted_one_is_sent_by_name(call, function):
    function_info = _null_default_function_info(
        {"a": ("string", "string"), "since": ("date", "date"), "limit": ("int", "int")}
    )

    assert call(function_info, {"since": None, "limit": 5}) == (
        f"{function}(since => NULL,limit => :limit)",
        {"limit": 5},
    )


@CALLS
def test_none_for_required_variant_is_sent_as_sql_null(call, function):
    function_info = generate_function_info_with_params({"x": ("variant", "variant")})

    assert call(function_info, {"x": None}) == (f"{function}(NULL)", {})
