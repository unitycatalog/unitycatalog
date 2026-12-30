import base64
import datetime
import decimal
import json
import os
from importlib import metadata
from unittest import mock

import pytest
from autogen_core import CancellationToken
from databricks.sdk.service.catalog import (
    ColumnTypeName,
    FunctionInfo,
    FunctionParameterInfo,
    FunctionParameterInfos,
)
from databricks.sdk.service.sql import StatementState
from packaging import version
from pydantic import BaseModel, ValidationError

from unitycatalog.ai.autogen.toolkit import UCFunctionTool, UCFunctionToolkit
from unitycatalog.ai.core.base import BaseFunctionClient
from unitycatalog.ai.core.client import FunctionExecutionResult
from unitycatalog.ai.core.databricks import DatabricksFunctionClient
from unitycatalog.ai.core.utils.execution_utils import ExecutionModeDatabricks
from unitycatalog.ai.test_utils.client_utils import (
    TEST_IN_DATABRICKS,
    get_client,
    requires_databricks,
    set_default_client,
)
from unitycatalog.ai.test_utils.function_utils import (
    BINARY_ARGUMENTS,
    CATALOG,
    JSON_ARGUMENT_PARAMS,
    JSON_ARGUMENTS,
    RETRIEVER_OUTPUT_CSV,
    RETRIEVER_OUTPUT_SCALAR,
    RETRIEVER_TABLE_FULL_DATA_TYPE,
    RETRIEVER_TABLE_RETURN_PARAMS,
    create_function_and_cleanup,
    generate_function_info_with_params,
    mock_schema_with_inaccessible_function,
)
from unitycatalog.ai.test_utils.function_utils_oss import generate_function_info_with_params_oss

SCHEMA = os.environ.get("SCHEMA", "ucai_autogen_test")

autogen_version = metadata.version("autogen_core")
skip_mlflow_test = version.parse(autogen_version) >= version.parse("0.4.0")


@pytest.fixture
def dbx_client():
    return get_client()


def generate_function_info(
    catalog="catalog",
    schema="schema",
    name="test",
    data_type=None,
    full_data_type=None,
    return_params=None,
):
    parameters = [
        {
            "name": "x",
            "type_text": "string",
            "type_json": '{"name":"x","type":"string","nullable":true,"metadata":{"EXISTS_DEFAULT":"\\"123\\"","default":"\\"123\\"","CURRENT_DEFAULT":"\\"123\\""}}',
            "type_name": "STRING",
            "type_precision": 0,
            "type_scale": 0,
            "position": 17,
            "parameter_type": "PARAM",
            "parameter_default": '"123"',
        }
    ]
    return FunctionInfo(
        catalog_name=catalog,
        schema_name=schema,
        name=name,
        input_params=FunctionParameterInfos(
            parameters=[FunctionParameterInfo(**param) for param in parameters]
        ),
        full_name=f"{catalog}.{schema}.{name}",
        comment="Executes Python code and returns its stdout.",
        routine_body="EXTERNAL",
        routine_definition="print('hello')",
        data_type=data_type,
        full_data_type=full_data_type,
        return_params=return_params,
    )


@pytest.mark.parametrize("execution_mode", ["serverless", "local"])
@requires_databricks
@pytest.mark.asyncio
async def test_toolkit_e2e(dbx_client, execution_mode):
    dbx_client.execution_mode = ExecutionModeDatabricks(execution_mode)
    with (
        set_default_client(dbx_client),
        create_function_and_cleanup(dbx_client, schema=SCHEMA) as func_obj,
    ):
        # 1) Build a toolkit
        toolkit = UCFunctionToolkit(function_names=[func_obj.full_function_name], client=dbx_client)
        tools = toolkit.tools
        assert len(tools) == 1
        tool = tools[0]

        assert func_obj.comment in tool.description

        input_args = {"number": 5}
        result_str = await tool.run_json(input_args, CancellationToken())
        result = json.loads(result_str)["value"]
        assert result == "15"

        toolkit2 = UCFunctionToolkit(
            function_names=[f.full_name for f in dbx_client.list_functions(CATALOG, SCHEMA)],
            client=dbx_client,
        )
        assert len(toolkit2.tools) >= 1
        assert func_obj.tool_name in [t.name for t in toolkit2.tools]


@pytest.mark.parametrize("execution_mode", ["serverless", "local"])
@requires_databricks
@pytest.mark.asyncio
async def test_toolkit_e2e_manually_passing_client(dbx_client, execution_mode):
    dbx_client.execution_mode = ExecutionModeDatabricks(execution_mode)
    with (
        set_default_client(dbx_client),
        create_function_and_cleanup(dbx_client, schema=SCHEMA) as func_obj,
    ):
        toolkit = UCFunctionToolkit(function_names=[func_obj.full_function_name], client=dbx_client)
        tools = toolkit.tools
        assert len(tools) == 1
        tool = tools[0]
        assert tool.name == func_obj.tool_name
        assert func_obj.comment in tool.description

        input_args = {"number": 2}
        result_str = await tool.run_json(input_args, CancellationToken())
        result = json.loads(result_str)["value"]
        assert result == "12"

        toolkit2 = UCFunctionToolkit(
            function_names=[f.full_name for f in dbx_client.list_functions(CATALOG, SCHEMA)],
            client=dbx_client,
        )
        assert len(toolkit2.tools) >= 1
        assert func_obj.tool_name in [t.name for t in toolkit2.tools]


@pytest.mark.parametrize("execution_mode", ["serverless", "local"])
@requires_databricks
@pytest.mark.asyncio
async def test_multiple_toolkits(dbx_client, execution_mode):
    dbx_client.execution_mode = ExecutionModeDatabricks(execution_mode)
    with (
        set_default_client(dbx_client),
        create_function_and_cleanup(dbx_client, schema=SCHEMA) as func_obj,
    ):
        toolkit1 = UCFunctionToolkit(
            function_names=[func_obj.full_function_name], client=dbx_client
        )
        toolkit2 = UCFunctionToolkit(
            function_names=[f.full_name for f in dbx_client.list_functions(CATALOG, SCHEMA)],
            client=dbx_client,
        )
        tool1 = toolkit1.tools[0]
        tool2 = [t for t in toolkit2.tools if t.name == func_obj.tool_name][0]

        input_args = {"number": 1}
        result1_str = await tool1.run_json(input_args, CancellationToken())
        result2_str = await tool2.run_json(input_args, CancellationToken())
        result1 = json.loads(result1_str)["value"]
        result2 = json.loads(result2_str)["value"]
        assert result1 == result2


def test_toolkit_creation_errors_bad_client():
    """
    If you pass `client="client"` instead of a real BaseFunctionClient, you get a ValidationError.
    """
    with pytest.raises(ValidationError, match=r"Input should be an instance of BaseFunctionClient"):
        UCFunctionToolkit(function_names=[], client="client")


def test_toolkit_creation_errors_missing_function_names(dbx_client):
    """
    If function_names is empty, raises a ValueError from validation logic.
    """
    with pytest.raises(
        ValueError, match=r"Cannot create tool instances without function_names being provided."
    ):
        UCFunctionToolkit(function_names=[], client=dbx_client)


def test_toolkit_function_argument_errors(dbx_client):
    """
    Test that we raise Pydantic validation if function_names is missing entirely.
    """
    with pytest.raises(
        ValidationError,
        match=r"1 validation error for UCFunctionToolkit\nfunction_names\n  Field required",
    ):
        UCFunctionToolkit(client=dbx_client)


@pytest.mark.asyncio
async def test_uc_function_to_autogen_tool(dbx_client):
    """
    Testing direct usage of `uc_function_to_autogen_tool` with mocking.
    """
    mock_function_info = generate_function_info()
    with (
        mock.patch(
            "unitycatalog.ai.core.databricks.DatabricksFunctionClient.get_function",
            return_value=mock_function_info,
        ),
        mock.patch(
            "unitycatalog.ai.core.databricks.DatabricksFunctionClient.execute_function",
            return_value=FunctionExecutionResult(format="SCALAR", value="some_string"),
        ),
    ):
        tool = UCFunctionToolkit.uc_function_to_autogen_tool(
            function_name=f"{CATALOG}.{SCHEMA}.test", client=dbx_client
        )
        result_str = await tool.run_json({"x": "some_string"}, CancellationToken())
        result = json.loads(result_str)["value"]
        assert result == "some_string"


@pytest.mark.parametrize(
    "filter_accessible_functions",
    [True, False],
)
def test_uc_function_to_autogen_tool_permission_denied(filter_accessible_functions):
    client = get_client()
    # Permission Error should be caught
    with mock.patch(
        "unitycatalog.ai.core.databricks.DatabricksFunctionClient.get_function",
        side_effect=PermissionError("Permission Denied to Underlying Assets"),
    ):
        if filter_accessible_functions:
            tool = UCFunctionToolkit.uc_function_to_autogen_tool(
                client=client,
                function_name=f"{CATALOG}.{SCHEMA}.test",
                filter_accessible_functions=filter_accessible_functions,
            )
            assert tool == None
        else:
            with pytest.raises(PermissionError):
                tool = UCFunctionToolkit.uc_function_to_autogen_tool(
                    client=client,
                    function_name=f"{CATALOG}.{SCHEMA}.test",
                    filter_accessible_functions=filter_accessible_functions,
                )
    # Other errors should not be Caught
    with mock.patch(
        "unitycatalog.ai.core.databricks.DatabricksFunctionClient.get_function",
        side_effect=ValueError("Wrong Get Function Call"),
    ):
        with pytest.raises(ValueError):
            tool = UCFunctionToolkit.uc_function_to_autogen_tool(
                client=client,
                function_name=f"{CATALOG}.{SCHEMA}.test",
                filter_accessible_functions=filter_accessible_functions,
            )


def test_toolkit_with_wildcard_skips_inaccessible_functions():
    client = get_client()
    with mock_schema_with_inaccessible_function(client):
        toolkit = UCFunctionToolkit(
            function_names=["catalog.schema.*"], client=client, filter_accessible_functions=True
        )

    assert [tool.name for tool in toolkit.tools] == ["catalog__schema__accessible"]


@pytest.mark.skipif(
    skip_mlflow_test, reason="MLflow autologging is not supported for autogen_core 0.4.0 and above."
)
@pytest.mark.parametrize(
    "format,function_output",
    [
        ("SCALAR", RETRIEVER_OUTPUT_SCALAR),
        ("CSV", RETRIEVER_OUTPUT_CSV),
    ],
)
@pytest.mark.parametrize(
    "data_type,full_data_type,return_params",
    [
        (ColumnTypeName.TABLE_TYPE, RETRIEVER_TABLE_FULL_DATA_TYPE, RETRIEVER_TABLE_RETURN_PARAMS),
    ],
)
def test_autogen_tool_with_tracing_as_retriever(
    format, function_output, data_type, full_data_type, return_params
):
    client = get_client()
    mock_function_info = generate_function_info(
        name=f"test_{format}",
        data_type=data_type,
        full_data_type=full_data_type,
        return_params=return_params,
    )

    with (
        mock.patch(
            "unitycatalog.ai.core.databricks.DatabricksFunctionClient.get_function",
            return_value=mock_function_info,
        ),
        mock.patch(
            "unitycatalog.ai.core.databricks.DatabricksFunctionClient._execute_uc_function",
            return_value=FunctionExecutionResult(format=format, value=function_output),
        ),
        mock.patch(
            "unitycatalog.ai.core.databricks.DatabricksFunctionClient.validate_input_params"
        ),
    ):
        import mlflow

        if TEST_IN_DATABRICKS:
            import mlflow.tracking._model_registry.utils

            mlflow.tracking._model_registry.utils._get_registry_uri_from_spark_session = (
                lambda: "databricks-uc"
            )

        mlflow.autogen.autolog()

        tool = UCFunctionToolkit.uc_function_to_autogen_tool(
            function_name=mock_function_info.full_name, client=client
        )
        result = tool.fn(x="some input")
        assert json.loads(result)["value"] == function_output

        trace = mlflow.get_trace(mlflow.get_last_active_trace_id())
        assert trace is not None
        assert trace.data.spans[0].name == mock_function_info.full_name
        assert trace.info.execution_time_ms is not None
        assert trace.data.request == '{"x": "some input"}'
        assert trace.data.response == RETRIEVER_OUTPUT_SCALAR

        mlflow.autogen.autolog(disable=True)


@pytest.mark.asyncio
async def test_toolkit_with_invalid_function_input(dbx_client):
    """
    Test toolkit with invalid input parameters for function conversion
    (e.g. 'unexpected_key'). Expects a validation error if `extra='forbid'`.
    """

    mock_function_info = generate_function_info()
    with (
        mock.patch(
            "unitycatalog.ai.core.utils.client_utils.validate_or_set_default_client",
            return_value=dbx_client,
        ),
        mock.patch.object(dbx_client, "get_function", return_value=mock_function_info),
    ):
        tool = UCFunctionToolkit.uc_function_to_autogen_tool(
            function_name="catalog.schema.test", client=dbx_client
        )
        invalid_inputs = {"unexpected_key": "value"}

        with pytest.raises(ValueError, match="Extra inputs are not permitted"):
            await tool.run_json(invalid_inputs, CancellationToken())


@pytest.mark.parametrize("encoded", BINARY_ARGUMENTS)
@pytest.mark.parametrize(
    "function_info",
    [
        generate_function_info_with_params(JSON_ARGUMENT_PARAMS),
        generate_function_info_with_params_oss(JSON_ARGUMENT_PARAMS),
    ],
    ids=["databricks", "oss"],
)
@pytest.mark.filterwarnings("error:Pydantic serializer warnings")
@pytest.mark.asyncio
async def test_tool_sends_arguments_as_json_values(function_info, encoded):
    client = mock.create_autospec(BaseFunctionClient, instance=True)
    client.get_function.return_value = function_info
    client.to_dict.return_value = {}
    client.execute_function.return_value = FunctionExecutionResult(format="SCALAR", value="ok")
    tool = UCFunctionToolkit(function_names=[function_info.full_name], client=client).tools[0]
    arguments = {**JSON_ARGUMENTS, "data": encoded}

    await tool.run_json(json.loads(json.dumps(arguments)), CancellationToken())

    assert client.execute_function.call_args.kwargs["parameters"] == {
        **JSON_ARGUMENTS,
        "data": base64.b64decode(encoded),
    }


@pytest.mark.parametrize(
    "function_info",
    [
        generate_function_info_with_params({"a": ("int", "integer"), "b": ("int", "integer")}),
        generate_function_info_with_params_oss({"a": ("int", "integer"), "b": ("int", "integer")}),
    ],
    ids=["databricks", "oss"],
)
@pytest.mark.asyncio
async def test_tool_rejects_missing_argument_without_default(function_info):
    client = mock.create_autospec(BaseFunctionClient, instance=True)
    client.get_function.return_value = function_info
    client.to_dict.return_value = {}
    tool = UCFunctionToolkit(function_names=[function_info.full_name], client=client).tools[0]

    with pytest.raises(ValidationError) as exc_info:
        await tool.run_json({"b": 1}, CancellationToken())

    assert [(e["type"], e["loc"]) for e in exc_info.value.errors()] == [("missing", ("a",))]
    client.execute_function.assert_not_called()


def _json_argument_tool():
    function_info = generate_function_info_with_params_oss(JSON_ARGUMENT_PARAMS)
    client = mock.create_autospec(BaseFunctionClient, instance=True)
    client.get_function.return_value = function_info
    client.to_dict.return_value = {}
    client.execute_function.return_value = FunctionExecutionResult(format="SCALAR", value="ok")
    tool = UCFunctionToolkit(function_names=[function_info.full_name], client=client).tools[0]
    return tool, client


@pytest.mark.parametrize("data", [b"aGk=", b"\xff\x00"])
@pytest.mark.asyncio
async def test_tool_keeps_native_binary_arguments(data):
    tool, client = _json_argument_tool()
    args = tool.args_type()(**JSON_ARGUMENTS, data=data)

    await tool.run(args, CancellationToken())

    assert client.execute_function.call_args.kwargs["parameters"]["data"] == data


@pytest.mark.asyncio
async def test_tool_decodes_nested_binary_text():
    function_info = generate_function_info_with_params_oss(
        {
            "blobs": (
                "array<binary>",
                {"type": "array", "elementType": "binary", "containsNull": False},
            )
        }
    )
    client = mock.create_autospec(BaseFunctionClient, instance=True)
    client.get_function.return_value = function_info
    client.to_dict.return_value = {}
    client.execute_function.return_value = FunctionExecutionResult(format="SCALAR", value="ok")
    tool = UCFunctionToolkit(function_names=[function_info.full_name], client=client).tools[0]

    await tool.run_json({"blobs": ["aGk="]}, CancellationToken())

    assert client.execute_function.call_args.kwargs["parameters"] == {"blobs": [b"hi"]}


@pytest.mark.asyncio
async def test_tool_rejects_binary_text_that_is_not_base64():
    tool, client = _json_argument_tool()

    with pytest.raises(ValidationError, match="data"):
        await tool.run_json({**JSON_ARGUMENTS, "data": "not base64!"}, CancellationToken())
    client.execute_function.assert_not_called()


class NativeArgs(BaseModel):
    span: datetime.timedelta
    at: datetime.datetime
    amount: decimal.Decimal
    data: bytes
    raw_data: bytes


@pytest.mark.asyncio
async def test_tool_keeps_native_argument_values():
    client = mock.create_autospec(BaseFunctionClient, instance=True)
    client.execute_function.return_value = FunctionExecutionResult(format="SCALAR", value="ok")
    tool = UCFunctionTool(
        name="test",
        description="A test function.",
        function_full_name="catalog.schema.test",
        client=client,
        args_type=NativeArgs,
    )
    args = NativeArgs(
        span=datetime.timedelta(days=1, hours=2),
        at=datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
        amount=decimal.Decimal("12.50"),
        data=b"aGk=",
        raw_data=b"\xff\x00",
    )

    await tool.run(args, CancellationToken())

    parameters = client.execute_function.call_args.kwargs["parameters"]
    assert parameters == {
        "span": datetime.timedelta(days=1, hours=2),
        "at": datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
        "amount": decimal.Decimal("12.50"),
        "data": b"aGk=",
        "raw_data": b"\xff\x00",
    }
    assert str(parameters["amount"]) == "12.50"


@pytest.mark.parametrize("default", ["current_date()", "concat('a', 'b')", "'lit'", "42"])
@pytest.mark.asyncio
async def test_tool_leaves_omitted_defaulted_arguments_to_the_function(default):
    function_info = generate_function_info_with_params(
        {"q": ("string", "string"), "x": ("string", "string")}
    )
    function_info.input_params.parameters[1].parameter_default = default
    client = mock.create_autospec(BaseFunctionClient, instance=True)
    client.get_function.return_value = function_info
    client.to_dict.return_value = {}
    client.execute_function.return_value = FunctionExecutionResult(format="SCALAR", value="ok")
    tool = UCFunctionToolkit(function_names=[function_info.full_name], client=client).tools[0]

    await tool.run_json({"q": "hello"}, CancellationToken())

    assert client.execute_function.call_args.kwargs["parameters"] == {"q": "hello"}


@pytest.mark.asyncio
async def test_tool_keeps_omitted_nullable_struct_fields_as_none():
    struct_type = {
        "type": "struct",
        "fields": [
            {"name": "a", "type": "integer", "nullable": False},
            {"name": "b", "type": "integer", "nullable": True},
        ],
    }
    function_info = generate_function_info_with_params_oss(
        {
            "s": ("struct<a:int,b:int>", struct_type),
            "l": (
                "array<struct<a:int,b:int>>",
                {"type": "array", "elementType": struct_type, "containsNull": False},
            ),
        }
    )
    client = mock.create_autospec(BaseFunctionClient, instance=True)
    client.get_function.return_value = function_info
    client.to_dict.return_value = {}
    client.execute_function.return_value = FunctionExecutionResult(format="SCALAR", value="ok")
    tool = UCFunctionToolkit(function_names=[function_info.full_name], client=client).tools[0]

    await tool.run_json({"s": {"a": 1}, "l": [{"a": 2}]}, CancellationToken())

    assert client.execute_function.call_args.kwargs["parameters"] == {
        "s": {"a": 1, "b": None},
        "l": [{"a": 2, "b": None}],
    }


ID_STRUCT = (
    "struct<_id:string>",
    {
        "type": "struct",
        "fields": [{"name": "_id", "type": "string", "nullable": False, "metadata": {}}],
    },
)


@pytest.mark.asyncio
async def test_tool_forwards_parameters_named_like_pydantic_reserved_names():
    function_info = generate_function_info_with_params(
        {"_id": ("string", "string"), "model_config": ("string", "string"), "doc": ID_STRUCT}
    )
    client = mock.create_autospec(BaseFunctionClient, instance=True)
    client.get_function.return_value = function_info
    client.to_dict.return_value = {}
    client.execute_function.return_value = FunctionExecutionResult(format="SCALAR", value="ok")
    tool = UCFunctionToolkit(function_names=[function_info.full_name], client=client).tools[0]
    arguments = {"_id": "id value", "model_config": "config value", "doc": {"_id": "doc id"}}

    await tool.run_json(arguments, CancellationToken())

    properties = tool.schema["parameters"]["properties"]
    assert list(properties) == list(arguments)
    assert client.execute_function.call_args.kwargs["parameters"] == arguments


@pytest.mark.asyncio
async def test_tool_sends_decoded_nested_binary_as_base64_to_databricks_warehouse():
    map_type = {
        "type": "map",
        "keyType": "string",
        "valueType": "binary",
        "valueContainsNull": True,
    }
    array_of_struct = (
        "array<struct<b:binary,tags:map<string,binary>>>",
        {
            "type": "array",
            "elementType": {
                "type": "struct",
                "fields": [
                    {"name": "b", "type": "binary", "nullable": True, "metadata": {}},
                    {"name": "tags", "type": map_type, "nullable": True, "metadata": {}},
                ],
            },
            "containsNull": True,
        },
    )
    workspace_client = mock.MagicMock()
    response = workspace_client.statement_execution.execute_statement.return_value
    response.status.state = StatementState.SUCCEEDED
    response.manifest.truncated = False
    response.result.data_array = [["ok"]]
    client = DatabricksFunctionClient(client=workspace_client, warehouse_id="wh-1")
    client.get_function = mock.MagicMock(
        return_value=generate_function_info_with_params({"blobs": array_of_struct})
    )
    tool = UCFunctionToolkit(function_names=["catalog.schema.test"], client=client).tools[0]

    await tool.run_json({"blobs": [{"b": "/wA=", "tags": {"t": "aGk="}}]}, CancellationToken())

    parameters = workspace_client.statement_execution.execute_statement.call_args.kwargs[
        "parameters"
    ]
    assert next(p.value for p in parameters if p.name == "blobs") == (
        '[{"b": "/wA=", "tags": {"t": "aGk="}}]'
    )
