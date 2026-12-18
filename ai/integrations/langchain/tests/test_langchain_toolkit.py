import asyncio
import base64
import contextvars
import json
import os
import threading
from unittest import mock

import pytest
from databricks.sdk.service.catalog import (
    ColumnTypeName,
    FunctionInfo,
    FunctionParameterInfo,
    FunctionParameterInfos,
)
from databricks_langchain.chat_models import ChatDatabricks, ChatGeneration
from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.messages import BaseMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.runnables import RunnableGenerator
from langchain_core.utils.function_calling import convert_to_openai_tool
from langgraph.prebuilt import create_react_agent
from pydantic import BaseModel, ValidationError

from tests.helper_functions import wrap_output
from unitycatalog.ai.core.base import (
    BaseFunctionClient,
    FunctionExecutionResult,
)
from unitycatalog.ai.core.utils.execution_utils import ExecutionModeDatabricks
from unitycatalog.ai.core.utils.function_processing_utils import get_tool_name
from unitycatalog.ai.langchain.toolkit import UCFunctionToolkit, UnityCatalogTool
from unitycatalog.ai.test_utils.client_utils import (
    TEST_IN_DATABRICKS,
    client,  # noqa: F401
    get_client,
    requires_databricks,
    set_default_client,
)
from unitycatalog.ai.test_utils.function_utils import (
    BINARY_ARGUMENTS,
    CATALOG,
    JSON_ARGUMENT_PARAMS,
    JSON_ARGUMENTS,
    NATIVE_ARGUMENTS,
    RETRIEVER_OUTPUT_CSV,
    RETRIEVER_OUTPUT_SCALAR,
    RETRIEVER_TABLE_FULL_DATA_TYPE,
    RETRIEVER_TABLE_RETURN_PARAMS,
    create_function_and_cleanup,
    create_python_function_and_cleanup,
    generate_function_info_with_params,
    mock_schema_with_inaccessible_function,
)
from unitycatalog.ai.test_utils.function_utils_oss import generate_function_info_with_params_oss

SCHEMA = os.environ.get("SCHEMA", "ucai_langchain_test")


@pytest.mark.parametrize("execution_mode", ["serverless", "local"])
@requires_databricks
def test_toolkit_e2e(execution_mode):
    client = get_client()
    client.execution_mode = ExecutionModeDatabricks(execution_mode)
    with set_default_client(client), create_function_and_cleanup(client, schema=SCHEMA) as func_obj:
        toolkit = UCFunctionToolkit(function_names=[func_obj.full_function_name])
        tools = toolkit.tools
        assert len(tools) == 1
        tool = tools[0]
        assert tool.name == func_obj.tool_name
        assert tool.description == func_obj.comment
        assert tool.client_config == client.to_dict()
        tool.args_schema(**{"number": 1})
        raw_result = tool.func(number=1)
        result = json.loads(raw_result)["value"]
        assert result == "11"

        toolkit = UCFunctionToolkit(function_names=[f"{CATALOG}.{SCHEMA}.*"])
        assert len(toolkit.tools) >= 1
        assert func_obj.tool_name in [t.name for t in toolkit.tools]


@pytest.mark.parametrize("execution_mode", ["serverless", "local"])
@requires_databricks
def test_toolkit_e2e_manually_passing_client(execution_mode):
    client = get_client()
    client.execution_mode = ExecutionModeDatabricks(execution_mode)
    with create_function_and_cleanup(client, schema=SCHEMA) as func_obj:
        toolkit = UCFunctionToolkit(function_names=[func_obj.full_function_name], client=client)
        tools = toolkit.tools
        assert len(tools) == 1
        tool = tools[0]
        assert tool.name == func_obj.tool_name
        assert tool.description == func_obj.comment
        assert tool.uc_function_name == func_obj.full_function_name
        assert tool.client_config == client.to_dict()
        tool.args_schema(**{"number": 2})
        raw_result = tool.func(number=2)
        result = json.loads(raw_result)["value"]
        assert result == "12"

        toolkit = UCFunctionToolkit(function_names=[f"{CATALOG}.{SCHEMA}.*"], client=client)
        assert len(toolkit.tools) >= 1
        assert func_obj.tool_name in [t.name for t in toolkit.tools]


@pytest.mark.parametrize("execution_mode", ["serverless", "local"])
@requires_databricks
def test_toolkit_e2e_tools_with_no_params(execution_mode):
    client = get_client()
    client.execution_mode = ExecutionModeDatabricks(execution_mode)

    def get_weather() -> str:
        """
        Get the weather.
        """
        return "sunny"

    with create_python_function_and_cleanup(client, schema=SCHEMA, func=get_weather) as func_obj:
        toolkit = UCFunctionToolkit(function_names=[func_obj.full_function_name], client=client)
        tools = toolkit.tools
        assert len(tools) == 1
        tool = tools[0]
        assert tool.name == func_obj.tool_name
        assert tool.description == func_obj.comment
        assert tool.uc_function_name == func_obj.full_function_name
        assert tool.client_config == client.to_dict()
        tool.args_schema()
        raw_result = tool.func()
        result = json.loads(raw_result)["value"]
        assert result == "sunny"

        toolkit = UCFunctionToolkit(function_names=[f"{CATALOG}.{SCHEMA}.*"], client=client)
        assert len(toolkit.tools) >= 1
        assert func_obj.tool_name in [t.name for t in toolkit.tools]


@pytest.mark.parametrize("execution_mode", ["serverless", "local"])
@requires_databricks
def test_multiple_toolkits(execution_mode):
    client = get_client()
    client.execution_mode = ExecutionModeDatabricks(execution_mode)
    with set_default_client(client), create_function_and_cleanup(client, schema=SCHEMA) as func_obj:
        toolkit1 = UCFunctionToolkit(function_names=[func_obj.full_function_name])
        toolkit2 = UCFunctionToolkit(function_names=[f"{CATALOG}.{SCHEMA}.*"])
        tool1 = toolkit1.tools[0]
        tool2 = [t for t in toolkit2.tools if t.name == func_obj.tool_name][0]
        input_args = {"number": 8}
        assert tool1.func(**input_args) == tool2.func(**input_args)


def test_toolkit_creation_errors():
    with pytest.raises(ValidationError, match=r"Input should be an instance of BaseFunctionClient"):
        UCFunctionToolkit(function_names=[], client="client")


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
        data_type=data_type,
        full_data_type=full_data_type,
        return_params=return_params,
    )


def test_uc_function_to_langchain_tool():
    client = get_client()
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
        tool = UCFunctionToolkit.uc_function_to_langchain_tool(
            client=client, function_name=f"{CATALOG}.{SCHEMA}.test"
        )
        assert tool.name == get_tool_name(f"{CATALOG}.{SCHEMA}.test")
        assert json.loads(tool.func(x="some_string"))["value"] == "some_string"


@pytest.mark.parametrize(
    "filter_accessible_functions",
    [True, False],
)
def test_uc_function_to_langchain_tool_permission_denied(filter_accessible_functions):
    client = get_client()
    # Permission Error should be caught
    with mock.patch(
        "unitycatalog.ai.core.databricks.DatabricksFunctionClient.get_function",
        side_effect=PermissionError("Permission Denied to Underlying Assets"),
    ):
        if filter_accessible_functions:
            tool = UCFunctionToolkit.uc_function_to_langchain_tool(
                client=client,
                function_name=f"{CATALOG}.{SCHEMA}.test",
                filter_accessible_functions=filter_accessible_functions,
            )
            assert tool == None
        else:
            with pytest.raises(PermissionError):
                tool = UCFunctionToolkit.uc_function_to_langchain_tool(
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
            tool = UCFunctionToolkit.uc_function_to_langchain_tool(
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
def test_langchain_tool_trace_as_retriever(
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

        mlflow.langchain.autolog()

        tool = UCFunctionToolkit.uc_function_to_langchain_tool(
            client=client, function_name=mock_function_info.full_name
        )

        result = tool.func(x="some_string")
        assert json.loads(result)["value"] == function_output

        trace = mlflow.get_trace(mlflow.get_last_active_trace_id())
        assert trace is not None
        assert trace.data.spans[0].name == mock_function_info.full_name
        assert trace.info.execution_time_ms is not None
        assert trace.data.request == '{"x": "some_string"}'
        assert trace.data.response == RETRIEVER_OUTPUT_SCALAR

        mlflow.langchain.autolog(disable=True)


@requires_databricks
@pytest.mark.parametrize("schema", [SCHEMA, "ucai_langchain_test_star"])
def test_langgraph_agents(schema):
    client = get_client()
    with create_function_and_cleanup(client, schema=schema) as func_obj:
        if schema == SCHEMA:
            toolkit = UCFunctionToolkit(function_names=[func_obj.full_function_name], client=client)
        else:
            toolkit = UCFunctionToolkit(function_names=[f"{CATALOG}.{schema}.*"], client=client)
        system_message = "You are a helpful assistant. Make sure to use tool for information."
        llm = ChatDatabricks(endpoint="databricks-meta-llama-3-1-70b-instruct")
        agent = create_react_agent(llm, toolkit.tools, prompt=system_message)
        chain = agent | RunnableGenerator(wrap_output)
        # we need this mock as the serving endpoint is not stable
        with mock.patch.object(
            llm,
            "_generate",
            return_value=ChatResult(
                generations=[
                    ChatGeneration(
                        text="1024",
                        type="ChatGeneration",
                        message=BaseMessage(content="1024", type="tool"),
                    )
                ]
            ),
        ):
            result = chain.invoke(
                {"messages": [{"role": "user", "content": "What is the result of 2**10?"}]}
            )
        assert "1024" in result


def test_toolkit_fields_validation(client):
    def test_tool():
        return "abc"

    with pytest.raises(ValidationError, match=r"Input should be a valid string"):
        UCFunctionToolkit(client=client, function_names=[test_tool])

    with pytest.raises(ValidationError, match=r"Invalid function name"):
        UCFunctionToolkit(client=client, function_names=["test_tool"])

    with pytest.raises(ValidationError, match=r"Input should be an instance of BaseFunctionClient"):
        UCFunctionToolkit(client=test_tool, function_names=[])


def _mock_client_and_tool(function_info):
    client = mock.create_autospec(BaseFunctionClient, instance=True)
    client.get_function.return_value = function_info
    client.to_dict.return_value = {}
    client.execute_function.return_value = FunctionExecutionResult(format="SCALAR", value="ok")
    toolkit = UCFunctionToolkit(function_names=[function_info.full_name], client=client)
    return client, toolkit.tools[0]


@pytest.mark.parametrize("native", [False, True], ids=["json", "native"])
@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("encoded", BINARY_ARGUMENTS)
@pytest.mark.parametrize(
    "function_info",
    [
        generate_function_info_with_params(JSON_ARGUMENT_PARAMS),
        generate_function_info_with_params_oss(JSON_ARGUMENT_PARAMS),
    ],
    ids=["databricks", "oss"],
)
@pytest.mark.asyncio
async def test_tool_sends_arguments_as_json_values(function_info, encoded, use_async, native):
    client, tool = _mock_client_and_tool(function_info)
    arguments = {**JSON_ARGUMENTS, "data": encoded}
    tool_call_arguments = {
        **json.loads(json.dumps(arguments)),
        **({**NATIVE_ARGUMENTS, "data": base64.b64decode(encoded)} if native else {}),
    }

    if use_async:
        await tool.ainvoke(tool_call_arguments)
    else:
        tool.invoke(tool_call_arguments)

    # A native Decimal is sent as its text, as before this change.
    expected = {**arguments, "amount": "12.5"} if native else arguments
    assert client.execute_function.call_args.kwargs["parameters"] == expected


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("value", [{"a": [1, None]}, [1, "x"], "text", 7, 2.5, True])
@pytest.mark.asyncio
async def test_tool_sends_variant_argument_unchanged(value, use_async):
    client, tool = _mock_client_and_tool(
        generate_function_info_with_params({"payload": ("variant", "variant")})
    )

    if use_async:
        await tool.ainvoke({"payload": value})
    else:
        tool.invoke({"payload": value})

    sent = client.execute_function.call_args.kwargs["parameters"]
    assert json.dumps(sent) == json.dumps({"payload": value})


@pytest.mark.parametrize(
    "function_info",
    [
        generate_function_info_with_params({"a": ("int", "integer"), "b": ("int", "integer")}),
        generate_function_info_with_params_oss({"a": ("int", "integer"), "b": ("int", "integer")}),
    ],
    ids=["databricks", "oss"],
)
def test_tool_rejects_missing_argument_without_default(function_info):
    client = mock.create_autospec(BaseFunctionClient, instance=True)
    client.get_function.return_value = function_info
    client.to_dict.return_value = {}
    tool = UCFunctionToolkit(function_names=[function_info.full_name], client=client).tools[0]

    with pytest.raises(ValidationError) as exc_info:
        tool.invoke({"b": 1})

    assert [(e["type"], e["loc"]) for e in exc_info.value.errors()] == [("missing", ("a",))]
    client.execute_function.assert_not_called()


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize(
    "generate_info",
    [generate_function_info_with_params, generate_function_info_with_params_oss],
    ids=["databricks", "oss"],
)
@pytest.mark.asyncio
async def test_tool_passes_null_to_null_default_param(generate_info, use_async):
    function_info = generate_info({"name": ("string", "string"), "nick": ("string", "string")})
    function_info.input_params.parameters[1].parameter_default = "NULL"
    client, tool = _mock_client_and_tool(function_info)
    arguments = {"name": "Ann", "nick": None}

    if use_async:
        await tool.ainvoke(arguments)
    else:
        tool.invoke(arguments)

    assert client.execute_function.call_args.kwargs["parameters"] == arguments


async def _call_tool(tool, method, arguments, *, tool_call_id=None, callbacks=None):
    tool_input = (
        {"type": "tool_call", "name": tool.name, "args": arguments, "id": tool_call_id}
        if tool_call_id
        else arguments
    )
    if method == "invoke":
        return tool.invoke(tool_input, config={"callbacks": callbacks})
    if method == "ainvoke":
        return await asyncio.wait_for(
            tool.ainvoke(tool_input, config={"callbacks": callbacks}), timeout=30
        )
    return await asyncio.wait_for(
        tool.arun(arguments, tool_call_id=tool_call_id, callbacks=callbacks), timeout=30
    )


@pytest.mark.parametrize("param_name", ["config", "run_manager", "callbacks"])
@pytest.mark.parametrize("tool_call_id", [None, "call-1"], ids=["no_call_id", "call_id"])
@pytest.mark.parametrize("method", ["invoke", "ainvoke", "arun"])
@pytest.mark.parametrize(
    "generate_info",
    [generate_function_info_with_params, generate_function_info_with_params_oss],
    ids=["databricks", "oss"],
)
@pytest.mark.asyncio
async def test_tool_forwards_parameters_named_like_langchain_run_arguments(
    generate_info, method, tool_call_id, param_name
):
    function_info = generate_info({param_name: ("string", "string"), "other": ("string", "string")})
    client, tool = _mock_client_and_tool(function_info)

    await _call_tool(
        tool, method, {param_name: "model value", "other": "other value"}, tool_call_id=tool_call_id
    )

    client.execute_function.assert_called_once()
    assert client.execute_function.call_args.kwargs["parameters"] == {
        param_name: "model value",
        "other": "other value",
    }


ID_STRUCT = (
    "struct<_id:string>",
    {
        "type": "struct",
        "fields": [{"name": "_id", "type": "string", "nullable": False, "metadata": {}}],
    },
)


@pytest.mark.parametrize("tool_call_id", [None, "call-1"], ids=["no_call_id", "call_id"])
@pytest.mark.parametrize("method", ["invoke", "ainvoke", "arun"])
@pytest.mark.parametrize(
    "generate_info",
    [generate_function_info_with_params, generate_function_info_with_params_oss],
    ids=["databricks", "oss"],
)
@pytest.mark.asyncio
async def test_tool_forwards_parameters_named_like_pydantic_reserved_names(
    generate_info, method, tool_call_id
):
    function_info = generate_info(
        {"_id": ("string", "string"), "model_config": ("string", "string"), "doc": ID_STRUCT}
    )
    client, tool = _mock_client_and_tool(function_info)
    arguments = {"_id": "id value", "model_config": "config value", "doc": {"_id": "doc id"}}

    await _call_tool(tool, method, arguments, tool_call_id=tool_call_id)

    properties = convert_to_openai_tool(tool)["function"]["parameters"]["properties"]
    assert list(properties) == list(arguments)
    assert list(properties["doc"]["properties"]) == ["_id"]
    assert client.execute_function.call_args.kwargs["parameters"] == arguments


@pytest.mark.parametrize("method", ["invoke", "run"])
def test_tool_binds_string_input_to_parameter_named_like_pydantic_reserved_name(method):
    client, tool = _mock_client_and_tool(
        generate_function_info_with_params({"_id": ("long", "long")})
    )

    getattr(tool, method)("5")

    assert client.execute_function.call_args.kwargs["parameters"] == {"_id": 5}


@pytest.mark.parametrize("method", ["invoke", "ainvoke", "run", "arun"])
@pytest.mark.parametrize(
    "generate_info",
    [generate_function_info_with_params, generate_function_info_with_params_oss],
    ids=["databricks", "oss"],
)
@pytest.mark.parametrize(
    ("param_type", "tool_input", "expected"),
    [
        (("string", "string"), "Oslo", "Oslo"),
        (("long", "long"), "5", 5),
        (("boolean", "boolean"), "false", False),
        (("double", "double"), "1.5", 1.5),
    ],
    ids=["string", "long", "boolean", "double"],
)
@pytest.mark.asyncio
async def test_tool_binds_string_input_to_its_parameter(
    generate_info, method, param_type, tool_input, expected
):
    client, tool = _mock_client_and_tool(generate_info({"x": param_type}))

    output = getattr(tool, method)(tool_input)
    if asyncio.iscoroutine(output):
        await asyncio.wait_for(output, timeout=30)

    parameters = client.execute_function.call_args.kwargs["parameters"]
    assert parameters == {"x": expected}
    assert type(parameters["x"]) is type(expected)


@pytest.mark.parametrize(
    ("default", "arguments"),
    [
        (default, arguments)
        for default in ["current_date()", "NULL"]
        for arguments in [{"q": "hello"}, {"q": "hello", "n": 3}, {"q": "hello", "n": 7}]
    ]
    # An explicit null is sent as given, unlike an omitted argument. The schema only
    # accepts it for the NULL default, since current_date() makes x a non-null str.
    + [("NULL", {"q": "hello", "x": None})],
    ids=[
        f"{default}-{case}"
        for default in ["current_date", "NULL"]
        for case in ["all_omitted", "later_given", "given_equal_to_default"]
    ]
    + ["NULL-explicit_null"],
)
@pytest.mark.parametrize("method", ["invoke", "ainvoke", "arun"])
@pytest.mark.parametrize(
    "generate_info",
    [generate_function_info_with_params, generate_function_info_with_params_oss],
    ids=["databricks", "oss"],
)
@pytest.mark.asyncio
async def test_tool_leaves_omitted_defaulted_arguments_to_the_function(
    generate_info, method, default, arguments
):
    function_info = generate_info(
        {"q": ("string", "string"), "x": ("string", "string"), "n": ("int", "integer")}
    )
    function_info.input_params.parameters[1].parameter_default = default
    function_info.input_params.parameters[2].parameter_default = "7"
    client, tool = _mock_client_and_tool(function_info)

    await _call_tool(tool, method, arguments, tool_call_id="call-1")

    assert client.execute_function.call_args.kwargs["parameters"] == arguments


@pytest.mark.parametrize("method", ["invoke", "ainvoke", "arun"])
@pytest.mark.asyncio
async def test_tool_keeps_omitted_nullable_struct_fields_as_none(method):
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
    client, tool = _mock_client_and_tool(function_info)

    await _call_tool(tool, method, {"s": {"a": 1}, "l": [{"a": 2}]})

    assert client.execute_function.call_args.kwargs["parameters"] == {
        "s": {"a": 1, "b": None},
        "l": [{"a": 2, "b": None}],
    }


class _ToolEventRecorder(BaseCallbackHandler):
    def __init__(self):
        self.events = []

    def on_tool_start(self, serialized, input_str, **kwargs):
        self.events.append(("start", serialized["name"]))

    def on_tool_end(self, output, **kwargs):
        self.events.append(("end", output))


@pytest.mark.parametrize("method", ["invoke", "ainvoke", "arun"])
@pytest.mark.asyncio
async def test_tool_with_reserved_parameter_names_still_runs_callbacks(method):
    function_info = generate_function_info_with_params(
        {"config": ("string", "string"), "run_manager": ("string", "string")}
    )
    client, tool = _mock_client_and_tool(function_info)
    arguments = {"config": "config value", "run_manager": "run_manager value"}
    recorder = _ToolEventRecorder()

    output = await _call_tool(tool, method, arguments, callbacks=[recorder])

    assert client.execute_function.call_args.kwargs["parameters"] == arguments
    assert json.loads(output)["value"] == "ok"
    assert recorder.events == [("start", tool.name), ("end", output)]


@pytest.mark.asyncio
async def test_tool_arun_runs_function_off_the_event_loop_in_caller_context():
    request_id = contextvars.ContextVar("request_id")
    request_id.set("request-1")
    client, tool = _mock_client_and_tool(
        generate_function_info_with_params({"config": ("string", "string")})
    )
    seen = {}

    def execute_function(**kwargs):
        seen["thread"] = threading.get_ident()
        return FunctionExecutionResult(format="SCALAR", value=request_id.get("not set"))

    client.execute_function.side_effect = execute_function

    output = await _call_tool(tool, "arun", {"config": "config value"})

    assert json.loads(output)["value"] == "request-1"
    assert seen["thread"] != threading.get_ident()


class _ToolArgs(BaseModel):
    x: str


def _unity_catalog_tool(func=None, coroutine=None):
    return UnityCatalogTool(
        name="tool",
        description="",
        func=func,
        coroutine=coroutine,
        args_schema=_ToolArgs,
        uc_function_name="catalog.schema.tool",
        client_config={},
    )


@pytest.mark.parametrize("with_func", [False, True], ids=["coroutine_only", "func_and_coroutine"])
@pytest.mark.parametrize("method", ["ainvoke", "arun"])
@pytest.mark.asyncio
async def test_unity_catalog_tool_awaits_its_coroutine(method, with_func):
    def func(x):
        return f"sync {x}"

    async def coroutine(x):
        return f"async {x}"

    tool = _unity_catalog_tool(func=func if with_func else None, coroutine=coroutine)

    output = await getattr(tool, method)({"x": "value"})

    assert output == "async value"


def test_unity_catalog_tool_without_func_does_not_support_sync_invocation():
    async def coroutine(x):
        return x

    tool = _unity_catalog_tool(coroutine=coroutine)

    with pytest.raises(NotImplementedError, match="does not support sync invocation"):
        tool.invoke({"x": "value"})
