import datetime
import json
from unittest import mock
from unittest.mock import Mock

import pytest
from databricks.sdk.errors.platform import NotFound
from databricks.sdk.service.catalog import (
    ColumnTypeName,
    FunctionInfo,
    FunctionParameterInfo,
    FunctionParameterInfos,
)
from openai.types.chat.chat_completion_message_tool_call import (
    ChatCompletionMessageToolCall,
    Function,
)

from tests.helper_functions import mock_chat_completion_response, mock_choice
from unitycatalog.ai.core.base import FunctionExecutionResult
from unitycatalog.ai.core.databricks import DatabricksFunctionClient
from unitycatalog.ai.openai.utils import generate_tool_call_messages
from unitycatalog.ai.test_utils.client_utils import TEST_IN_DATABRICKS
from unitycatalog.ai.test_utils.function_utils import (
    RETRIEVER_OUTPUT_CSV,
    RETRIEVER_OUTPUT_SCALAR,
    RETRIEVER_TABLE_FULL_DATA_TYPE,
    RETRIEVER_TABLE_RETURN_PARAMS,
)


@pytest.fixture
def client() -> DatabricksFunctionClient:
    with (
        mock.patch(
            "unitycatalog.ai.core.databricks.get_default_databricks_workspace_client",
            return_value=mock.Mock(),
        ),
        mock.patch(
            "unitycatalog.ai.core.databricks._validate_databricks_connect_available",
            return_value=True,
        ),
        mock.patch(
            "unitycatalog.ai.core.databricks.DatabricksFunctionClient.initialize_spark_session",
            return_value=None,
        ),
    ):
        return DatabricksFunctionClient()


@pytest.mark.parametrize(
    "format, function_output",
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
def test_generate_tool_call_messages_with_tracing(
    client: DatabricksFunctionClient,
    format,
    function_output,
    data_type,
    full_data_type,
    return_params,
):
    function_name = f"ml__test__test_func_{format}"
    function_input = '{"query": "What is Databricks Partner Connect?"}'

    response = mock_chat_completion_response(
        function=Function(name=function_name, arguments=function_input),
    )

    function_mock = Mock(
        spec=FunctionInfo,
        name=f"test_func_{format}",
        full_name=f"ml.test.test_func_{format}",
        data_type=data_type,
        full_data_type=full_data_type,
        return_params=return_params,
        autospec=True,
    )

    with (
        mock.patch.object(client, "get_function", return_value=function_mock),
        mock.patch.object(client, "validate_input_params"),
        mock.patch.object(
            client,
            "_execute_uc_function",
            return_value=FunctionExecutionResult(format=format, value=function_output),
        ),
    ):
        import mlflow

        if TEST_IN_DATABRICKS:
            import mlflow.tracking._model_registry.utils

            mlflow.tracking._model_registry.utils._get_registry_uri_from_spark_session = (
                lambda: "databricks-uc"
            )

        mlflow.openai.autolog()

        generate_tool_call_messages(response=response, client=client)

        trace = mlflow.get_trace(mlflow.get_last_active_trace_id())
        assert trace is not None
        assert trace.data.spans[0].name == function_mock.full_name
        assert trace.info.execution_time_ms is not None
        assert trace.data.request == function_input
        assert trace.data.response == RETRIEVER_OUTPUT_SCALAR

        mlflow.openai.autolog(disable=True)


def test_generate_tool_call_messages_multiple_choices(client: DatabricksFunctionClient):
    response = mock_chat_completion_response(
        choices=[
            mock_choice(
                Function(
                    name="ml__test__test_func1",
                    arguments='{"arg1": "value1"}',
                )
            ),
            mock_choice(
                Function(
                    name="ml__test__test_func2",
                    arguments='{"arg1": "value2"}',
                )
            ),
        ]
    )

    def mock_execute_function(func_name, arguments, enable_retriever_tracing=False):
        return FunctionExecutionResult(format="SCALAR", value=arguments["arg1"])

    with mock.patch.object(client, "execute_function", side_effect=mock_execute_function):
        messages = generate_tool_call_messages(response=response, client=client, choice_index=0)
        assert len(messages) == 2
        assert messages[0]["role"] == "assistant"
        assert messages[1] == {
            "role": "tool",
            "content": json.dumps({"content": "value1"}),
            "tool_call_id": "call_mock",
        }

        messages = generate_tool_call_messages(response=response, client=client, choice_index=1)
        assert len(messages) == 2
        assert messages[0]["role"] == "assistant"
        assert messages[1] == {
            "role": "tool",
            "content": json.dumps({"content": "value2"}),
            "tool_call_id": "call_mock",
        }


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (datetime.date(2024, 1, 2), "2024-01-02"),
        (datetime.datetime(2024, 1, 2, 3, 4), "2024-01-02T03:04:00"),
    ],
)
def test_generate_tool_call_messages_sends_date_result_as_json(
    client: DatabricksFunctionClient, value, expected
):
    response = mock_chat_completion_response(
        function=Function(name="ml__test__next_day", arguments="{}"),
    )
    result = FunctionExecutionResult(format="SCALAR", value=value)

    with mock.patch.object(client, "execute_function", return_value=result):
        messages = generate_tool_call_messages(response=response, client=client)

    assert messages[1] == {
        "role": "tool",
        "content": json.dumps({"content": expected}),
        "tool_call_id": "call_mock",
    }


@pytest.mark.parametrize("error", ["date is in the past", ""])
def test_generate_tool_call_messages_reports_function_error(
    client: DatabricksFunctionClient, error
):
    response = mock_chat_completion_response(
        function=Function(name="ml__test__test_func", arguments='{"arg1": "value1"}'),
    )
    failed_result = FunctionExecutionResult(error=error)

    with mock.patch.object(client, "execute_function", return_value=failed_result):
        messages = generate_tool_call_messages(response=response, client=client)

    assert messages[1] == {
        "role": "tool",
        "content": json.dumps({"error": error}),
        "tool_call_id": "call_mock",
    }


def test_generate_tool_call_messages_accepts_int_for_double_param(client: DatabricksFunctionClient):
    response = mock_chat_completion_response(
        function=Function(name="ml__test__circle_area", arguments='{"radius": 2}'),
    )
    function_info = FunctionInfo(
        name="circle_area",
        full_name="ml.test.circle_area",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="radius",
                    type_name=ColumnTypeName.DOUBLE,
                    type_text="double",
                    position=0,
                )
            ]
        ),
    )
    execution_result = FunctionExecutionResult(format="SCALAR", value="12.566370614359172")

    with (
        mock.patch.object(client, "get_function", return_value=function_info),
        mock.patch.object(
            client, "_execute_uc_function", return_value=execution_result
        ) as execute_mock,
    ):
        messages = generate_tool_call_messages(response=response, client=client)

    execute_mock.assert_called_once()
    assert execute_mock.call_args.args[1] == {"radius": 2}
    assert messages[1] == {
        "role": "tool",
        "content": json.dumps({"content": "12.566370614359172"}),
        "tool_call_id": "call_mock",
    }


@pytest.mark.parametrize(
    ("arguments", "type_name"),
    [("null", "NoneType"), ("[]", "list"), ("0", "int"), ("false", "bool"), ('""', "str")],
)
def test_generate_tool_call_messages_rejects_non_object_arguments(
    client: DatabricksFunctionClient, arguments, type_name
):
    response = _response_with_invalid_second_call(arguments)

    with mock.patch.object(client, "execute_function") as execute_mock:
        with pytest.raises(
            ValueError, match=f"'call_invalid'.*'ml__test__second_func'.*{type_name}"
        ):
            generate_tool_call_messages(response=response, client=client)

    execute_mock.assert_not_called()


def test_generate_tool_call_messages_rejects_invalid_json_before_executing(
    client: DatabricksFunctionClient,
):
    response = _response_with_invalid_second_call("{not json")

    with mock.patch.object(client, "execute_function") as execute_mock:
        with pytest.raises(json.JSONDecodeError):
            generate_tool_call_messages(response=response, client=client)

    execute_mock.assert_not_called()


def _response_with_invalid_second_call(arguments: str):
    choice = mock_choice(Function(name="ml__test__first_func", arguments="{}"))
    choice.message.tool_calls.append(
        ChatCompletionMessageToolCall(
            id="call_invalid",
            function=Function(name="ml__test__second_func", arguments=arguments),
            type="function",
        )
    )
    return mock_chat_completion_response(choices=[choice])


@pytest.mark.parametrize(
    ("function_exists", "second_arguments", "error"),
    [
        (
            True,
            "{}",
            "Parameter radius is required but not provided.",
        ),
        (
            True,
            '{"radius": 2, "unit": "cm"}',
            "Extra parameters provided that are not defined in the function's input "
            "parameters: {'unit'}.",
        ),
        (False, '{"radius": 2}', "Function ml.test.circle_area does not exist."),
    ],
)
def test_generate_tool_call_messages_sends_rejected_arguments_to_model(
    client: DatabricksFunctionClient, function_exists, second_arguments, error
):
    function_info = FunctionInfo(
        name="circle_area",
        full_name="ml.test.circle_area",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="radius",
                    type_name=ColumnTypeName.DOUBLE,
                    type_text="double",
                    position=0,
                )
            ]
        ),
    )
    choice = mock_choice(Function(name="ml__test__circle_area", arguments='{"radius": 1}'))
    choice.message.tool_calls.append(
        ChatCompletionMessageToolCall(
            id="call_rejected",
            function=Function(name="ml__test__circle_area", arguments=second_arguments),
            type="function",
        )
    )
    response = mock_chat_completion_response(choices=[choice])
    execution_result = FunctionExecutionResult(format="SCALAR", value="3.141592653589793")

    with (
        mock.patch.object(
            client,
            "get_function",
            side_effect=[
                function_info,
                function_info if function_exists else NotFound("Function does not exist."),
            ],
        ),
        mock.patch.object(
            client, "_execute_uc_function", return_value=execution_result
        ) as execute_mock,
    ):
        messages = generate_tool_call_messages(response=response, client=client)

    execute_mock.assert_called_once()
    assert messages[1:] == [
        {
            "role": "tool",
            "content": json.dumps({"content": "3.141592653589793"}),
            "tool_call_id": "call_mock",
        },
        {
            "role": "tool",
            "content": json.dumps({"error": error}),
            "tool_call_id": "call_rejected",
        },
    ]


@pytest.mark.parametrize("error", [ValueError("no local mode"), NotFound("no warehouse")])
def test_generate_tool_call_messages_raises_errors_the_model_cannot_correct(
    client: DatabricksFunctionClient, error
):
    response = mock_chat_completion_response(
        function=Function(name="ml__test__no_parameters", arguments="{}")
    )

    with (
        mock.patch.object(client, "get_function", return_value=FunctionInfo(name="no_parameters")),
        mock.patch.object(client, "_execute_uc_function", side_effect=error),
        pytest.raises(type(error), match=str(error)),
    ):
        generate_tool_call_messages(response=response, client=client)
