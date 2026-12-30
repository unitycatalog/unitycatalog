import datetime
import json
from contextlib import nullcontext
from unittest import mock
from unittest.mock import Mock

import pytest
from anthropic.types import TextBlock, ToolUseBlock
from anthropic.types.message import Message
from databricks.sdk.service.catalog import ColumnTypeName, FunctionInfo

from unitycatalog.ai.anthropic.utils import (
    ToolCallData,
    extract_tool_call_data,
    generate_tool_call_messages,
)
from unitycatalog.ai.core.base import (
    BaseFunctionClient,
    FunctionExecutionResult,
    InvalidFunctionCallError,
)
from unitycatalog.ai.core.databricks import DatabricksFunctionClient
from unitycatalog.ai.test_utils.client_utils import TEST_IN_DATABRICKS
from unitycatalog.ai.test_utils.function_utils import (
    RETRIEVER_OUTPUT_CSV,
    RETRIEVER_OUTPUT_SCALAR,
    RETRIEVER_TABLE_FULL_DATA_TYPE,
    RETRIEVER_TABLE_RETURN_PARAMS,
)


@pytest.fixture
def mock_client():
    client = Mock(spec=BaseFunctionClient)
    client.execute_function = Mock(
        return_value=FunctionExecutionResult(format="SCALAR", value="65 degrees")
    )
    return client


@pytest.fixture
def mock_message_single_tool():
    tool_use_block = ToolUseBlock(
        id="toolu_01A09q90qw90lq917835lq9",
        name="catalog__schema__get_weather",
        input={"location": "San Francisco, CA", "unit": "celsius"},
        type="tool_use",
    )
    response = Mock(spec=Message)
    response.stop_reason = "tool_use"
    response.content = [tool_use_block]
    response.role = "assistant"
    return response


@pytest.fixture
def mock_message_multiple_tools():
    tool_use_block_1 = ToolUseBlock(
        id="toolu_01A09q90qw90lq917835lq9",
        name="catalog__schema__get_weather",
        input={"location": "San Francisco, CA", "unit": "celsius"},
        type="tool_use",
    )
    tool_use_block_2 = ToolUseBlock(
        id="toolu_02B24q89qw70lq986423lq6",
        name="catalog__schema__get_weather",
        input={"location": "New York, NY", "unit": "fahrenheit"},
        type="tool_use",
    )
    response = Mock(spec=Message)
    response.stop_reason = "tool_use"
    response.content = [tool_use_block_1, tool_use_block_2]
    response.role = "assistant"
    return response


@pytest.fixture
def dummy_history():
    return {
        "role": "user",
        "content": [
            {
                "citations": None,
                "type": "text",
                "text": "What's the weather like in San Francisco?",
            }
        ],
    }


def test_extract_tool_call_data_single_tool(mock_message_single_tool):
    result = extract_tool_call_data(response=mock_message_single_tool)

    assert len(result) == 1
    tool_call = result[0]

    assert isinstance(tool_call, ToolCallData)
    assert tool_call.function_name == "catalog.schema.get_weather"
    assert tool_call.arguments == {"location": "San Francisco, CA", "unit": "celsius"}
    assert tool_call.tool_use_id == "toolu_01A09q90qw90lq917835lq9"


def test_extract_tool_call_data_multiple_tools(mock_message_multiple_tools):
    result = extract_tool_call_data(response=mock_message_multiple_tools)

    assert len(result) == 2
    tool_call_1, tool_call_2 = result

    assert tool_call_1.function_name == "catalog.schema.get_weather"
    assert tool_call_1.arguments == {"location": "San Francisco, CA", "unit": "celsius"}
    assert tool_call_1.tool_use_id == "toolu_01A09q90qw90lq917835lq9"

    assert tool_call_2.function_name == "catalog.schema.get_weather"
    assert tool_call_2.arguments == {"location": "New York, NY", "unit": "fahrenheit"}
    assert tool_call_2.tool_use_id == "toolu_02B24q89qw70lq986423lq6"


def test_tool_call_data_execute(mock_client):
    tool_call = ToolCallData(
        function_name="catalog__schema__get_weather",
        arguments={"location": "San Francisco, CA", "unit": "celsius"},
        tool_use_id="toolu_01A09q90qw90lq917835lq9",
    )
    result = tool_call.execute(mock_client)

    mock_client.execute_function.assert_called_once_with(
        "catalog__schema__get_weather",
        {"location": "San Francisco, CA", "unit": "celsius"},
        enable_retriever_tracing=False,
    )
    assert result == "65 degrees"


def test_tool_call_data_execute_sends_json_forms_of_result_values(mock_client):
    mock_client.execute_function.return_value = FunctionExecutionResult(
        format="SCALAR", value=[datetime.date(2024, 1, 2), b"hi"]
    )
    tool_call = ToolCallData(
        function_name="catalog__schema__get_days",
        arguments={},
        tool_use_id="toolu_01A09q90qw90lq917835lq9",
    )

    assert tool_call.execute(mock_client) == "['2024-01-02', 'aGk=']"


def _self_referencing_list():
    looped = [1]
    looped.append(looped)
    return looped


@pytest.mark.parametrize(
    "value",
    [
        {1: "a", "1": "b"},
        {b"hi": "a", "aGk=": "b"},
        [{datetime.date(2024, 1, 2): 1, "2024-01-02": 2}],
        _self_referencing_list(),
    ],
    ids=[
        "int_and_str_key",
        "binary_key_collision",
        "nested_date_key_collision",
        "self_referencing",
    ],
)
def test_tool_call_data_execute_sends_text_of_result_without_json_form(mock_client, value):
    mock_client.execute_function.return_value = FunctionExecutionResult(
        format="SCALAR", value=value
    )
    tool_call = ToolCallData(
        function_name="catalog__schema__get_days",
        arguments={},
        tool_use_id="toolu_01A09q90qw90lq917835lq9",
    )

    assert tool_call.execute(mock_client) == str(value)


def test_generate_tool_call_messages_single_tool(
    mock_message_single_tool, mock_client, dummy_history
):
    result = generate_tool_call_messages(
        response=mock_message_single_tool, conversation_history=dummy_history, client=mock_client
    )

    assert len(result) == 3
    conversational_history, assistant_message, tool_response_message = result

    assert conversational_history == dummy_history
    assert isinstance(assistant_message, dict)

    assert tool_response_message["role"] == "user"
    assert tool_response_message["content"] == [
        {
            "type": "tool_result",
            "tool_use_id": "toolu_01A09q90qw90lq917835lq9",
            "content": "65 degrees",
        }
    ]


@pytest.mark.parametrize("error", ["date is in the past", ""])
def test_tool_call_data_execute_reports_function_error(mock_client, error):
    mock_client.execute_function.return_value = FunctionExecutionResult(error=error)
    tool_call = ToolCallData(
        function_name="catalog.schema.get_weather",
        arguments={},
        tool_use_id="toolu_01A09q90qw90lq917835lq9",
    )

    result = tool_call.execute(mock_client)

    assert result == json.dumps({"error": error})
    assert tool_call.to_tool_result_message(result) == {
        "type": "tool_result",
        "tool_use_id": "toolu_01A09q90qw90lq917835lq9",
        "content": json.dumps({"error": error}),
        "is_error": True,
    }


def test_tool_call_data_manual_flow_success_omits_is_error(mock_client):
    tool_call = ToolCallData(
        function_name="catalog.schema.get_weather",
        arguments={"location": "San Francisco, CA"},
        tool_use_id="toolu_01A09q90qw90lq917835lq9",
    )

    # Before execute(), to_tool_result_message omits is_error.
    assert tool_call.to_tool_result_message("65 degrees") == {
        "type": "tool_result",
        "tool_use_id": "toolu_01A09q90qw90lq917835lq9",
        "content": "65 degrees",
    }

    result = tool_call.execute(mock_client)

    assert tool_call.to_tool_result_message(result) == {
        "type": "tool_result",
        "tool_use_id": "toolu_01A09q90qw90lq917835lq9",
        "content": "65 degrees",
    }


def test_tool_call_data_execute_resets_is_error_across_calls(mock_client):
    tool_call = ToolCallData(
        function_name="catalog.schema.get_weather",
        arguments={},
        tool_use_id="toolu_01A09q90qw90lq917835lq9",
    )

    mock_client.execute_function.return_value = FunctionExecutionResult(error="temporary failure")
    failed = tool_call.execute(mock_client)
    assert tool_call.to_tool_result_message(failed)["is_error"] is True

    mock_client.execute_function.return_value = FunctionExecutionResult(
        format="SCALAR", value="65 degrees"
    )
    succeeded = tool_call.execute(mock_client)
    assert "is_error" not in tool_call.to_tool_result_message(succeeded)

    mock_client.execute_function.return_value = FunctionExecutionResult(error="failed again")
    failed_again = tool_call.execute(mock_client)
    assert tool_call.to_tool_result_message(failed_again)["is_error"] is True

    mock_client.execute_function.side_effect = RuntimeError("transport error")
    with pytest.raises(RuntimeError, match="transport error"):
        tool_call.execute(mock_client)
    assert "is_error" not in tool_call.to_tool_result_message("fallback")


@pytest.mark.parametrize("error", ["date is in the past", ""])
def test_generate_tool_call_messages_reports_function_error(
    mock_message_single_tool, mock_client, dummy_history, error
):
    mock_client.execute_function.return_value = FunctionExecutionResult(error=error)

    *_, tool_response_message = generate_tool_call_messages(
        response=mock_message_single_tool, conversation_history=dummy_history, client=mock_client
    )

    assert tool_response_message["content"] == [
        {
            "type": "tool_result",
            "tool_use_id": "toolu_01A09q90qw90lq917835lq9",
            "content": json.dumps({"error": error}),
            "is_error": True,
        }
    ]


def test_generate_tool_call_messages_marks_only_failed_tool_as_error(
    mock_message_multiple_tools, mock_client, dummy_history
):
    mock_client.execute_function.side_effect = [
        FunctionExecutionResult(format="SCALAR", value="65 degrees"),
        FunctionExecutionResult(error="date is in the past"),
    ]

    *_, tool_response_message = generate_tool_call_messages(
        response=mock_message_multiple_tools, conversation_history=dummy_history, client=mock_client
    )

    assert tool_response_message["content"] == [
        {
            "type": "tool_result",
            "tool_use_id": "toolu_01A09q90qw90lq917835lq9",
            "content": "65 degrees",
        },
        {
            "type": "tool_result",
            "tool_use_id": "toolu_02B24q89qw70lq986423lq6",
            "content": json.dumps({"error": "date is in the past"}),
            "is_error": True,
        },
    ]


def test_generate_tool_call_messages_multiple_tools(
    mock_message_multiple_tools, mock_client, dummy_history
):
    result = generate_tool_call_messages(
        response=mock_message_multiple_tools, conversation_history=dummy_history, client=mock_client
    )

    assert len(result) == 3
    conversational_history, assistant_message, tool_response_message = result

    assert conversational_history == dummy_history
    assert isinstance(assistant_message, dict)

    assert tool_response_message["role"] == "user"
    tool_message_content = tool_response_message["content"]

    assert len(tool_message_content) == 2

    assert tool_message_content[0]["type"] == "tool_result"
    assert tool_message_content[0]["tool_use_id"] == "toolu_01A09q90qw90lq917835lq9"
    assert tool_message_content[0]["content"] == "65 degrees"

    assert tool_message_content[1]["type"] == "tool_result"
    assert tool_message_content[1]["tool_use_id"] == "toolu_02B24q89qw70lq986423lq6"
    assert tool_message_content[1]["content"] == "65 degrees"


def _tool_use_response(*blocks):
    response = Mock(spec=Message)
    response.stop_reason = "tool_use"
    response.content = list(blocks)
    response.role = "assistant"
    return response


def test_generate_tool_call_messages_accepts_previous_round_as_history(mock_client, dummy_history):
    first_response = _tool_use_response(
        TextBlock(text="Let me check the weather in San Francisco.", type="text"),
        ToolUseBlock(
            id="toolu_first",
            name="catalog__schema__get_weather",
            input={"location": "San Francisco, CA"},
            type="tool_use",
        ),
    )
    second_response = _tool_use_response(
        ToolUseBlock(
            id="toolu_second",
            name="catalog__schema__get_weather",
            input={"location": "New York, NY"},
            type="tool_use",
        )
    )

    first_round = generate_tool_call_messages(
        response=first_response, conversation_history=dummy_history, client=mock_client
    )
    second_round = generate_tool_call_messages(
        response=second_response, conversation_history=first_round, client=mock_client
    )

    assert second_round[: len(first_round)] == first_round
    assert second_round[-1] == {
        "role": "user",
        "content": [
            {"type": "tool_result", "tool_use_id": "toolu_second", "content": "65 degrees"}
        ],
    }


def test_generate_tool_call_messages_converts_content_block_history_to_dict(
    mock_message_single_tool, mock_client, dummy_history
):
    assistant_history = {
        "role": "assistant",
        "content": [TextBlock(text="Let me check the weather.", type="text")],
    }

    result = generate_tool_call_messages(
        response=mock_message_single_tool,
        conversation_history=[dummy_history, assistant_history],
        client=mock_client,
    )

    history_block = result[1]["content"][0]
    assert isinstance(history_block, dict)
    assert history_block["type"] == "text"
    assert history_block["text"] == "Let me check the weather."


@pytest.mark.parametrize(
    "conversation_history",
    [
        [{"content": "no role"}],
        {"role": "user", "content": 123},
    ],
)
def test_generate_tool_call_messages_invalid_history(
    mock_message_single_tool, mock_client, conversation_history
):
    with pytest.raises(ValueError, match="Invalid conversation history format"):
        generate_tool_call_messages(
            response=mock_message_single_tool,
            conversation_history=conversation_history,
            client=mock_client,
        )

    mock_client.execute_function.assert_not_called()


def test_generate_tool_call_messages_no_tool_use(mock_client, dummy_history):
    response = Mock(spec=Message)
    response.stop_reason = "stop"
    response.content = []
    response.role = "assistant"

    result = generate_tool_call_messages(
        response=response, conversation_history=dummy_history, client=mock_client
    )
    assert len(result) == 2

    history, assistant_message = result

    assert history == dummy_history
    assert assistant_message == {"role": "assistant", "content": []}


def test_generate_tool_call_messages_empty_content(mock_client, dummy_history):
    response = Mock(spec=Message)
    response.stop_reason = "tool_use"
    response.content = []
    response.role = "assistant"

    result = generate_tool_call_messages(
        response=response, conversation_history=dummy_history, client=mock_client
    )

    assert len(result) == 2

    history, assistant_message = result

    assert history == dummy_history

    assert assistant_message == {"role": "assistant", "content": []}


def test_generate_tool_call_messages_validate_default_client(
    mock_message_single_tool, dummy_history
):
    client = None
    with (
        mock.patch(
            "unitycatalog.ai.core.base._is_databricks_client_available",
            return_value=False,
        ),
        pytest.raises(ValueError, match="No client provided"),
    ):
        generate_tool_call_messages(
            response=mock_message_single_tool, conversation_history=dummy_history, client=client
        )


def test_generate_tool_call_messages_with_text_block(mock_client, dummy_history):
    text_block = TextBlock(text="Fetching weather data for San Francisco, CA...", type="text")
    tool_use_block = ToolUseBlock(
        id="toolu_01A09q90qw90lq917835lq9",
        name="catalog__schema__get_weather",
        input={"location": "San Francisco, CA", "unit": "celsius"},
        type="tool_use",
    )
    response = Mock(spec=Message)
    response.stop_reason = "tool_use"
    response.content = [text_block, tool_use_block]
    response.role = "assistant"

    result = generate_tool_call_messages(
        response=response, conversation_history=dummy_history, client=mock_client
    )

    assert len(result) == 3
    conversational_history, assistant_message, tool_response_message = result

    assert conversational_history == dummy_history

    assert assistant_message["content"][0]["type"] == "text"
    assert (
        assistant_message["content"][0]["text"] == "Fetching weather data for San Francisco, CA..."
    )

    assert tool_response_message["content"][0]["type"] == "tool_result"
    assert tool_response_message["content"][0]["tool_use_id"] == "toolu_01A09q90qw90lq917835lq9"
    assert tool_response_message["content"][0]["content"] == "65 degrees"


def test_generate_tool_call_messages_with_invalid_tool_use_block(mock_client, dummy_history):
    tool_use_block = Mock(spec=ToolUseBlock)
    tool_use_block.id = None
    tool_use_block.name = "catalog__schema__get_weather"
    tool_use_block.input = {"location": "San Francisco, CA", "unit": "celsius"}
    tool_use_block.type = "tool_use"

    response = Mock(spec=Message)
    response.stop_reason = "tool_use"
    response.content = [tool_use_block]
    response.role = "assistant"

    with pytest.raises(ValueError, match="Tool use block is missing an ID"):
        generate_tool_call_messages(
            response=response, conversation_history=dummy_history, client=mock_client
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
def test_generate_tool_call_messages_with_tracing(
    dummy_history, format, function_output, data_type, full_data_type, return_params
):
    if not TEST_IN_DATABRICKS:
        patch_registry = mock.patch(
            "mlflow.tracking._model_registry.utils._get_registry_uri_from_spark_session",
            return_value="databricks-uc",
        )
    else:
        patch_registry = nullcontext()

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
        mock.patch(
            "unitycatalog.ai.core.base._is_databricks_client_available",
            return_value=False,
        ),
        patch_registry,
    ):
        function_mock = Mock(
            spec=FunctionInfo,
            name=f"catalog.schema.retriever_tool_{format}",
            full_name=f"catalog.schema.retriever_tool_{format}",
            data_type=data_type,
            full_data_type=full_data_type,
            return_params=return_params,
            autospec=True,
        )

        mock_client = DatabricksFunctionClient()
        mock_client._execute_uc_function = Mock(
            return_value=Mock(format=format, value=function_output, error=None)
        )
        mock_client.validate_input_params = Mock()
        mock_client.get_function = Mock(return_value=function_mock)

        text_block = TextBlock(text="Fetching documents...", type="text")
        tool_use_block = ToolUseBlock(
            id="toolu_01A09q90qw90lq917835lq9",
            name=f"catalog__schema__retriever_tool_{format}",
            input={"query": "What is Databricks Partner Connect?"},
            type="tool_use",
        )
        response = Mock(spec=Message)
        response.stop_reason = "tool_use"
        response.content = [text_block, tool_use_block]
        response.role = "assistant"

        import mlflow

        if TEST_IN_DATABRICKS:
            import mlflow.tracking._model_registry.utils

            mlflow.tracking._model_registry.utils._get_registry_uri_from_spark_session = (
                lambda: "databricks-uc"
            )

        mlflow.anthropic.autolog()

        generate_tool_call_messages(
            response=response, conversation_history=dummy_history, client=mock_client
        )

        trace = mlflow.get_trace(mlflow.get_last_active_trace_id())
        assert trace is not None
        assert trace.data.spans[0].name == function_mock.full_name
        assert trace.info.execution_time_ms is not None
        assert trace.data.request == '{"query": "What is Databricks Partner Connect?"}'
        assert trace.data.response == RETRIEVER_OUTPUT_SCALAR

        mlflow.anthropic.autolog(disable=True)


def test_generate_tool_call_messages_sends_rejected_arguments_to_model(
    mock_message_multiple_tools, mock_client, dummy_history
):
    error = "Parameter unit is required but not provided."
    mock_client.execute_function.side_effect = [
        FunctionExecutionResult(format="SCALAR", value="65 degrees"),
        InvalidFunctionCallError(error),
    ]

    *_, tool_response_message = generate_tool_call_messages(
        response=mock_message_multiple_tools, conversation_history=dummy_history, client=mock_client
    )

    assert mock_client.execute_function.call_count == 2
    assert tool_response_message["content"] == [
        {
            "type": "tool_result",
            "tool_use_id": "toolu_01A09q90qw90lq917835lq9",
            "content": "65 degrees",
        },
        {
            "type": "tool_result",
            "tool_use_id": "toolu_02B24q89qw70lq986423lq6",
            "content": json.dumps({"error": error}),
            "is_error": True,
        },
    ]


def test_generate_tool_call_messages_raises_errors_the_model_cannot_correct(
    mock_message_multiple_tools, mock_client, dummy_history
):
    mock_client.execute_function.side_effect = ValueError("Use 'serverless' execution mode.")

    with pytest.raises(ValueError, match="Use 'serverless' execution mode."):
        generate_tool_call_messages(
            response=mock_message_multiple_tools,
            conversation_history=dummy_history,
            client=mock_client,
        )
