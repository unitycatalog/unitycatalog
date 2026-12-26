import copy
import datetime
import json
from unittest.mock import Mock

import pytest
from litellm.types.utils import (
    ChatCompletionMessageToolCall,
    Choices,
    Function,
    Message,
    ModelResponse,
)

from unitycatalog.ai.core.base import FunctionExecutionResult, InvalidFunctionCallError
from unitycatalog.ai.core.client import BaseFunctionClient
from unitycatalog.ai.litellm.utils import (
    ConversationMessage,
    ToolCallData,
    extract_tool_call_data,
    generate_tool_call_messages,
)


@pytest.fixture
def mock_client():
    client = Mock(spec=BaseFunctionClient)
    client.execute_function = Mock(
        return_value=FunctionExecutionResult(format="SCALAR", value="65 degrees")
    )
    return client


@pytest.fixture
def mock_single_tool() -> list[ChatCompletionMessageToolCall]:
    return [
        ChatCompletionMessageToolCall(
            function=Function(
                arguments='{"location": "San Francisco"}',
                name="main__default__get_current_weather",
            ),
            id="call_HSQTsZTvFfLySGY250051VQz",
            type="function",
        )
    ]


@pytest.fixture
def mock_multiple_tools() -> list[ChatCompletionMessageToolCall]:
    return [
        ChatCompletionMessageToolCall(
            function=Function(
                arguments='{"location": "San Francisco"}',
                name="main__default__get_current_weather",
            ),
            id="call_HSQTsZTvFfLySGY250051VQz",
            type="function",
        ),
        ChatCompletionMessageToolCall(
            function=Function(
                arguments='{"location": "Tokyo"}',
                name="main__default__get_current_weather",
            ),
            id="call_Ozd6L5vXIuKPlsmomMVPsHFM",
            type="function",
        ),
        ChatCompletionMessageToolCall(
            function=Function(
                arguments='{"location": "Paris"}',
                name="main__default__get_current_weather",
            ),
            id="call_MKQQrCiQhKXM6ZWtGTsASIXd",
            type="function",
        ),
    ]


@pytest.fixture
def mock_message_single_tool(mock_single_tool):
    mock = Mock(spec=ModelResponse)

    mock_choice = Mock(spec=Choices)
    mock_choice.finish_reason = "tool_calls"
    mock_choice.function_call = None

    mock_choice.message = Mock(spec=Message)
    mock_choice.message.content = None
    mock_choice.message.role = "assistant"
    mock_choice.message.tool_calls = mock_single_tool
    mock_choice.message.to_dict.return_value = {
        "content": None,
        "role": "assistant",
        "tool_calls": [
            {
                "function": {
                    "arguments": '{"location": "San Francisco"}',
                    "name": "main__default__get_current_weather",
                },
                "id": "call_1aW2jpx0R85gFlOp8cGZv3La",
                "type": "function",
            }
        ],
        "function_call": None,
    }

    mock.choices = [mock_choice]
    return mock


@pytest.fixture
def mock_message_multiple_tools(mock_multiple_tools):
    mock = Mock(spec=ModelResponse)

    mock_choice = Mock(spec=Choices)
    mock_choice.finish_reason = "tool_calls"
    mock_choice.function_call = None

    mock_choice.message = Mock(spec=Message)
    mock_choice.message.content = None
    mock_choice.message.role = "assistant"
    mock_choice.message.tool_calls = mock_multiple_tools
    mock_choice.message.to_dict.return_value = {
        "content": None,
        "role": "assistant",
        "tool_calls": [
            {
                "function": {
                    "arguments": '{"location": "San Francisco"}',
                    "name": "main__default__get_current_weather",
                },
                "id": "call_1aW2jpx0R85gFlOp8cGZv3La",
                "type": "function",
            }
        ],
        "function_call": None,
    }

    mock.choices = [mock_choice]
    return mock


@pytest.fixture
def mock_message_multiple_choices_multiple_tools(mock_multiple_tools):
    mock = Mock(spec=ModelResponse)

    mock_choice = Mock(spec=Choices)
    mock_choice.finish_reason = "tool_calls"
    mock_choice.function_call = None

    mock_choice.message = Mock(spec=Message)
    mock_choice.message.content = None
    mock_choice.message.role = "assistant"
    mock_choice.message.tool_calls = mock_multiple_tools

    mock.choices = [mock_choice] * 2
    return mock


@pytest.fixture
def dummy_history():
    return {"role": "user", "content": "What's the weather like in San Fransisco?"}


def test_extract_tool_call_data_single_tool(mock_message_single_tool):
    result = extract_tool_call_data(response=mock_message_single_tool)

    assert len(result) == 1
    tool_call = result[0][0]

    assert isinstance(tool_call, ToolCallData)
    assert tool_call.function_name == "main.default.get_current_weather"
    assert tool_call.arguments == {"location": "San Francisco"}
    assert tool_call.tool_call_id == "call_HSQTsZTvFfLySGY250051VQz"


def test_extract_tool_call_data_multiple_tools(mock_message_multiple_tools):
    result = extract_tool_call_data(response=mock_message_multiple_tools)

    assert len(result) == 1
    assert len(result[0]) == 3
    tool_calls = result[0]

    expected_values = [
        {
            "function_name": "main.default.get_current_weather",
            "arguments": {"location": "San Francisco"},
            "tool_call_id": "call_HSQTsZTvFfLySGY250051VQz",
        },
        {
            "function_name": "main.default.get_current_weather",
            "arguments": {"location": "Tokyo"},
            "tool_call_id": "call_Ozd6L5vXIuKPlsmomMVPsHFM",
        },
        {
            "function_name": "main.default.get_current_weather",
            "arguments": {"location": "Paris"},
            "tool_call_id": "call_MKQQrCiQhKXM6ZWtGTsASIXd",
        },
    ]

    assert len(tool_calls) == len(expected_values)
    for tool_call, expected in zip(tool_calls, expected_values):
        assert isinstance(tool_call, ToolCallData)
        assert tool_call.function_name == expected["function_name"]
        assert tool_call.arguments == expected["arguments"]
        assert tool_call.tool_call_id == expected["tool_call_id"]


def test_extract_tool_call_data_multiple_choices_multiple_tools(
    mock_message_multiple_choices_multiple_tools,
):
    result = extract_tool_call_data(response=mock_message_multiple_choices_multiple_tools)

    assert len(result) == 2
    assert len(result[0]) == 3

    expected_values = [
        {
            "function_name": "main.default.get_current_weather",
            "arguments": {"location": "San Francisco"},
            "tool_call_id": "call_HSQTsZTvFfLySGY250051VQz",
        },
        {
            "function_name": "main.default.get_current_weather",
            "arguments": {"location": "Tokyo"},
            "tool_call_id": "call_Ozd6L5vXIuKPlsmomMVPsHFM",
        },
        {
            "function_name": "main.default.get_current_weather",
            "arguments": {"location": "Paris"},
            "tool_call_id": "call_MKQQrCiQhKXM6ZWtGTsASIXd",
        },
    ]

    for choice in result:
        for tool_call, expected in zip(choice, expected_values):
            assert isinstance(tool_call, ToolCallData)
            assert tool_call.function_name == expected["function_name"]
            assert tool_call.arguments == expected["arguments"]
            assert tool_call.tool_call_id == expected["tool_call_id"]


def test_tool_call_data_execute(mock_client):
    tool_call = ToolCallData(
        function_name="catalog__schema__get_weather",
        arguments={"location": "San Francisco, CA", "unit": "celsius"},
        tool_call_id="toolu_01A09q90qw90lq917835lq9",
    )
    result = tool_call.execute(mock_client)

    mock_client.execute_function.assert_called_once_with(
        "catalog__schema__get_weather",
        {"location": "San Francisco, CA", "unit": "celsius"},
    )
    assert result == "65 degrees"


def test_tool_call_data_execute_sends_json_forms_of_result_values(mock_client):
    mock_client.execute_function.return_value = FunctionExecutionResult(
        format="SCALAR", value=[datetime.date(2024, 1, 2), b"hi"]
    )
    tool_call = ToolCallData(
        function_name="catalog__schema__get_days",
        arguments={},
        tool_call_id="toolu_01A09q90qw90lq917835lq9",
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
        tool_call_id="toolu_01A09q90qw90lq917835lq9",
    )

    assert tool_call.execute(mock_client) == str(value)


def test_generate_tool_call_messages_single_tool(
    mock_message_single_tool, mock_client, dummy_history
):
    result = generate_tool_call_messages(
        response=mock_message_single_tool,
        conversation_history=dummy_history,
        client=mock_client,
    )

    assert len(result) == 3
    conversational_history, assistant_message, tool_response_message = result

    assert conversational_history == dummy_history
    assert isinstance(assistant_message, dict)

    assert tool_response_message["role"] == "tool"
    assert tool_response_message["tool_call_id"] == "call_HSQTsZTvFfLySGY250051VQz"
    assert tool_response_message["content"] == "65 degrees"


@pytest.mark.parametrize("error", ["date is in the past", ""])
def test_generate_tool_call_messages_reports_function_error(
    mock_message_single_tool, mock_client, dummy_history, error
):
    mock_client.execute_function.return_value = FunctionExecutionResult(error=error)

    *_, tool_response_message = generate_tool_call_messages(
        response=mock_message_single_tool,
        conversation_history=dummy_history,
        client=mock_client,
    )

    assert tool_response_message["content"] == json.dumps({"error": error})


def test_generate_tool_call_messages_multiple_tools(
    mock_message_multiple_tools, mock_client, dummy_history
):
    result = generate_tool_call_messages(
        response=mock_message_multiple_tools,
        conversation_history=dummy_history,
        client=mock_client,
    )

    assert len(result) == 5
    conversational_history, assistant_message, *tool_response_message = result

    assert conversational_history == dummy_history
    assert isinstance(assistant_message, dict)

    assert len(tool_response_message) == 3

    assert tool_response_message[0]["role"] == "tool"
    assert tool_response_message[0]["tool_call_id"] == "call_HSQTsZTvFfLySGY250051VQz"
    assert tool_response_message[0]["content"] == "65 degrees"

    assert tool_response_message[1]["role"] == "tool"
    assert tool_response_message[1]["tool_call_id"] == "call_Ozd6L5vXIuKPlsmomMVPsHFM"
    assert tool_response_message[1]["content"] == "65 degrees"

    assert tool_response_message[2]["role"] == "tool"
    assert tool_response_message[2]["tool_call_id"] == "call_MKQQrCiQhKXM6ZWtGTsASIXd"
    assert tool_response_message[2]["content"] == "65 degrees"


def test_generate_tool_call_messages_accepts_previous_round_as_history(
    mock_message_single_tool, mock_message_multiple_tools, mock_client, dummy_history
):
    first_round = generate_tool_call_messages(
        response=mock_message_single_tool,
        conversation_history=dummy_history,
        client=mock_client,
    )
    second_round = generate_tool_call_messages(
        response=mock_message_multiple_tools,
        conversation_history=first_round,
        client=mock_client,
    )

    assert second_round[: len(first_round)] == first_round
    assert [message["tool_call_id"] for message in second_round[len(first_round) + 1 :]] == [
        "call_HSQTsZTvFfLySGY250051VQz",
        "call_Ozd6L5vXIuKPlsmomMVPsHFM",
        "call_MKQQrCiQhKXM6ZWtGTsASIXd",
    ]


@pytest.mark.parametrize("exclude_none", [True, False])
def test_generate_tool_call_messages_accepts_assistant_tool_call_message(
    mock_single_tool, mock_message_single_tool, mock_client, dummy_history, exclude_none
):
    history_row = Message(
        role="assistant",
        content=None,
        tool_calls=mock_single_tool,
    ).model_dump(exclude_none=exclude_none)
    if exclude_none:
        assert "content" not in history_row
    else:
        assert history_row["content"] is None

    tool_result_message = {
        "role": "tool",
        "tool_call_id": mock_single_tool[0].id,
        "name": "main.default.get_current_weather",
        "content": "65 degrees",
    }

    result = generate_tool_call_messages(
        response=mock_message_single_tool,
        conversation_history=[dummy_history, history_row, tool_result_message],
        client=mock_client,
    )

    if exclude_none:
        assert "content" not in history_row
    assert result[0] == dummy_history
    assert result[1]["role"] == "assistant"
    assert result[1]["content"] is None
    assert [tc["id"] for tc in result[1]["tool_calls"]] == [mock_single_tool[0].id]
    assert [tc["function"]["arguments"] for tc in result[1]["tool_calls"]] == [
        mock_single_tool[0].function.arguments
    ]
    assert result[2] == tool_result_message


def test_generate_tool_call_messages_accepts_custom_tool_calls_without_content(
    mock_message_single_tool, mock_client, dummy_history
):
    function_call = {
        "id": "call_1",
        "type": "function",
        "function": {"name": "tool", "arguments": "{}"},
    }
    custom_call = {"id": "call_2", "type": "custom", "custom": {"name": "fmt", "input": "hi"}}
    history_row = {"role": "assistant", "tool_calls": [function_call, custom_call]}

    result = generate_tool_call_messages(
        response=mock_message_single_tool,
        conversation_history=[dummy_history, history_row],
        client=mock_client,
    )

    assert result[1] == {**history_row, "content": None}


@pytest.mark.parametrize(
    "conversation_history",
    [
        [{"content": "no role"}],
        {"role": "user", "content": 123},
        {"role": "user"},
        {"role": "user", "contnet": "typo in the content key"},
        {"role": "assistant"},
        {"role": "assistant", "tool_calls": []},
        {"role": "assistant", "tool_calls": "not-a-list"},
        {"role": "assistant", "tool_calls": {"id": "call_1"}},
        {"role": "assistant", "tool_calls": [None]},
        {"role": "assistant", "tool_calls": [{}]},
        {"role": "assistant", "tool_calls": [{"id": "call_1", "function": {}}]},
        {"role": "assistant", "tool_calls": [{"id": "call_1", "type": "custom", "custom": {}}]},
        {
            "role": "assistant",
            "tool_calls": [{"id": "call_1", "type": "function", "function": {"name": "tool"}}],
        },
        {
            "role": "assistant",
            "tool_calls": [
                {"id": "call_1", "type": "bogus", "function": {"name": "tool", "arguments": "{}"}}
            ],
        },
        {"role": "assistant", "tool_calls": [{"id": "call_1", "type": [], "function": {}}]},
        {"role": "assistant", "tool_calls": [{"id": "call_1", "type": {}, "function": {}}]},
        {
            "role": "assistant",
            "tool_calls": [
                {"id": "call_1", "type": "function", "function": {"name": "tool", "arguments": {}}}
            ],
        },
    ],
)
def test_generate_tool_call_messages_invalid_history(
    mock_message_single_tool, mock_client, conversation_history
):
    with pytest.raises(ValueError, match="^Invalid conversation history format$"):
        generate_tool_call_messages(
            response=mock_message_single_tool,
            conversation_history=conversation_history,
            client=mock_client,
        )

    mock_client.execute_function.assert_not_called()


def test_conversation_message_to_dict_keeps_extra_fields():
    tool_message = {
        "role": "tool",
        "tool_call_id": "call_1aW2jpx0R85gFlOp8cGZv3La",
        "name": "main.default.get_current_weather",
        "content": "65 degrees",
    }

    assert ConversationMessage(**tool_message).to_dict() == tool_message


def test_generate_tool_call_messages_no_tool_use(
    mock_message_single_tool, mock_client, dummy_history
):
    response = copy.copy(mock_message_single_tool)
    response.choices[0].finish_reason = "stop"
    response.choices[0].message.tool_calls = None

    result = generate_tool_call_messages(
        response=response, conversation_history=dummy_history, client=mock_client
    )
    assert len(result) == 2

    history, assistant_message = result

    assert history == dummy_history
    assert assistant_message == {
        "content": None,
        "role": "assistant",
        "tool_calls": [
            {
                "function": {
                    "arguments": '{"location": "San Francisco"}',
                    "name": "main__default__get_current_weather",
                },
                "id": "call_1aW2jpx0R85gFlOp8cGZv3La",
                "type": "function",
            }
        ],
        "function_call": None,
    }


def test_generate_tool_call_messages_validate_default_client(
    mock_message_single_tool, dummy_history, monkeypatch
):
    monkeypatch.setattr(
        "unitycatalog.ai.core.base._is_databricks_client_available",
        lambda: False,
    )
    client = None

    with pytest.raises(ValueError, match="No client provided"):
        generate_tool_call_messages(
            response=mock_message_single_tool,
            conversation_history=dummy_history,
            client=client,
        )


def test_generate_tool_call_messages_sends_rejected_arguments_to_model(
    mock_message_multiple_tools, mock_client, dummy_history
):
    error = "Parameter location is required but not provided."
    mock_client.execute_function.side_effect = [
        FunctionExecutionResult(format="SCALAR", value="65 degrees"),
        InvalidFunctionCallError(error),
        FunctionExecutionResult(format="SCALAR", value="40 degrees"),
    ]

    *_, first, second, third = generate_tool_call_messages(
        response=mock_message_multiple_tools,
        conversation_history=dummy_history,
        client=mock_client,
    )

    assert mock_client.execute_function.call_count == 3
    assert (first["tool_call_id"], first["content"]) == (
        "call_HSQTsZTvFfLySGY250051VQz",
        "65 degrees",
    )
    assert (second["tool_call_id"], second["content"]) == (
        "call_Ozd6L5vXIuKPlsmomMVPsHFM",
        json.dumps({"error": error}),
    )
    assert (third["tool_call_id"], third["content"]) == (
        "call_MKQQrCiQhKXM6ZWtGTsASIXd",
        "40 degrees",
    )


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
