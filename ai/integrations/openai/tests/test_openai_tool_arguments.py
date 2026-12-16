import json
from typing import List
from unittest import mock

import pytest
from openai.types.chat.chat_completion import (
    ChatCompletion,
    ChatCompletionMessage,
    Choice,
)
from openai.types.chat.chat_completion_message_tool_call import (
    ChatCompletionMessageToolCall,
    Function,
)
from openai.types.completion_usage import CompletionTokensDetails, CompletionUsage

from unitycatalog.ai.core.base import BaseFunctionClient, FunctionExecutionResult
from unitycatalog.ai.openai.utils import generate_tool_call_messages


def _make_response(tool_calls: List[ChatCompletionMessageToolCall]) -> ChatCompletion:
    return ChatCompletion(
        id="chatcmpl-mock",
        choices=[
            Choice(
                finish_reason="tool_calls",
                index=0,
                logprobs=None,
                message=ChatCompletionMessage(
                    content=None,
                    refusal=None,
                    role="assistant",
                    function_call=None,
                    tool_calls=tool_calls,
                ),
            )
        ],
        created=1727076144,
        model="gpt-4o-mini-2024-07-18",
        object="chat.completion",
        service_tier=None,
        system_fingerprint="fp_mock",
        usage=CompletionUsage(
            completion_tokens=32,
            prompt_tokens=116,
            total_tokens=148,
            completion_tokens_details=CompletionTokensDetails(reasoning_tokens=0),
        ),
    )


@pytest.mark.parametrize(
    ("raw_arguments", "expected_type"),
    [
        ("null", "NoneType"),
        ("[]", "list"),
        ("false", "bool"),
        ("0", "int"),
        ('"text"', "str"),
        ("[1]", "list"),
    ],
)
def test_generate_tool_call_messages_rejects_non_object_arguments(
    raw_arguments: str, expected_type: str
):
    function_name = "ml__test__test_func"
    tool_call_id = "call_bad_args"
    response = _make_response(
        [
            ChatCompletionMessageToolCall(
                id=tool_call_id,
                function=Function(name=function_name, arguments=raw_arguments),
                type="function",
            )
        ]
    )
    client = mock.Mock(spec=BaseFunctionClient)

    with pytest.raises(ValueError) as exc_info:
        generate_tool_call_messages(response=response, client=client)

    message = str(exc_info.value)
    assert function_name in message
    assert tool_call_id in message
    assert expected_type in message
    client.execute_function.assert_not_called()


def test_generate_tool_call_messages_rejects_invalid_batch_without_partial_execution():
    response = _make_response(
        [
            ChatCompletionMessageToolCall(
                id="call_valid",
                function=Function(name="ml__test__first_func", arguments="{}"),
                type="function",
            ),
            ChatCompletionMessageToolCall(
                id="call_invalid",
                function=Function(name="ml__test__second_func", arguments="null"),
                type="function",
            ),
        ]
    )
    client = mock.Mock(spec=BaseFunctionClient)

    with pytest.raises(ValueError) as exc_info:
        generate_tool_call_messages(response=response, client=client)

    message = str(exc_info.value)
    assert "ml__test__second_func" in message
    assert "call_invalid" in message
    assert "NoneType" in message
    client.execute_function.assert_not_called()


@pytest.mark.parametrize(
    ("raw_arguments", "expected_arguments"),
    [
        ("{}", {}),
        ('{"x": 3}', {"x": 3}),
    ],
)
def test_generate_tool_call_messages_accepts_json_object_arguments(
    raw_arguments: str, expected_arguments: dict
):
    response = _make_response(
        [
            ChatCompletionMessageToolCall(
                id="call_valid",
                function=Function(name="ml__test__test_func", arguments=raw_arguments),
                type="function",
            )
        ]
    )
    client = mock.Mock(spec=BaseFunctionClient)
    client.execute_function.return_value = FunctionExecutionResult(format="SCALAR", value="ok")

    messages = generate_tool_call_messages(response=response, client=client)

    client.execute_function.assert_called_once_with(
        "ml.test.test_func", expected_arguments, enable_retriever_tracing=False
    )
    assert len(messages) == 2
    assert messages[0]["role"] == "assistant"
    assert messages[1] == {
        "role": "tool",
        "content": json.dumps({"content": "ok"}),
        "tool_call_id": "call_valid",
    }
