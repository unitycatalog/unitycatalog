import json
from typing import Any, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from litellm.types.utils import ChatCompletionMessageToolCall, Choices, Message
from unitycatalog.ai.core.base import FunctionExecutionResult, InvalidFunctionCallError
from unitycatalog.ai.core.client import BaseFunctionClient
from unitycatalog.ai.core.utils.client_utils import validate_or_set_default_client
from unitycatalog.ai.core.utils.function_processing_utils import (
    construct_original_function_name,
)

# The text fields of each OpenAI tool call type: a function call, or a custom tool call.
_TOOL_CALL_FIELDS = {"function": ("name", "arguments"), "custom": ("name", "input")}


def _is_tool_call(tool_call: Any) -> bool:
    """Whether tool_call has the shape of an OpenAI function or custom tool call."""
    if isinstance(tool_call, ChatCompletionMessageToolCall):
        tool_call = tool_call.model_dump()
    if not isinstance(tool_call, dict) or not isinstance(tool_call.get("id"), str):
        return False
    call_type = tool_call.get("type")
    if not isinstance(call_type, str) or call_type not in _TOOL_CALL_FIELDS:
        return False
    body = tool_call.get(call_type)
    return isinstance(body, dict) and all(
        isinstance(body.get(field), str) for field in _TOOL_CALL_FIELDS[call_type]
    )


class ConversationMessage(BaseModel):
    # Keep fields such as `tool_calls`, `tool_call_id` and `name` so the history can be sent back as-is
    model_config = ConfigDict(extra="allow")

    role: str = Field(
        ..., description="The role of the message sender, e.g., 'user' or 'assistant'."
    )
    content: Optional[Union[str, list[Any]]] = Field(
        ...,
        description="The content of the message, e.g. original user question or an assistant response. "
        "It is None for an assistant message that only requests tool calls.",
    )

    @model_validator(mode="before")
    @classmethod
    def _default_omitted_assistant_tool_call_content(cls, data: Any) -> Any:
        if (
            isinstance(data, dict)
            and "content" not in data
            and data.get("role") == "assistant"
            and isinstance(data.get("tool_calls"), list)
            and len(data["tool_calls"]) > 0
            and all(_is_tool_call(tool_call) for tool_call in data["tool_calls"])
        ):
            return {**data, "content": None}
        return data

    def to_dict(self) -> dict[str, Any]:
        return self.model_dump()


def _execute_function(
    client: BaseFunctionClient, function_name: str, arguments: dict[str, Any], **kwargs: Any
) -> FunctionExecutionResult:
    """
    Executes the function, and returns an error result instead of raising when the function does
    not exist or rejects the arguments, so the model can correct the call and the results of the
    other tool calls in the response are kept. Any other error, such as a function that the
    execution mode can't run, is raised, since the model can't correct it.
    """
    try:
        return client.execute_function(function_name, arguments, **kwargs)
    except InvalidFunctionCallError as e:
        return FunctionExecutionResult(error=str(e))


class ToolCallData:
    """
    Class representing a tool call, encapsulating the function name, arguments, and tool use ID.
    """

    def __init__(self, function_name: str, arguments: dict[str, Any], tool_call_id: str):
        self.function_name = function_name
        self.arguments = arguments
        self.tool_call_id = tool_call_id

    def to_dict(self) -> dict[str, Any]:
        """
        Converts the ToolCallData instance into a dictionary.

        Returns:
            dict[str, Any]: A dictionary representing the ToolCallData instance.
        """
        return {
            "function_name": self.function_name,
            "arguments": self.arguments,
            "tool_call_id": self.tool_call_id,
        }

    def execute(self, client: BaseFunctionClient) -> str:
        """
        Executes the Unity Catalog function using the provided client.

        Args:
            client (BaseFunctionClient): The client to use for executing the function.

        Returns:
            str: The result of the function execution, or the JSON of the execution result,
            including the error, if the function failed, does not exist or rejected the arguments.
        """
        result = _execute_function(client, self.function_name, self.arguments)
        return result.to_json() if result.error is not None else result.to_text()

    def to_tool_result_message(self, result: str) -> dict[str, Any]:
        """
        Creates a tool result message based on the result of the function execution.

        Args:
            result (str): The result of the tool execution.

        Returns:
            dict[str, Any]: A dictionary representing the tool result message.
        """
        return {
            "role": "tool",
            "tool_call_id": self.tool_call_id,
            "name": self.function_name,
            "content": result,
        }


def _extract_tool_call_data_from_choice(choice: Choices) -> list[ToolCallData]:
    tool_calls_data = []

    if choice.finish_reason == "tool_calls":
        if choice.message and (tool_calls := choice.message.tool_calls):
            for tool_call in tool_calls:
                if isinstance(tool_call, ChatCompletionMessageToolCall):
                    tool_calls_data.append(
                        ToolCallData(
                            function_name=construct_original_function_name(tool_call.function.name),
                            arguments=json.loads(tool_call.function.arguments),
                            tool_call_id=tool_call.id,
                        )
                    )

    return tool_calls_data


def extract_tool_call_data(response: Message) -> list[list[ToolCallData]]:
    """
    Extracts the tool call information from the LiteLLM response. Note there can be multiple tool
    choices for a single LiteLLM Message, and for each choice there can be multiple tool calls.

    Args:
        response (Message): The response from LiteLLM optionally containing tool usage blocks.

    Returns:
        list[list[ToolCallData]]: A list of ToolCallData objects containing function names,
        arguments, and tool use IDs.
    """
    return [_extract_tool_call_data_from_choice(choice) for choice in response.choices or []]


def generate_tool_call_messages(
    *,
    response: Message,
    conversation_history: Union[dict[str, Any], list[dict[str, Any]]],
    client: Optional[BaseFunctionClient] = None,
    choice_index: int = 0,
) -> list[dict[str, Any]]:
    """
    Generate tool call messages from the response.

    If there are multiple tool calls in the selected Choice, each tool's function call response will
    be appended to the messages as a unique message. For instance, if there are 2 tool calls
    requested by the LiteLLM response, we will append the following payload to the
    `conversation_history` and `response` list.

    [
        {"role", "user": "content": "function_1_response_as_a_string"},
        {"role", "user": "content": "function_2_response_as_a_string"}
    ]

    Args:
        response: The chat completion response object returned by the LiteLLM.completion API.
        client: The client for managing functions, must be an instance of BaseFunctionClient.
            Defaults to None.
        conversation_history (Union[dict[str, Any], list[dict[str, Any]]]): The history of the
            conversation to prepend.
        choice_index: The index of the choice to process. Defaults to 0. Note that multiple
            choices are not supported yet.

    Returns:
        A list of messages containing the assistant message and the function call results.
        The result of a function that failed is the JSON of its execution result, with the error.
    """
    client = validate_or_set_default_client(client)
    if isinstance(conversation_history, dict):
        conversation_history = [conversation_history]

    validated_history = []
    try:
        validated_history = [
            ConversationMessage(**message).model_dump() for message in conversation_history
        ]
    except ValidationError as e:
        raise ValueError("Invalid conversation history format") from e

    choice = response.choices[choice_index]

    function_calls = []
    for tool_call_data in _extract_tool_call_data_from_choice(choice):
        result = tool_call_data.execute(client)
        function_calls.append(tool_call_data.to_tool_result_message(result))

    assistant_message = choice.message.to_dict()
    return [*validated_history, assistant_message, *function_calls]
