import json
from typing import Any, Dict, List, Optional

from openai.types.chat.chat_completion import ChatCompletion
from unitycatalog.ai.core.base import (
    BaseFunctionClient,
    FunctionExecutionResult,
    InvalidFunctionCallError,
)
from unitycatalog.ai.core.utils.client_utils import validate_or_set_default_client
from unitycatalog.ai.core.utils.function_processing_utils import construct_original_function_name
from unitycatalog.ai.core.utils.validation_utils import mlflow_tracing_enabled


def _execute_function(
    client: BaseFunctionClient, function_name: str, arguments: Dict[str, Any], **kwargs: Any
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


# TODO: support async
def generate_tool_call_messages(
    *, response: ChatCompletion, client: Optional[BaseFunctionClient] = None, choice_index: int = 0
) -> List[Dict[str, Any]]:
    """
    Generate tool call messages from the response.

    Note:
        This function relies on that the UC function names don't contain '__' in the catalog, schema
        or function names, and the total length of the function name is less than 64 characters.
        Otherwise, the original function name is not guaranteed to be correctly reconstructed.

    Args:
        response: The chat completion response object returned by the OpenAI API.
        client: The client for managing functions, must be an instance of BaseFunctionClient.
            Defaults to None.
        choice_index: The index of the choice to process. Defaults to 0. Note that multiple
            choices are not supported yet.

    Returns:
        A list of messages containing the assistant message and the function call results.
        The result of a function that failed is the JSON of its execution result, with the error.
        A call that names a function that does not exist, or whose arguments the function rejects,
        gets the same error result.

    Raises:
        json.JSONDecodeError: If a tool call's arguments are not valid JSON. Raised before any
            function in the response runs.
        ValueError: If a tool call's arguments are not a JSON object. Raised before any function
            in the response runs.
    """
    client = validate_or_set_default_client(client)
    message = response.choices[choice_index].message
    tool_calls = message.tool_calls
    function_calls = []
    if tool_calls:
        # Check every call's arguments before running any, so a bad call does not follow side
        # effects of earlier ones.
        parsed_tool_calls = []
        for tool_call in tool_calls:
            arguments = json.loads(tool_call.function.arguments)
            if not isinstance(arguments, dict):
                raise ValueError(
                    f"Tool call '{tool_call.id}' for function '{tool_call.function.name}' "
                    f"must have JSON object arguments, got {type(arguments).__name__}."
                )
            parsed_tool_calls.append((tool_call, arguments))
        for tool_call, arguments in parsed_tool_calls:
            func_name = construct_original_function_name(tool_call.function.name)
            result = _execute_function(
                client,
                func_name,
                arguments,
                enable_retriever_tracing=mlflow_tracing_enabled("openai"),
            )
            # A success keeps its {"content": ...} shape, and a failure sends the execution
            # result JSON so the model sees the error.
            content = (
                result.to_json()
                if result.error is not None
                else json.dumps({"content": result.to_json_value()})
            )
            function_call_result_message = {
                "role": "tool",
                "content": content,
                "tool_call_id": tool_call.id,
            }
            function_calls.append(function_call_result_message)
    assistant_message = message.to_dict()
    return [assistant_message, *function_calls]
