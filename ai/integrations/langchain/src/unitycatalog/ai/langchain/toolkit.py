import logging
from typing import Any, Dict, List, Optional, Union

from langchain_core.runnables.config import run_in_executor
from langchain_core.tools import StructuredTool
from pydantic import BaseModel, Field, model_validator

from unitycatalog.ai.core.base import BaseFunctionClient
from unitycatalog.ai.core.utils.client_utils import validate_or_set_default_client
from unitycatalog.ai.core.utils.function_processing_utils import (
    generate_function_input_params_schema,
    get_tool_name,
    process_function_names,
    to_tool_call_parameters,
)
from unitycatalog.ai.core.utils.validation_utils import mlflow_tracing_enabled

_logger = logging.getLogger(__name__)


class UnityCatalogTool(StructuredTool):
    uc_function_name: str = Field(
        description="The full name of the function in the form of 'catalog.schema.function'",
    )
    client_config: Dict[str, Any] = Field(
        description="Configuration of the client for managing the tool",
    )

    # LangChain injects its `run_manager` and a `RunnableConfig` parameter (`config` in
    # StructuredTool) into `_run` and `_arun` when their signatures declare them, which would
    # overwrite UC function parameters with those names.
    def _run(self, *args: Any, **kwargs: Any) -> Any:
        if self.func is None:
            raise NotImplementedError("StructuredTool does not support sync invocation.")
        return self.func(*args, **kwargs)

    async def _arun(self, *args: Any, **kwargs: Any) -> Any:
        if self.coroutine is not None:
            return await self.coroutine(*args, **kwargs)
        # run_in_executor keeps the blocking call off the event loop and passes the caller's
        # context to the worker thread.
        return await run_in_executor(None, self._run, *args, **kwargs)

    # Schema defaults are the stored default text, so only passed arguments are forwarded.
    def _parse_input(
        self, tool_input: Union[str, Dict[str, Any]], tool_call_id: Optional[str]
    ) -> Union[str, Dict[str, Any]]:
        parsed = super()._parse_input(tool_input, tool_call_id)
        if isinstance(tool_input, str):
            return parsed
        return {name: value for name, value in parsed.items() if name in tool_input}


class UCFunctionToolkit(BaseModel):
    function_names: List[str] = Field(
        default_factory=list,
        description="The list of function names in the form of 'catalog.schema.function'",
    )

    tools_dict: Dict[str, UnityCatalogTool] = Field(
        default_factory=dict,
        description="The tools dictionary storing the function name and langchain tool mapping, no need to provide this field",
    )

    client: Optional[BaseFunctionClient] = Field(
        default=None,
        description="The client for managing functions, must be an instance of BaseFunctionClient",
    )

    filter_accessible_functions: bool = Field(
        default=False,
        description="When set to true, UCFunctionToolkit is initialized with functions that only the client has access to",
    )

    class Config:
        arbitrary_types_allowed = True

    @model_validator(mode="after")
    def validate_toolkit(self) -> "UCFunctionToolkit":
        client = validate_or_set_default_client(self.client)
        self.client = client

        function_names = self.function_names
        tools_dict = self.tools_dict

        self.tools_dict = process_function_names(
            function_names=function_names,
            tools_dict=tools_dict,
            client=client,
            filter_accessible_functions=self.filter_accessible_functions,
            uc_function_to_tool_func=self.uc_function_to_langchain_tool,
        )
        return self

    @staticmethod
    def uc_function_to_langchain_tool(
        *,
        function_name: str,
        client: Optional[BaseFunctionClient] = None,
        filter_accessible_functions: bool = False,
    ) -> Optional[UnityCatalogTool]:
        """
        Convert a UC function to Langchain StructuredTool

        Args:
            function_name: The full name of the function in the form of 'catalog.schema.function'
            client: The client for managing functions, must be an instance of BaseFunctionClient
        """
        client = validate_or_set_default_client(client)

        if function_name is None:
            raise ValueError("function_name must be provided.")
        try:
            function_info = client.get_function(function_name)
        except PermissionError as e:
            _logger.info(f"Skipping {function_name} due to permission errors.")
            if filter_accessible_functions:
                return None
            raise e

        args_schema = generate_function_input_params_schema(function_info).pydantic_model
        param_names = list(args_schema.model_fields)

        def func(*args: Any, **kwargs: Any) -> str:
            # LangChain passes a string tool input positionally and without type coercion.
            parameters = {**dict(zip(param_names, args, strict=False)), **kwargs}
            if args:
                validated = args_schema.model_validate(parameters)
                parameters = {name: getattr(validated, name) for name in parameters}
            result = client.execute_function(
                function_name=function_name,
                parameters=to_tool_call_parameters(parameters),
                enable_retriever_tracing=mlflow_tracing_enabled("langchain"),
            )
            return result.to_json()

        return UnityCatalogTool(
            name=get_tool_name(function_name),
            description=function_info.comment or "",
            func=func,
            args_schema=args_schema,
            uc_function_name=function_name,
            client_config=client.to_dict(),
        )

    @property
    def tools(self) -> List[UnityCatalogTool]:
        return list(self.tools_dict.values())
