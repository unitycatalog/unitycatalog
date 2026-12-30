import base64
import json
import logging
import math
import time
from dataclasses import dataclass
from decimal import Decimal
from io import StringIO
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Set, Union

from typing_extensions import override

from unitycatalog.ai.core.base import BaseFunctionClient, FunctionExecutionResult
from unitycatalog.ai.core.envs.databricks_env_vars import (
    UCAI_DATABRICKS_SERVERLESS_EXECUTION_RESULT_ROW_LIMIT,
    UCAI_DATABRICKS_WAREHOUSE_EXECUTE_FUNCTION_BYTE_LIMIT,
    UCAI_DATABRICKS_WAREHOUSE_EXECUTE_FUNCTION_ROW_LIMIT,
    UCAI_DATABRICKS_WAREHOUSE_EXECUTE_FUNCTION_WAIT_TIMEOUT,
    UCAI_DATABRICKS_WAREHOUSE_RETRY_TIMEOUT,
)
from unitycatalog.ai.core.executor.local_subprocess import run_in_sandbox_subprocess
from unitycatalog.ai.core.paged_list import PagedList
from unitycatalog.ai.core.types import Variant
from unitycatalog.ai.core.utils.callable_utils import (
    ServiceCredential,
    dynamically_construct_python_function,
    generate_sql_function_body,
    generate_wrapped_sql_function_body,
    get_callable_definition,
)
from unitycatalog.ai.core.utils.execution_utils import (
    ExecutionModeDatabricks,
    load_function_from_string,
)
from unitycatalog.ai.core.utils.function_processing_utils import (
    extract_function_name,
    get_function_credentials,
    get_function_secrets,
    is_literal_default,
    is_null_default,
    process_function_parameter_defaults,
)
from unitycatalog.ai.core.utils.retry_utils import retry_on_session_expiration
from unitycatalog.ai.core.utils.type_utils import (
    column_type_to_python_type,
    convert_timedelta_to_interval_str,
    convert_to_json_value,
    encode_nested_bytes,
    is_time_type,
    is_value_of_column_type,
)
from unitycatalog.ai.core.utils.validation_utils import (
    FullFunctionName,
    check_function_info,
    validate_param,
)

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.catalog import (
        FunctionInfo,
        FunctionParameterInfo,
    )
    from databricks.sdk.service.sql import StatementParameterListItem, StatementState

DATABRICKS_CONNECT_SUPPORTED_VERSION = "15.1.0"
DATABRICKS_CONNECT_IMPORT_ERROR_MESSAGE = (
    "Could not import databricks-connect python package. "
    "To interact with UC functions using serverless compute, install the package with "
    f"`pip install databricks-connect>={DATABRICKS_CONNECT_SUPPORTED_VERSION}`. "
    "Please note this requires python>=3.10."
)
DATABRICKS_CONNECT_VERSION_NOT_SUPPORTED_ERROR_MESSAGE = (
    "Serverless is not supported by the "
    "current databricks-connect version, install with "
    f"`pip install databricks-connect>={DATABRICKS_CONNECT_SUPPORTED_VERSION}` "
    "to use serverless compute in Databricks. Please note this requires python>=3.10."
)
_logger = logging.getLogger(__name__)


def get_default_databricks_workspace_client(profile=None) -> "WorkspaceClient":
    try:
        from databricks.sdk import WorkspaceClient
    except ImportError as e:
        raise ImportError(
            "Could not import databricks-sdk python package. "
            "If you want to use databricks backend then "
            "please install it with `pip install databricks-sdk`."
        ) from e
    return WorkspaceClient(profile=profile)


def _validate_databricks_connect_available() -> bool:
    try:
        from databricks.connect.session import DatabricksSession  # noqa: F401

        if not hasattr(DatabricksSession.builder, "serverless"):
            raise Exception(DATABRICKS_CONNECT_VERSION_NOT_SUPPORTED_ERROR_MESSAGE)
    except ImportError as e:
        raise Exception(DATABRICKS_CONNECT_IMPORT_ERROR_MESSAGE) from e


def _declared_securables(function_info: "FunctionInfo") -> str:
    """
    Describe the credentials and secrets a function declares, for use in error messages.

    Args:
        function_info: The FunctionInfo to inspect.

    Returns:
        A human-readable description such as "service credentials and secrets", or an empty
        string when the function declares neither.
    """
    declared = []
    if get_function_credentials(function_info):
        declared.append("service credentials")
    if get_function_secrets(function_info):
        declared.append("secrets")
    return " and ".join(declared)


def _is_in_databricks_notebook_environment() -> bool:
    try:
        from dbruntime.databricks_repl_context import get_context

        return get_context().isInNotebook
    except Exception:
        return False


class DatabricksFunctionClient(BaseFunctionClient):
    """
    Databricks UC function calling client
    """

    def __init__(
        self,
        client: Optional["WorkspaceClient"] = None,
        *,
        profile: Optional[str] = None,
        execution_mode: str = "serverless",
        **kwargs: Any,
    ) -> None:
        """
        Databricks UC function calling client.

        Args:
            client: The databricks workspace client. If it's None, a default databricks workspace client
                is generated based on the configuration. Defaults to None.
            profile: The configuration profile to use for databricks connect. Defaults to None.
            execution_mode: The execution mode of the client. Defaults to "serverless".
        """
        # warehouse_id is intentionally undocumented. It enables routing function execution
        # through a SQL warehouse instead of serverless compute, for use cases that require it.
        # This is not recommended for general use.
        self.warehouse_id: Optional[str] = kwargs.pop("warehouse_id", None)
        self.client = client or get_default_databricks_workspace_client(profile=profile)
        self.profile = profile
        self.execution_mode = ExecutionModeDatabricks.validate(execution_mode)
        self.spark = None
        if self.execution_mode == ExecutionModeDatabricks.SERVERLESS and not self.warehouse_id:
            self.set_spark_session()
        self._is_default_client = client is None
        super().__init__()

    def _is_spark_session_active(self):
        if self.spark is None:
            return False
        if hasattr(self.spark, "is_stopped"):
            return not self.spark.is_stopped
        return self.spark.getActiveSession() is not None

    def set_spark_session(self):
        """
        Initialize the spark session with serverless compute if not already active.
        """
        if not self._is_spark_session_active():
            self.initialize_spark_session()

    def stop_spark_session(self):
        if self._is_spark_session_active():
            self.spark.stop()

    def initialize_spark_session(self):
        """
        Initialize the spark session with serverless compute.
        This method is called when the spark session is not active.
        """
        _validate_databricks_connect_available()

        from databricks.connect.session import DatabricksSession as SparkSession

        if self.profile:
            builder = SparkSession.builder.profile(self.profile).serverless(True)
        elif self.client is not None:
            config = self.client.config
            config.as_dict().pop("cluster_id", None)
            config.serverless_compute_id = "auto"  # Setting Serverless to true by adding "auto"
            builder = SparkSession.builder.sdkConfig(config)
        else:
            builder = SparkSession.builder.serverless(True)
        self.spark = builder.getOrCreate()

    def refresh_client_and_session(self):
        """
        Refreshes the databricks client and spark session if the session_id has been invalidated due to expiration of temporary credentials.
        If the client is running within an interactive Databricks notebook environment, the spark session is not terminated.
        """

        _logger.info("Refreshing Databricks client and Spark session due to session expiration.")
        self.client = get_default_databricks_workspace_client(profile=self.profile)
        if not _is_in_databricks_notebook_environment():
            self.stop_spark_session()
        self.initialize_spark_session()

    @retry_on_session_expiration
    @override
    def create_function(
        self,
        *,
        sql_function_body: Optional[str] = None,
    ) -> "FunctionInfo":
        """
        Create a UC function with the given sql body or function info.

        Note: `databricks-connect` is required to use this function, make sure its version is 15.1.0 or above to use
            serverless compute.

        Args:
            sql_function_body: The sql body of the function. Defaults to None.
                It should follow the syntax of CREATE FUNCTION statement in Databricks.
                Ref: https://docs.databricks.com/en/sql/language-manual/sql-ref-syntax-ddl-create-sql-function.html#syntax

        Returns:
            FunctionInfo: The created function info.
        """
        if sql_function_body:
            self.set_spark_session()
            # TODO: add timeout
            self.spark.sql(sql_function_body)
            created_function_info = self.get_function(extract_function_name(sql_function_body))
            check_function_info(created_function_info)
            return created_function_info
        # TODO: support creating from function_info after CreateFunction bug is fixed in databricks-sdk
        # return self.client.functions.create(function_info)
        raise ValueError("sql_function_body must be provided.")

    @retry_on_session_expiration
    @override
    def create_python_function(
        self,
        *,
        func: Callable[..., Any],
        catalog: str,
        schema: str,
        replace: bool = False,
        dependencies: Optional[list[str]] = None,
        environment_version: str = "None",
        credentials: Optional[list[Union[str, ServiceCredential]]] = None,
        secrets: Optional[list[str]] = None,
    ) -> "FunctionInfo":
        """
        Create a Unity Catalog (UC) function directly from a Python function.

        This API allows you to convert a Python function into a Unity Catalog User-Defined Function (UDF).
        It automates the creation of UC functions while ensuring that the Python function meets certain
        criteria and adheres to best practices.

        **Requirements:**

        1. **Type Annotations**:
            - The Python function must use argument and return type annotations. These annotations are used
            to generate the SQL signature of the UC function.
            - Supported Python types and their corresponding UC types are as follows:

            | Python Type          | Unity Catalog Type       |
            |----------------------|--------------------------|
            | `int`                | `LONG`                |
            | `float`              | `DOUBLE`                 |
            | `str`                | `STRING`                 |
            | `bool`               | `BOOLEAN`                |
            | `Decimal`            | `DECIMAL`                |
            | `datetime.date`      | `DATE`                   |
            | `datetime.timedelta` | `INTERVAL DAY TO SECOND` |
            | `datetime.datetime`  | `TIMESTAMP`              |
            | `list`               | `ARRAY`                  |
            | `tuple`              | `ARRAY`                  |
            | `dict`               | `MAP`                    |
            | `bytes`              | `BINARY`                 |

            - **Example of a valid function**:
            ```python
            def my_function(a: int, b: str) -> float:
                return a + len(b)
            ```

            - **Invalid function (missing type annotations)**:
            ```python
            def my_function(a, b):
                return a + len(b)
            ```
            Attempting to create a UC function from a function without type hints will raise an error, as the
            system relies on type hints to generate the UC function's signature.

            - For container types like `list`, `tuple` and `dict`, the inner types **must be specified** and must be
            uniform (Union types are not permitted). For example:

            ```python
            def my_function(a: List[int], b: Dict[str, float]) -> List[str]:
                return [str(x) for x in a]
            ```

            - var args and kwargs are not supported. All arguments must be explicitly defined in the function signature.

        2. **Google Docstring Guidelines**:
            - It is required to include detailed Python docstrings in your function to provide additional context.
            The docstrings will be used to auto-generate parameter descriptions and a function-level comment.

            - A **function description** must be provided at the beginning of the docstring (within the triple quotes)
            to describe the function's purpose. This description will be used as the function-level comment in the UC function.
            The description **must** be included in the first portion of the docstring prior to any argument descriptions.

            - **Parameter descriptions** are optional but recommended. If provided, they should be included in the
            Google-style docstring. The parameter descriptions will be used to auto-generate detailed descriptions for
            each parameter in the UC function. The additional context provided by these argument descriptions can be
            useful for agent applications to understand context of the arguments and their purpose.

            - Only **Google-style docstrings** are supported for this auto-generation. For example:
            ```python
            def my_function(a: int, b: str) -> float:
                \"\"\"
                Adds the length of a string to an integer.

                Args:
                    a (int): The integer to add to.
                    b (str): The string whose length will be added.

                Returns:
                    float: The sum of the integer and the string length.
                \"\"\"
                return a + len(b)
            ```
            - If docstrings do not conform to Google-style for specifying arguments descriptions, parameter descriptions
             will default to `"Parameter <name>"`, and no further information will be provided in the function comment
             for the given parameter.

            For examples of Google docstring guidelines, see
            [this link](https://sphinxcontrib-napoleon.readthedocs.io/en/latest/example_google.html)

        3. **External Dependencies**:
            - Unity Catalog UDFs are limited to Python standard libraries and Databricks-provided libraries. If your
            function relies on unsupported external dependencies, the created UC function may fail at runtime.
            - It is strongly recommended to test the created function by executing it before integrating it into
            GenAI or other tools.

        4. **Service Credentials and Secrets**:
            - A function can declare Unity Catalog service credentials and secrets that its body may read at
            execution time. The declaration is made here; the function body reads them through the Databricks
            runtime modules:

            ```python
            from unitycatalog.ai.core.utils.callable_utils import ServiceCredential

            def read_bucket(key: str) -> str:
                \"\"\"
                Read an object from S3.

                Args:
                    key (str): The object key to read.

                Returns:
                    str: The object contents.
                \"\"\"
                from databricks.service_credentials.credential_retriever import CredentialRetriever
                from databricks.secrets.secrets import get

                token = CredentialRetriever().get_aws_credential("prod-s3").access_key_id
                api_key = get("main", "default", "api_key")
                ...

            client.create_python_function(
                func=read_bucket,
                catalog="main",
                schema="ai",
                environment_version="6",
                credentials=[ServiceCredential(name="prod-s3", is_default=True)],
                secrets=["main.default.api_key"],
            )
            ```

            - Declaring secrets requires an explicit `environment_version` of '6' or higher; the version Unity
            Catalog selects implicitly does not include the `databricks.secrets` module.
            - Functions that declare credentials or secrets cannot be run in 'local' execution mode, which has no
            access to the Unity Catalog credential and secret services. Use 'serverless' execution mode instead.

        5. **Regular Functions Only**:
            - The Python function must be a regular `def`. A coroutine function or async generator function
            defined with `async def`, or a `functools.wraps` wrapper around one, raises a `ValueError`.

        **Function Metadata**:
        - Docstrings (if provided and Google-style) will automatically be included as detailed descriptions for
        function parameters as well as for the function itself, enhancing the discoverability of the utility of your
        UC function.

        **Example**:
        ```python
        def example_function(x: int, y: int) -> float:
            \"\"\"
            Multiplies an integer by the length of a string.

            Args:
                x (int): The number to be multiplied.
                y (int): A string whose length will be used for multiplication.

            Returns:
                float: The product of the integer and the string length.
            \"\"\"
            return x * len(y)

        client.create_python_function(
            func=example_function,
            catalog="my_catalog",
            schema="my_schema"
        )
        ```

        **Overwriting a function**:
        - If a function with the same name already exists in the specified catalog and schema, the function will not be
        created by default. To overwrite the existing function, set the `replace` parameter to `True`.

        Args:
            func: The Python function to convert into a UDF.
            catalog: The catalog name in which to create the function.
            schema: The schema name in which to create the function.
            replace: Whether to replace the function if it already exists. Defaults to False.
            dependencies: A list of external dependencies required by the function. Defaults to an empty list. Note that the
                `dependencies` parameter is not supported in all runtimes. Ensure that you are using a runtime that supports environment
                and dependency declaration prior to creating a function that defines dependencies.
                Standard PyPI package declarations are supported (i.e., `requests>=2.25.1`).
            environment_version: The version of the environment in which the function will be executed. Defaults to 'None'. Note
                that the `environment_version` parameter is not supported in all runtimes. Ensure that you are using a runtime that
                supports environment and dependency declaration prior to creating a function that declares an environment verison.
            credentials: An optional list of Unity Catalog service credentials to make available to the function body. Each entry is
                either a credential name or a `ServiceCredential`, which additionally supports an alias to refer to the credential by
                and marking it as the function's default credential. At most one credential can be the default.
            secrets: An optional list of Unity Catalog secrets to make available to the function body, each a three-part name of the
                form 'catalog.schema.key'. Declaring secrets requires `environment_version` to be '6' or higher.

        Returns:
            FunctionInfo: Metadata about the created function, including its name and signature.

        Raises:
            ValueError: If `func` is not a valid function to register, for example if it is defined
                with `async def`.
        """

        if not callable(func):
            raise ValueError("The provided function is not callable.")

        sql_function_body = generate_sql_function_body(
            func=func,
            catalog=catalog,
            schema=schema,
            replace=replace,
            dependencies=dependencies,
            environment_version=environment_version,
            credentials=credentials,
            secrets=secrets,
        )

        try:
            return self.create_function(sql_function_body=sql_function_body)
        except Exception as e:
            if "Parameter default value is not supported" in str(e):
                # this is a known issue with external python functions in Unity Catalog. Defining a SQL body statement
                # can be used as a workaround for this issue.
                raise ValueError(
                    "Default parameters are not permitted with the create_python_function API. "
                    "Specify a SQL body statement for defaults and use the create_function API "
                    "to define functions with default values."
                ) from e
            raise e

    @retry_on_session_expiration
    @override
    def create_wrapped_function(
        self,
        *,
        primary_func: Callable[..., Any],
        functions: list[Callable[..., Any]],
        catalog: str,
        schema: str,
        replace=False,
        dependencies: Optional[list[str]] = None,
        environment_version: str = "None",
        credentials: Optional[list[Union[str, ServiceCredential]]] = None,
        secrets: Optional[list[str]] = None,
    ) -> "FunctionInfo":
        """
        Create a wrapped function comprised of a `primary_func` function and in-lined wrapped `functions` within the `primary_func` body.

        Note: `databricks-connect` is required to use this function, make sure its version is 15.1.0 or above to use
            serverless compute.

        Args:
            primary_func: The primary function to be wrapped.
            functions: A list of functions to be wrapped inline within the body of `primary_func`.
            catalog: The catalog name.
            schema: The schema name.
            replace: Whether to replace the function if it already exists. Defaults to False.
            dependencies: A list of external dependencies required by the function. Defaults to an empty list. Note that the
                `dependencies` parameter is not supported in all runtimes. Ensure that you are using a runtime that supports environment
                and dependency declaration prior to creating a function that defines dependencies.
                Standard PyPI package declarations are supported (i.e., `requests>=2.25.1`).
            environment_version: The version of the environment in which the function will be executed. Defaults to 'None'. Note
                that the `environment_version` parameter is not supported in all runtimes. Ensure that you are using a runtime that
                supports environment and dependency declaration prior to creating a function that declares an environment verison.
            credentials: An optional list of Unity Catalog service credentials to make available to the function body. Each entry is
                either a credential name or a `ServiceCredential`, which additionally supports an alias to refer to the credential by
                and marking it as the function's default credential. At most one credential can be the default.
            secrets: An optional list of Unity Catalog secrets to make available to the function body, each a three-part name of the
                form 'catalog.schema.key'. Declaring secrets requires `environment_version` to be '6' or higher.

        Returns:
            FunctionInfo: Metadata about the created function, including its name and signature.

        Raises:
            ValueError: If `primary_func` or `functions` are not valid to register, for example if
                `primary_func` is defined with `async def`.
        """
        if not callable(primary_func):
            raise ValueError("The provided primary function is not callable.")

        sql_function_body = generate_wrapped_sql_function_body(
            primary_func=primary_func,
            functions=functions,
            catalog=catalog,
            schema=schema,
            replace=replace,
            dependencies=dependencies,
            environment_version=environment_version,
            credentials=credentials,
            secrets=secrets,
        )

        return self.create_function(sql_function_body=sql_function_body)

    @override
    def get_function(self, function_name: str, **kwargs: Any) -> "FunctionInfo":
        """
        Get a function by its name.

        Args:
            function_name: The name of the function to get.
            kwargs: additional key-value pairs to include when getting the function.
            Allowed keys for retrieving functions are:
            - include_browse: bool (default to None)
                Whether to include functions in the response for which the principal can only
                access selective metadata for.

        Note:
            The function name shouldn't be *, to get all functions in a catalog and schema,
            please use list_functions API instead.

        Returns:
            FunctionInfo: The function info.
        """
        from databricks.sdk.errors.platform import PermissionDenied

        full_func_name = FullFunctionName.validate_full_function_name(function_name)
        if "*" in full_func_name.function:
            raise ValueError(
                "function name cannot include *, to get all functions in a catalog and schema, "
                "please use list_functions API instead."
            )
        try:
            return self.client.functions.get(function_name)
        except PermissionDenied as e:
            raise PermissionError(f"Permission denied: {e}") from e

    @override
    def list_functions(
        self,
        catalog: str,
        schema: str,
        max_results: Optional[int] = None,
        page_token: Optional[str] = None,
        include_browse: Optional[bool] = None,
    ) -> PagedList["FunctionInfo"]:
        """
        List functions in a catalog and schema.

        Args:
            catalog: The catalog name.
            schema: The schema name.
            max_results: The maximum number of functions to return. Defaults to None.
            page_token: The token for the next page. Defaults to None.
            include_browse: Whether to include functions in the response for which the
            principal can only access selective metadata for. Defaults to None.

        Returns:
            PageList[FunctionInfo]: The paginated list of function infos.
        """
        from databricks.sdk.service.catalog import FunctionInfo

        # do not reuse self.client.functions.list because the list API in databricks-sdk
        # doesn't work for max_results and page_token
        query = {}
        if catalog is not None:
            query["catalog_name"] = catalog
        if max_results is not None:
            query["max_results"] = max_results
        if page_token is not None:
            query["page_token"] = page_token
        if schema is not None:
            query["schema_name"] = schema
        if include_browse is not None:
            query["include_browse"] = include_browse
        headers = {
            "Accept": "application/json",
        }

        function_infos = []
        json = self.client.functions._api.do(
            "GET", "/api/2.1/unity-catalog/functions", query=query, headers=headers
        )
        if "functions" in json:
            function_infos = [FunctionInfo.from_dict(v) for v in json["functions"]]
        token = json.get("next_page_token")
        return PagedList(function_infos, token)

    @override
    def _validate_param_type(self, value: Any, param_info: "FunctionParameterInfo") -> None:
        value_python_type = column_type_to_python_type(param_info.type_name.value)
        if value is None and is_null_default(param_info.parameter_default):
            return
        if value_python_type is Variant:
            Variant.validate(value)
            return
        if not is_value_of_column_type(value, param_info.type_name.value, value_python_type):
            raise ValueError(
                f"Parameter {param_info.name} should be of type {param_info.type_name.value} "
                f"(corresponding python type {value_python_type}), but got {type(value)}"
            )
        validate_param(value, param_info.type_name.value, param_info.type_text)

    @override
    def execute_function(
        self, function_name: str, parameters: Optional[Dict[str, Any]] = None, **kwargs: Any
    ) -> FunctionExecutionResult:
        """
        Execute a UC function by name with the given parameters.

        Args:
            function_name: The name of the function to execute.
            parameters: The parameters to pass to the function. Defaults to None.
            kwargs: additional key-value pairs to include when executing the function.
                Allowed keys for retrieving functions are:
                - include_browse: bool (default to False)
                    Whether to include functions in the response for which the principal can only access selective
                    metadata for.
                Allowed keys for executing functions are:
                - wait_timeout: str (default to `30s`)
                    The time in seconds the call will wait for the statement's result set as `Ns`, where `N` can be set
                    to 0 or to a value between 5 and 50.

                    When set to `0s`, the statement will execute in asynchronous mode and the call will not wait for the
                    execution to finish. In this case, the call returns directly with `PENDING` state and a statement ID
                    which can be used for polling with :method:statementexecution/getStatement.

                    When set between 5 and 50 seconds, the call will behave synchronously up to this timeout and wait
                    for the statement execution to finish. If the execution finishes within this time, the call returns
                    immediately with a manifest and result data (or a `FAILED` state in case of an execution error). If
                    the statement takes longer to execute, `on_wait_timeout` determines what should happen after the
                    timeout is reached.
                - row_limit: int (default to 100)
                    Applies the given row limit to the statement's result set, but unlike the `LIMIT` clause in SQL, it
                    also sets the `truncated` field in the response to indicate whether the result was trimmed due to
                    the limit or not.
                - byte_limit: int (default to 1048576 = 1MB)
                    Applies the given byte limit to the statement's result size. Byte counts are based on internal data
                    representations and might not match the final size in the requested `format`. If the result was
                    truncated due to the byte limit, then `truncated` in the response is set to `true`. When using
                    `EXTERNAL_LINKS` disposition, a default `byte_limit` of 100 GiB is applied if `byte_limit` is not
                    explcitly set.

        Returns:
            FunctionExecutionResult: The result of executing the function.
        """
        return super().execute_function(function_name, parameters, **kwargs)

    @override
    def _execute_uc_function(
        self, function_info: "FunctionInfo", parameters: Dict[str, Any], **kwargs: Any
    ) -> Any:
        check_function_info(function_info)
        if self.warehouse_id:
            return self._execute_uc_functions_with_warehouse(function_info, parameters)
        elif self.execution_mode == ExecutionModeDatabricks.SERVERLESS:
            return self._execute_uc_functions_with_serverless(function_info, parameters)
        elif self.execution_mode == ExecutionModeDatabricks.LOCAL:
            return self._execute_uc_functions_with_local(function_info, parameters)
        else:
            raise NotImplementedError(
                f"Execution mode {self.execution_mode} is not supported for function execution."
            )

    def _execute_uc_functions_with_warehouse(
        self, function_info: "FunctionInfo", parameters: Dict[str, Any]
    ) -> "FunctionExecutionResult":
        from databricks.sdk.service.sql import StatementState

        _logger.info("Executing function using SQL warehouse (warehouse_id=%s).", self.warehouse_id)

        parametrized_statement = get_execute_function_sql_stmt(function_info, parameters)
        response = self.client.statement_execution.execute_statement(
            statement=parametrized_statement.statement,
            warehouse_id=self.warehouse_id,
            parameters=parametrized_statement.parameters,
            wait_timeout=UCAI_DATABRICKS_WAREHOUSE_EXECUTE_FUNCTION_WAIT_TIMEOUT.get(),
            row_limit=int(UCAI_DATABRICKS_WAREHOUSE_EXECUTE_FUNCTION_ROW_LIMIT.get()),
            byte_limit=int(UCAI_DATABRICKS_WAREHOUSE_EXECUTE_FUNCTION_BYTE_LIMIT.get()),
        )
        if response.status and job_pending(response.status.state) and response.statement_id:
            statement_id = response.statement_id
            _logger.info("Statement still pending; polling for completion...")
            wait_time = 0
            retry_cnt = 0
            client_execution_timeout = int(UCAI_DATABRICKS_WAREHOUSE_RETRY_TIMEOUT.get())
            while wait_time < client_execution_timeout:
                wait = min(2**retry_cnt, client_execution_timeout - wait_time)
                time.sleep(wait)
                response = self.client.statement_execution.get_statement(statement_id)
                if response.status is None or not job_pending(response.status.state):
                    break
                wait_time += wait
                retry_cnt += 1
            if response.status and job_pending(response.status.state):
                return FunctionExecutionResult(
                    error=f"Statement execution is still {response.status.state.value.lower()} after "
                    f"{wait_time} seconds. Increase {UCAI_DATABRICKS_WAREHOUSE_RETRY_TIMEOUT.name} "
                    f"(default: {UCAI_DATABRICKS_WAREHOUSE_RETRY_TIMEOUT.default_value}s) to wait longer."
                )
        if response.status is None:
            return FunctionExecutionResult(error=f"Statement execution failed: {response}")
        if response.status.state != StatementState.SUCCEEDED:
            error = response.status.error
            if error is None:
                return FunctionExecutionResult(
                    error=f"Statement execution failed but no error message was provided: {response}"
                )
            return FunctionExecutionResult(error=f"{error.error_code}: {error.message}")

        manifest = response.manifest
        if manifest is None:
            return FunctionExecutionResult(
                error="Statement execution succeeded but no manifest was returned."
            )
        truncated = manifest.truncated
        if response.result is None:
            return FunctionExecutionResult(
                error="Statement execution succeeded but no result was provided."
            )
        data_array = response.result.data_array
        if is_scalar(function_info):
            value = None
            if data_array and len(data_array) > 0 and len(data_array[0]) > 0:
                value = data_array[0][0]
            return FunctionExecutionResult(format="SCALAR", value=value, truncated=truncated)
        else:
            try:
                import pandas as pd
            except ImportError as e:
                raise ImportError(
                    "Could not import pandas python package. "
                    "Please install it with `pip install pandas`."
                ) from e

            schema = manifest.schema
            if schema is None or schema.columns is None:
                return FunctionExecutionResult(
                    error="Statement execution succeeded but no schema was provided for table function."
                )
            columns = [c.name for c in schema.columns]
            if data_array is None:
                data_array = []
            pdf = pd.DataFrame(data_array, columns=columns)
            csv_buffer = StringIO()
            pdf.to_csv(csv_buffer, index=False)
            return FunctionExecutionResult(
                format="CSV", value=csv_buffer.getvalue(), truncated=truncated
            )

    @retry_on_session_expiration
    def _execute_uc_functions_with_serverless(
        self, function_info: "FunctionInfo", parameters: Dict[str, Any]
    ) -> FunctionExecutionResult:
        _logger.info("Using databricks connect to execute functions with serverless compute.")
        self.set_spark_session()

        sql_command = get_execute_function_sql_command(function_info, parameters)
        try:
            result = self.spark.sql(sqlQuery=sql_command.sql_query, args=sql_command.args or None)
            if is_scalar(function_info):
                value = _spark_scalar_result_to_text(result.collect()[0][0])
                return FunctionExecutionResult(format="SCALAR", value=value)
            else:
                import pandas as pd

                row_limit = UCAI_DATABRICKS_SERVERLESS_EXECUTION_RESULT_ROW_LIMIT.get()
                truncated = result.count() > row_limit
                limited = result.limit(row_limit)
                # Each cell gets the text a scalar result of its type gets. toPandas() is not used:
                # it turns an ARRAY into a numpy array, whose text drops the middle of a long
                # array and rounds doubles to 8 digits, and a BIGINT column with a NULL into
                # doubles, which lose digits beyond 2**53.
                types = [field.dataType for field in limited.schema.fields]
                rows = [
                    [
                        _spark_scalar_result_to_text(_shortest_floats(value, data_type))
                        for value, data_type in zip(row, types, strict=True)
                    ]
                    for row in limited.collect()
                ]
                pdf = pd.DataFrame(rows, columns=limited.columns)
                csv_buffer = StringIO()
                pdf.to_csv(csv_buffer, index=False)
                return FunctionExecutionResult(
                    format="CSV", value=csv_buffer.getvalue(), truncated=truncated
                )
        except Exception as e:
            sql_command_msg = (
                f"spark.sql({sql_command.sql_query}" + f", args={sql_command.args})"
                if sql_command.args
                else ")"
            )
            error = f"Failed to execute function with command `{sql_command_msg}`\nError: {e}"
            return FunctionExecutionResult(error=error)

    def _execute_uc_functions_with_local(
        self, function_info: "FunctionInfo", parameters: Dict[str, Any]
    ) -> FunctionExecutionResult:
        if not is_scalar(function_info):
            raise ValueError(
                "Local sandbox execution is only supported for scalar Python functions. "
                "Use 'serverless' execution mode for table functions."
            )
        # The sandbox subprocess has no Unity Catalog securable service, so a body that reads a
        # credential or a secret dies with an opaque signal instead of a usable error.
        if declared := _declared_securables(function_info):
            raise ValueError(
                f"Function {function_info.full_name} declares {declared}, which are not available "
                "in local sandbox execution. Use 'serverless' execution mode to execute it."
            )
        _logger.info("Using local sandbox to execute functions.")

        parameters = _fill_literal_parameter_defaults(function_info, parameters)
        python_def = get_callable_definition(function_info)
        succeeded, result = run_in_sandbox_subprocess(python_def, parameters)
        if not succeeded:
            return FunctionExecutionResult(error=result)
        return FunctionExecutionResult(format="SCALAR", value=result)

    @override
    def delete_function(
        self,
        function_name: str,
        force: Optional[bool] = None,
    ) -> None:
        """
        Delete a function by its full name.

        Args:
            function_name: The full name of the function to delete.
                It should be in the format of "catalog.schema.function_name".
            force: Force deletion even if the function is not empty. This
                parameter is used by underlying databricks workspace client
                when deleting a function. If it is None then the parameter
                is not included in the request. Defaults to None.
        """
        self.client.functions.delete(function_name, force=force)

    @override
    def to_dict(self):
        return {
            # TODO: workspaceClient related config
            "profile": self.profile,
            "warehouse_id": self.warehouse_id,
        }

    @classmethod
    def from_dict(cls, config: Dict[str, Any]):
        accept_keys = ["profile", "warehouse_id"]
        return cls(**{k: v for k, v in config.items() if k in accept_keys})

    @override
    def get_function_source(self, function_name: str) -> str:
        """
        Returns the Python callable definition as a string for an EXTERNAL Python function that
        is stored within Unity Catalog. This function can only parse and extract the full callable
        definition for Python functions and cannot be used on SQL or TABLE functions.

        Args:
            function_name: The name of the function to retrieve the Python callable definition for.

        Returns:
            str: The Python callable definition as a string.
        """

        function_info = self.get_function(function_name)
        if function_info.routine_body.value != "EXTERNAL":
            raise ValueError(
                f"Function {function_name} is not an EXTERNAL Python function and cannot be retrieved."
            )
        return dynamically_construct_python_function(function_info)

    @override
    def get_function_as_callable(
        self, function_name: str, register_function: bool = True, namespace: dict[str, Any] = None
    ) -> Callable[..., Any]:
        """
        Returns the Python callable for an EXTERNAL Python function that is stored within Unity Catalog.
        This function can only parse and extract the full callable definition for Python functions and
        cannot be used on SQL or TABLE functions.

        Args:
            function_name: The name of the function to retrieve the Python callable for.
            register_function: Whether to register the function in the namespace. Defaults to True.
            namespace: The namespace to register the function in. Defaults to None (global)

        Returns:
            Callable[..., Any]: The Python callable for the function.
        """
        source = self.get_function_source(function_name)
        return load_function_from_string(
            func_def_str=source, register_function=register_function, namespace=namespace
        )


def _fill_literal_parameter_defaults(
    function_info: "FunctionInfo", parameters: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Fills omitted parameters with their literal defaults for local execution, which runs only
    the Python body and cannot evaluate a SQL expression default such as current_date().
    """
    arguments = process_function_parameter_defaults(function_info, parameters)
    for param in (function_info.input_params and function_info.input_params.parameters) or []:
        if param.name in parameters or param.parameter_default is None:
            continue
        default = param.parameter_default.strip()
        if not is_literal_default(default, arguments[param.name]):
            raise ValueError(
                f"Parameter '{param.name}' of function {function_info.full_name} was omitted and "
                f"its default `{default}` is not a literal value, so local execution cannot "
                f"evaluate it. Pass a value for '{param.name}' or use 'serverless' execution mode."
            )
    return arguments


def is_scalar(function: "FunctionInfo") -> bool:
    from databricks.sdk.service.catalog import ColumnTypeName

    return function.data_type != ColumnTypeName.TABLE_TYPE


def _shortest_floats(value: Any, data_type: Any) -> Any:
    """
    Returns the value with each FLOAT in it replaced by the double with the shortest text that names
    the same FLOAT. `collect()` widens a FLOAT to a double, so 0.1 comes as 0.10000000149011612.
    """
    import numpy as np
    from pyspark.sql import Row
    from pyspark.sql.types import ArrayType, FloatType, MapType, StructType

    if value is None:
        return None
    if isinstance(data_type, FloatType):
        return float(str(np.float32(value)))
    if isinstance(data_type, ArrayType):
        return [_shortest_floats(v, data_type.elementType) for v in value]
    if isinstance(data_type, MapType) and isinstance(data_type.keyType, FloatType):
        value = {_shortest_floats(k, data_type.keyType): v for k, v in value.items()}
    if isinstance(data_type, MapType):
        return {k: _shortest_floats(v, data_type.valueType) for k, v in value.items()}
    if isinstance(data_type, StructType):
        values = [_shortest_floats(v, f.dataType) for v, f in zip(value, data_type, strict=True)]
        return Row(*data_type.names)(*values)
    return value


def _spark_scalar_result_to_text(value: Any) -> Optional[str]:
    """
    Returns the text of a scalar function result that Spark returned, as the SQL warehouse
    path returns text. ARRAY, MAP, STRUCT and VARIANT values, and BOOLEAN and number values,
    become JSON text, such as `{"name": "Ann"}` or `true`. Other values are returned as their
    text, which is not JSON: None for NULL, a string as it is, ISO 8601 text for DATE and
    TIMESTAMP, base64 text for BINARY, and the text of DECIMAL and INTERVAL values, as in
    `convert_to_json_value`. Inside a composite value those become JSON strings, VARIANT values
    keep Spark's JSON text so that decimals such as 1.10 keep their digits, and NaN and infinite
    floats become the strings "NaN", "Infinity" and "-Infinity", so the text is strict JSON.
    A value of a type that has no JSON form, such as a TIME value, is returned as its str() text,
    and inside a composite value as a JSON string of that text.
    """
    if _is_variant(value):
        return value.toJson()
    value = convert_to_json_value(_spark_value_to_python(value))
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, (dict, list)):
        return _to_json_text(value)
    if isinstance(value, (bool, int, float)):
        return json.dumps(value)
    return str(value)


def _spark_value_to_python(value: Any) -> Any:
    try:
        from pyspark.sql import Row
    except ImportError:
        # Without pyspark no result holds a Row, so nothing is an instance of the empty tuple.
        Row = ()

    if isinstance(value, Row):
        # asDict() keeps only the last value of a duplicate field name, so reject one instead.
        fields = value.__fields__
        if len(fields) != len(set(fields)):
            raise ValueError(f"STRUCT result has duplicate field names: {list(fields)}")
        return {name: _spark_value_to_python(v) for name, v in zip(fields, value, strict=True)}
    if isinstance(value, list):
        return [_spark_value_to_python(v) for v in value]
    if isinstance(value, dict):
        return {
            # A JSON object key must be a string, so a STRUCT map key becomes its JSON text.
            (
                _to_json_text(convert_to_json_value(_spark_value_to_python(k)))
                if isinstance(k, Row)
                else k
            ): _spark_value_to_python(v)
            for k, v in value.items()
        }
    # A VARIANT value is kept, so that _to_json_text writes Spark's own JSON text for it.
    return value


def _to_json_text(value: Any) -> str:
    """
    Returns the strict JSON text of a value that `convert_to_json_value` returned, writing a
    VARIANT value as Spark's JSON text and a NaN or infinite float as a string.
    """
    if _is_variant(value):
        return value.toJson()
    if isinstance(value, dict):
        items = (f"{json.dumps(_json_key(k))}: {_to_json_text(v)}" for k, v in value.items())
        return "{" + ", ".join(items) + "}"
    if isinstance(value, list):
        return "[" + ", ".join(_to_json_text(v) for v in value) + "]"
    if isinstance(value, float) and not math.isfinite(value):
        # Strict JSON has no NaN or Infinity, so they are written as strings.
        return json.dumps(json.dumps(value))
    if not _is_json_primitive(value):
        return json.dumps(str(value))
    return json.dumps(value, allow_nan=False)


def _json_key(key: Any) -> str:
    # The text json.dumps writes for a dict key, such as "1" for 1 and "true" for True.
    if not _is_json_primitive(key):
        return str(key)
    return next(iter(json.loads(json.dumps({key: None}))))


def _is_json_primitive(value: Any) -> bool:
    return value is None or isinstance(value, (str, bool, int, float))


def _is_variant(value: Any) -> bool:
    # A VARIANT value is a pyspark VariantVal, which pyspark versions before 4.0 don't have.
    return type(value).__name__ == "VariantVal"


def job_pending(state: "StatementState") -> bool:
    from databricks.sdk.service.sql import StatementState

    return state in (StatementState.PENDING, StatementState.RUNNING)


@dataclass
class SparkSqlCommand:
    sql_query: str
    args: dict[str, Any]


def get_execute_function_sql_command(
    function: "FunctionInfo", parameters: Dict[str, Any]
) -> SparkSqlCommand:
    from databricks.sdk.service.catalog import ColumnTypeName

    sql_query = ""
    if is_scalar(function):
        sql_query += f"SELECT `{function.catalog_name}`.`{function.schema_name}`.`{function.name}`("
    else:
        sql_query += (
            f"SELECT * FROM `{function.catalog_name}`.`{function.schema_name}`.`{function.name}`("
        )

    params_dict: dict[str, Any] = {}
    if parameters and function.input_params and function.input_params.parameters:
        args: List[str] = []
        use_named_args = False

        for param_info in function.input_params.parameters:
            if param_info.name not in parameters:
                use_named_args = True
            else:
                arg_clause = ""
                if use_named_args:
                    arg_clause += f"{param_info.name} => "
                param_value = parameters[param_info.name]
                if param_value is None:
                    # The branches below format a value by its type and have no form for None.
                    arg_clause += "NULL"
                elif param_info.type_name in (
                    ColumnTypeName.ARRAY,
                    ColumnTypeName.MAP,
                    ColumnTypeName.STRUCT,
                ):
                    json_value_str = json.dumps(encode_nested_bytes(param_value))
                    arg_clause += f"from_json('{json_value_str}', '{param_info.type_text}')"
                elif param_info.type_name == ColumnTypeName.VARIANT:
                    json_value_str = json.dumps(param_value)
                    arg_clause += f"parse_json('{json_value_str}')"
                elif param_info.type_name == ColumnTypeName.BINARY:
                    if isinstance(param_value, bytes):
                        param_value = base64.b64encode(param_value).decode("utf-8")
                    # Use ubbase64 to restore binary values.
                    arg_clause += f"unbase64('{param_value}')"
                elif is_time_type(param_info.type_name.value):
                    date_str = (
                        param_value if isinstance(param_value, str) else param_value.isoformat()
                    )
                    arg_clause += f"'{date_str}'"
                elif param_info.type_name == ColumnTypeName.INTERVAL:
                    interval_str = (
                        convert_timedelta_to_interval_str(param_value)
                        if not isinstance(param_value, str)
                        else param_value
                    )
                    arg_clause += interval_str
                elif param_info.type_name == ColumnTypeName.DECIMAL and isinstance(
                    param_value, Decimal
                ):
                    # Bind the exact digits as text. A bound Decimal gets a literal type inferred
                    # from its digits, which can exceed precision 38 before the cast to the
                    # parameter's type.
                    arg_clause += f"CAST(:{param_info.name} AS {param_info.type_text})"
                    params_dict[param_info.name] = format(param_value, "f")
                else:
                    arg_clause += f":{param_info.name}"
                    params_dict[param_info.name] = param_value
                args.append(arg_clause)
        sql_query += ",".join(args)
    sql_query += ")"
    return SparkSqlCommand(sql_query=sql_query, args=params_dict)


@dataclass
class ParameterizedStatement:
    statement: str
    parameters: List["StatementParameterListItem"]


def _unused_param_name(name: str, taken: Set[str]) -> str:
    """
    Returns `name` if it is not in `taken`, otherwise the first of `name_1`, `name_2`, ...
    that is not. Adds the returned name to `taken`.
    """
    candidate, n = name, 0
    while candidate in taken:
        n += 1
        candidate = f"{name}_{n}"
    taken.add(candidate)
    return candidate


def get_execute_function_sql_stmt(
    function: "FunctionInfo", parameters: Dict[str, Any]
) -> ParameterizedStatement:
    from databricks.sdk.service.catalog import ColumnTypeName
    from databricks.sdk.service.sql import StatementParameterListItem

    parts: List[str] = []
    output_params: List[StatementParameterListItem] = []
    param_infos = (function.input_params and function.input_params.parameters) or []
    # Reserve every declared name, even one the caller omits, so generated names do not
    # depend on which arguments a call passes.
    taken_names = {p.name for p in param_infos}
    if is_scalar(function):
        function_name_marker = _unused_param_name("function_name", taken_names)
        parts.append(f"SELECT IDENTIFIER(:{function_name_marker})(")
        output_params.append(
            StatementParameterListItem(name=function_name_marker, value=function.full_name)
        )
    else:
        parts.append(f"SELECT * FROM {function.full_name}(")

    if parameters and param_infos:
        args: List[str] = []
        use_named_args = False
        for param_info in param_infos:
            if param_info.name not in parameters:
                use_named_args = True
            else:
                arg_clause = ""
                if use_named_args:
                    arg_clause += f"{param_info.name} => "
                param_value = parameters[param_info.name]
                if param_value is None:
                    # The branches below format a value by its type and have no form for None.
                    arg_clause += "NULL"
                elif param_info.type_name in (
                    ColumnTypeName.ARRAY,
                    ColumnTypeName.MAP,
                    ColumnTypeName.STRUCT,
                ):
                    json_value_str = json.dumps(encode_nested_bytes(param_value))
                    type_marker = _unused_param_name(f"{param_info.name}_type", taken_names)
                    arg_clause += f"from_json(:{param_info.name}, :{type_marker})"
                    output_params.append(
                        StatementParameterListItem(name=param_info.name, value=json_value_str)
                    )
                    output_params.append(
                        StatementParameterListItem(name=type_marker, value=param_info.type_text)
                    )
                elif param_info.type_name == ColumnTypeName.BINARY:
                    if isinstance(param_value, bytes):
                        param_value = base64.b64encode(param_value).decode("utf-8")
                    arg_clause += f"unbase64(:{param_info.name})"
                    output_params.append(
                        StatementParameterListItem(name=param_info.name, value=param_value)
                    )
                elif is_time_type(param_info.type_name.value):
                    date_str = (
                        param_value if isinstance(param_value, str) else param_value.isoformat()
                    )
                    arg_clause += f":{param_info.name}"
                    output_params.append(
                        StatementParameterListItem(
                            name=param_info.name, value=date_str, type=param_info.type_text
                        )
                    )
                elif param_info.type_name == ColumnTypeName.INTERVAL:
                    arg_clause += f":{param_info.name}"
                    output_params.append(
                        StatementParameterListItem(
                            name=param_info.name,
                            value=convert_timedelta_to_interval_str(param_value)
                            if not isinstance(param_value, str)
                            else param_value,
                            type=param_info.type_text,
                        )
                    )
                else:
                    if param_info.type_name == ColumnTypeName.DECIMAL and isinstance(
                        param_value, Decimal
                    ):
                        param_value = format(param_value, "f")
                    arg_clause += f":{param_info.name}"
                    output_params.append(
                        StatementParameterListItem(
                            name=param_info.name, value=param_value, type=param_info.type_text
                        )
                    )
                args.append(arg_clause)
        parts.append(",".join(args))
    parts.append(")")
    statement = "".join(parts)
    return ParameterizedStatement(statement=statement, parameters=output_params)
