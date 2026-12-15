import asyncio
import atexit
import base64
import concurrent.futures
import datetime
import decimal
import json
import logging
import math
import os
import re
import threading
from enum import Enum
from functools import partial, wraps
from typing import Any, Callable, Dict, List, Optional, Union

import nest_asyncio
from typing_extensions import override

from unitycatalog.ai.core.base import BaseFunctionClient, FunctionExecutionResult
from unitycatalog.ai.core.executor.common import SANDBOX_UNSUPPORTED_MESSAGE
from unitycatalog.ai.core.executor.local import (
    NO_OUTPUT_MESSAGE,
    is_sandbox_supported,
    run_in_sandbox,
    run_in_sandbox_async,
)
from unitycatalog.ai.core.paged_list import PagedList
from unitycatalog.ai.core.utils.callable_utils import (
    dynamically_construct_python_function,
    get_callable_definition,
)
from unitycatalog.ai.core.utils.callable_utils_oss import (
    generate_function_info,
    generate_wrapped_function_info,
)
from unitycatalog.ai.core.utils.execution_utils import ExecutionMode, load_function_from_string
from unitycatalog.ai.core.utils.function_processing_utils import (
    is_null_default,
    process_function_parameter_defaults,
)
from unitycatalog.ai.core.utils.type_utils import (
    column_type_to_python_type,
    is_value_of_column_type,
)
from unitycatalog.ai.core.utils.validation_utils import (
    FullFunctionName,
    parse_iso_datetime,
    validate_function_name_length,
)
from unitycatalog.client import (
    ApiClient,
    CatalogInfo,
    CatalogsApi,
    CreateCatalog,
    CreateFunction,
    CreateFunctionRequest,
    CreateSchema,
    FunctionInfo,
    FunctionParameterInfo,
    FunctionParameterInfos,
    FunctionsApi,
    SchemaInfo,
    SchemasApi,
)
from unitycatalog.client.exceptions import NotFoundException, ServiceException
from unitycatalog.client.rest import RESTClientObject

nest_asyncio.apply()

ALLOWED_DATA_TYPES = {
    "BOOLEAN",
    "BYTE",
    "SHORT",
    "INT",
    "LONG",
    "FLOAT",
    "DOUBLE",
    "DATE",
    "TIMESTAMP",
    "TIMESTAMP_NTZ",
    "STRING",
    "BINARY",
    "DECIMAL",
    "INTERVAL",
    "ARRAY",
    "STRUCT",
    "MAP",
    "CHAR",
    "NULL",
    # below types are not supported in python execution so we excluded them
    # "USER_DEFINED_TYPE",
    # "TABLE_TYPE",
}

SQL_TYPE_TO_PYTHON_TYPE_MAPPING_UC_OSS = {
    "ARRAY": (list, tuple),
    "BINARY": bytes,
    "BOOLEAN": bool,
    # tinyint type
    "BYTE": int,
    "CHAR": str,
    "DATE": datetime.date,
    "DECIMAL": decimal.Decimal,
    "DOUBLE": float,
    "FLOAT": float,
    "INT": int,
    "INTERVAL": datetime.timedelta,
    "LONG": int,
    "MAP": dict,
    "SHORT": int,
    "STRING": str,
    "STRUCT": dict,
    "TIMESTAMP": (datetime.datetime, str),
    "TIMESTAMP_NTZ": (datetime.datetime, str),
}

_logger = logging.getLogger(__name__)

_SESSION_CLOSED = "Session is closed"
_REPLACED_CLOSE_TIMEOUT = 30
_LOOP_PROBE_TIMEOUT = 1
# Guards installing the REST client adapter, so two clients built on one ApiClient don't race.
_INSTALL_LOCK = threading.Lock()
_OTHER_PROCESS = (
    "The ApiClient was set up in another process. Create a new ApiClient in the child process."
)


def _running_loop() -> Optional[asyncio.AbstractEventLoop]:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


async def _loop_responds(loop: asyncio.AbstractEventLoop) -> bool:
    probe = asyncio.run_coroutine_threadsafe(asyncio.sleep(0), loop)
    try:
        await asyncio.wait_for(asyncio.wrap_future(probe), _LOOP_PROBE_TIMEOUT)
        return True
    except asyncio.TimeoutError:
        probe.cancel()
        return False


def _run_on_new_thread(function: Callable[[], Any]) -> concurrent.futures.Future:
    """
    Runs `function` on a thread of its own rather than on an executor, whose workers may all be
    busy.
    """
    future = concurrent.futures.Future()
    # A running future can't be cancelled, so cancelling a caller that waits for it doesn't make
    # the result below fail to set.
    future.set_running_or_notify_cancel()

    def run():
        try:
            future.set_result(function())
        except BaseException as e:
            future.set_exception(e)

    threading.Thread(target=run, name="unitycatalog-client-close", daemon=True).start()
    return future


def syncify_method(sync_method):
    @wraps(sync_method)
    def wrapper(self, *args, **kwargs):
        async_method_name = f"{sync_method.__name__}_async"
        async_method = getattr(self, async_method_name)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # NB: For standard pythons script execution environments, a new asyncio event loop
            # can be created to handle the async call via a synchronous wrapper.
            # This cannot run in environments that already have a running asyncio event loop
            # such as Jupyter/Ipython/Idle kernels since multiple event loops cannot run in the
            # same thread.
            return asyncio.run(async_method(*args, **kwargs))
        else:
            # NB: Jupyter kernels use a persistent asyncio loop to handle the active REPL
            # context for which we can access the running loop to handle our future.
            return loop.run_until_complete(async_method(*args, **kwargs))

    return wrapper


class _SingleLoopRESTClient:
    """
    Takes the place of an ApiClient's REST client and sends every request from one event loop,
    which it runs on a daemon thread, so the ApiClient works from any thread or event loop.

    An aiohttp session only works on the event loop it is created on, so sharing the ApiClient's
    own session fails with "Timeout context manager should be used inside a task" anywhere else.
    Requests are sent with a new REST client of the same class, built from the configuration on
    the owned loop, and response bodies are read there before the response is returned. The
    thread starts with the first request, so a client that never sends one has no thread until it
    is closed. A forked child can't use the client, since the thread that runs the loop doesn't
    exist there.
    """

    def __init__(self, api_client: ApiClient):
        self._configuration = api_client.configuration
        self._replaced_rest_client = api_client.rest_client
        # The loop the original session was created on, when the ApiClient was built on a running
        # loop.
        self._replaced_loop = _running_loop()
        self._rest_client = None
        self._pid = os.getpid()
        self._lock = threading.Lock()
        self._closed = False
        self._teardown_done = threading.Event()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None

    async def request(self, *args, **kwargs):
        if os.getpid() != self._pid:
            raise RuntimeError(_OTHER_PROCESS)
        with self._lock:
            if self._closed:
                raise RuntimeError(_SESSION_CLOSED)
            loop = self._started_loop()
            future = asyncio.run_coroutine_threadsafe(self._request(*args, **kwargs), loop)
        return await asyncio.wrap_future(future)

    async def close(self):
        """
        Runs `shutdown` on a thread of its own, not on the caller's default executor, whose workers
        may all be blocked in requests that only `shutdown` can cancel.
        """
        await asyncio.wrap_future(_run_on_new_thread(self.shutdown))

    def shutdown(self):
        """
        Cancels the requests still running, closes the replaced and the owned sessions, and stops
        the owned event loop and its thread, even if closing a session fails. The lock is held only
        to mark the client closed, so requests on other threads and loops don't wait for the close.
        A second call waits until the first one has finished. If the thread can't be started, the
        client stays open. Does nothing in a forked child, which shares the sessions' connections
        with its parent.
        """
        if os.getpid() != self._pid:
            return
        if threading.current_thread() is self._thread:
            raise RuntimeError("A client can't be closed from a request on its own loop thread.")
        with self._lock:
            first = not self._closed
            if first:
                loop = self._started_loop()
                self._closed = True
        if not first:
            self._teardown_done.wait()
            return
        close_replaced = True
        if self._replaced_loop is not None and _running_loop() is self._replaced_loop:
            self._close_replaced_on_running_loop()
            close_replaced = False
        try:
            asyncio.run_coroutine_threadsafe(self._close(close_replaced), loop).result()
        finally:
            loop.call_soon_threadsafe(loop.stop)
            self._thread.join()
            loop.close()
            self._teardown_done.set()

    def _close_replaced_on_running_loop(self):
        """
        Closes the original session on the loop it belongs to, when shutdown is called from that
        loop. The loop is blocked in this call, so the close runs re-entrantly, as syncify_method
        does for the sync wrappers. A failure is logged, and so is a loop that can't run it.
        """
        try:
            self._replaced_loop.run_until_complete(self._replaced_rest_client.close())
        except Exception as e:
            _logger.error(f"Error while closing the ApiClient's original session: {e}")

    def _started_loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is None:
            loop = asyncio.new_event_loop()
            thread = threading.Thread(
                target=loop.run_forever, name="unitycatalog-client", daemon=True
            )
            try:
                thread.start()
            except BaseException:
                loop.close()
                raise
            self._loop, self._thread = loop, thread
        return self._loop

    async def _request(self, *args, **kwargs):
        try:
            if self._rest_client is None:
                self._rest_client = type(self._replaced_rest_client)(self._configuration)
            response = await self._rest_client.request(*args, **kwargs)
            await response.read()
            return response
        except asyncio.CancelledError:
            if self._closed:
                raise RuntimeError(_SESSION_CLOSED) from None
            raise

    async def _close(self, close_replaced: bool):
        requests = asyncio.all_tasks() - {asyncio.current_task()}
        for request in requests:
            request.cancel()
        await asyncio.gather(*requests, return_exceptions=True)
        try:
            if close_replaced:
                await self._close_replaced()
        finally:
            try:
                if self._rest_client is not None:
                    await self._rest_client.close()
            finally:
                await self._loop.shutdown_default_executor()

    async def _close_replaced(self):
        """
        Closes the original session on the loop it was created on, when that loop is running,
        because its connections can't be closed from another loop. A loop that is stopped is
        closed here instead. A busy loop that doesn't respond in time leaves the session open, and
        that is logged. A failure is logged too, so the close is never dropped silently.
        """
        replaced = self._replaced_rest_client
        owner = self._replaced_loop
        # A custom REST client may own other loop-bound resources.
        if (
            (type(replaced) is RESTClientObject and replaced.pool_manager is None)
            or owner is None
            or not owner.is_running()
        ):
            await replaced.close()
            return
        if not await _loop_responds(owner):
            _logger.error(
                "The ApiClient's original session was left open, because the event loop it was "
                "created on is busy, so it can't be closed on that loop."
            )
            return
        future = asyncio.run_coroutine_threadsafe(replaced.close(), owner)
        try:
            await asyncio.wait_for(asyncio.wrap_future(future), _REPLACED_CLOSE_TIMEOUT)
        except asyncio.TimeoutError as e:
            raise RuntimeError(
                "The ApiClient's original session did not close within "
                f"{_REPLACED_CLOSE_TIMEOUT} seconds."
            ) from e


class UnitycatalogClient:
    def __init__(self, api_client: ApiClient):
        with _INSTALL_LOCK:
            if not isinstance(api_client.rest_client, _SingleLoopRESTClient):
                api_client.rest_client = _SingleLoopRESTClient(api_client)
            self._rest_client = api_client.rest_client
        self.api_client = api_client
        self.functions_client = FunctionsApi(api_client=api_client)
        self.catalogs_client = CatalogsApi(api_client=api_client)
        self.schemas_client = SchemasApi(api_client=api_client)

        # Clean up the ApiClient instance for aiohttp to ensure that we're not leaking resources
        # and preventing Python's GC operation as well as to ensure that multiple instances of
        # this client are not present within a thread (eliminate a potential memory leak).
        atexit.register(self.close)

    async def close_async(self):
        """
        Asynchronously close the underlying ApiClient: cancel the requests still running, close
        its connections and stop the background thread that sends requests. A second call waits
        for the first one to finish, and later calls through this client or its ApiClient raise
        `RuntimeError("Session is closed")`. Clients built on the same ApiClient share its
        connections, so closing one closes them for all. If closing fails, the error is logged and
        the client stays closed. Only a background thread that can't be started leaves the client
        open, so that a later call can close it. Does nothing in a forked child process.
        """
        try:
            await self.api_client.close()
            _logger.info("ApiClient successfully closed.")
        except Exception as e:
            _logger.error(f"Error while closing ApiClient: {e}")

    def close(self):
        """
        Synchronously close the underlying ApiClient. See `close_async` for what this does. Blocks
        until the background thread has stopped.
        """
        try:
            self._rest_client.shutdown()
            _logger.info("ApiClient successfully closed.")
        except Exception as e:
            _logger.error(f"Error while closing ApiClient: {e}")

    def __enter__(self):
        """Enter the context manager."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit the context manager and close the ApiClient."""
        self.close()

    async def create_catalog_async(
        self,
        name: str,
        comment: Optional[str] = None,
        properties: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> CatalogInfo:
        """
        Create a catalog in Unity Catalog asynchronously.

        Args:
            name: The name of the catalog to create.
            comment: An optional comment (description) for the catalog.
            properties: Optional dictionary of properties for the catalog. Property options are validated
                through the REST interface and can be discovered via the Unity Catalog Server API documentation.
            **kwargs: Additional keyword arguments for the creation call (defined as overridable private methods)
                the optional values (i.e., _request_timeout, _headers, _host_index) can be found in the
                Unity Catalog Server API documentation. These parameters are in an experimental state and are
                subject to change.

        Returns:
            The created CatalogInfo object.

        Raises:
            ValueError: If the catalog already exists.
        """

        catalog = None
        try:
            catalog = await self._get_catalog(name)
        except NotFoundException:
            pass

        if catalog:
            _logger.info(f"The catalog '{name}' already exists.")
            return catalog

        catalog_create_request = CreateCatalog(
            name=name,
            comment=comment,
            properties=properties,
        )

        return await self.catalogs_client.create_catalog(
            create_catalog=catalog_create_request, **kwargs
        )

    @syncify_method
    def create_catalog(
        self,
        name: str,
        comment: Optional[str] = None,
        properties: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> CatalogInfo:
        """
        Create a catalog in Unity Catalog.

        This is a synchronous version of `create_catalog_async`.

        Args:
            name: The name of the catalog to create.
            comment: An optional comment (description) for the catalog.
            properties: Optional dictionary of properties for the catalog. Property options are validated
                through the REST interface and can be discovered via the Unity Catalog Server API documentation.
            **kwargs: Additional keyword arguments for the creation call (defined as overridable private methods)
                the optional values (i.e., _request_timeout, _headers, _host_index) can be found in the
                Unity Catalog Server API documentation. These parameters are in an experimental state and are
                subject to change.

        Returns:
            The created CatalogInfo object.
        """

        pass

    async def create_schema_async(
        self,
        name: str,
        catalog_name: str,
        comment: Optional[str] = None,
        properties: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SchemaInfo:
        """
        Create a schema within a catalog in Unity Catalog asynchronously.

        Args:
            name: The name of the schema to create.
            catalog_name: The name of the catalog where the schema will be created.
            comment: An optional comment (description) for the schema.
            properties: Optional dictionary of properties for the schema. Property options are validated
                through the REST interface and can be discovered through the Unity Catalog Server API
                documentation.
            **kwargs: Additional keyword arguments for the creation call (defined as overridable private methods)
                the optional values (i.e., _request_timeout, _headers, _host_index) can be found in the
                Unity Catalog Server API documentation. These parameters are in an experimental state and are
                subject to change.

        Returns:
            The created SchemaInfo object.

        Raises:
            ValueError: If the specified catalog does not exist.
        """

        try:
            await self._get_catalog(catalog_name)
        except NotFoundException as e:
            raise ValueError(
                f"The Catalog that you specified: '{catalog_name}' does not exist on this server."
            ) from e

        schema = None
        try:
            schema = await self._get_schema(name=name, catalog_name=catalog_name)
        except NotFoundException:
            pass

        if schema:
            _logger.info(
                f"The schema '{name}' already exists in the catalog '{catalog_name}'",
            )
            return schema

        schema_create_request = CreateSchema(
            name=name,
            catalog_name=catalog_name,
            comment=comment,
            properties=properties,
        )

        return await self.schemas_client.create_schema(
            create_schema=schema_create_request, **kwargs
        )

    @syncify_method
    def create_schema(
        self,
        name: str,
        catalog_name: str,
        comment: Optional[str] = None,
        properties: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SchemaInfo:
        """
        Create a schema within a catalog in Unity Catalog.

        This is a synchronous version of `create_schema_async`.

        Args:
            name: The name of the schema to create.
            catalog_name: The name of the catalog where the schema will be created.
            comment: An optional comment (description) for the schema.
            properties: Optional dictionary of properties for the schema. Property options are validated
                through the REST interface and can be discovered through the Unity Catalog Server API
                documentation.
            **kwargs: Additional keyword arguments for the creation call (defined as overridable private methods)
                the optional values (i.e., _request_timeout, _headers, _host_index) can be found in the
                Unity Catalog Server API documentation. These parameters are in an experimental state and are
                subject to change.

        Returns:
            The created SchemaInfo object.
        """

        pass

    async def _get_schema(self, name: str, catalog_name: str) -> SchemaInfo:
        """ """
        return await self.schemas_client.get_schema(full_name=f"{catalog_name}.{name}")

    async def _get_catalog(self, name: str) -> CatalogInfo:
        """ """
        return await self.catalogs_client.get_catalog(name=name)


class UnitycatalogFunctionClient(BaseFunctionClient):
    """
    Unity Catalog function client for managing and executing functions in Unity Catalog OSS.
    """

    def __init__(
        self, api_client: ApiClient, execution_mode: str = "sandbox", **kwargs: Any
    ) -> None:
        """
        Initialize the UnitycatalogFunctionClient.

        Args:
            api_client: An instance of unitycatalog.client.ApiClient that has been constructed with the desired Configuration.
                Its requests are sent from an event loop that the client runs on a background thread
                until the client is closed, so the client can be used from any thread or event loop.
            execution_mode: Set the function execution mode of the client. Options are:
                - "local": Execute functions directly in the local Python main process. This mode is not recommended for
                    production use as it may lead to unwanted side effects, potential security issues,
                    and has no protection against excessive resource usage.
                - "sandbox": (Default) Execute functions in a sandboxed subprocess using multiprocessing. This mode is preferred
                    for production use as it provides a controlled environment for function execution. Note that there
                    are restrictions on core library use in Python as well as a block on interfacing with the local filesystem
                    via standard Python APIs. If your functions require access to the local filesystem, consider using the
                    "local" execution mode.
            **kwargs: Additional keyword arguments.
        """

        if not isinstance(api_client, ApiClient):
            raise ValueError(
                "The 'api_client' must be an instance of unitycatalog.client.ApiClient"
            )

        self.uc = UnitycatalogClient(api_client)
        self.execution_mode = ExecutionMode.validate(execution_mode)
        if self.execution_mode == ExecutionMode.SANDBOX and not is_sandbox_supported():
            # Function calls still fail with SANDBOX_UNSUPPORTED_MESSAGE as their error, which in
            # toolkit setups only reaches the LLM, so also tell the developer at construction.
            _logger.warning(SANDBOX_UNSUPPORTED_MESSAGE)
        self.func_cache = {}
        super().__init__()

        # Clean up the ApiClient instance for aiohttp to ensure that we're not leaking resources
        # and preventing Python's GC operation as well as to ensure that multiple instances of
        # this client are not present within a thread (eliminate a potential memory leak).
        atexit.register(self.close)

    async def close_async(self):
        """Asynchronously close the underlying ApiClient. See `UnitycatalogClient.close_async`."""
        await self.uc.close_async()

    def close(self):
        """Synchronously close the underlying ApiClient. See `UnitycatalogClient.close_async`."""
        self.uc.close()

    def __enter__(self):
        """Enter the context manager."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit the context manager and close the ApiClient."""
        self.close()

    async def create_function_async(
        self,
        *,
        function_name: str,
        routine_definition: str,
        data_type: str,
        full_data_type: str,
        comment: str,
        parameters: Optional[List[Union[FunctionParameterInfo, Dict[str, str]]]] = None,
        properties: Optional[str] = "null",
        timeout: Optional[float] = None,
        replace: bool = False,
    ) -> FunctionInfo:
        """
        Create a function in Unity Catalog asynchronously.

        Args:
            function_name: The full function name in the format <catalog_name>.<schema_name>.<function_name>.
            routine_definition: The function definition.
            data_type: The return data type. Allowed values are:
                "BOOLEAN", "BYTE", "SHORT", "INT", "LONG", "FLOAT", "DOUBLE", "DATE", "TIMESTAMP",
                "TIMESTAMP_NTZ", "STRING", "BINARY", "DECIMAL", "INTERVAL", "ARRAY", "STRUCT",
                "MAP", "CHAR"
            full_data_type: The full return data type, including inner types for collections, i.e.:
                "ARRAY<STRING>". If the return data type is a scalar, this is the same as the 'data_type'
                field.
            comment: The description of the function.
            parameters: The input parameters.
            properties: JSON-serialized key-value pair map encoded as a string.
            timeout: The timeout in seconds.
            replace: Whether to replace the function if it already exists. Defaults to False.

        Returns:
            The created FunctionInfo object.
        """

        validate_function_name_length(function_name=function_name)

        function_name = FullFunctionName.validate_full_function_name(function_name)
        parameters = [validate_input_parameter(param) for param in parameters]
        if data_type not in ALLOWED_DATA_TYPES:
            raise ValueError(
                f"Invalid data_type {data_type}, allowed values are {ALLOWED_DATA_TYPES}."
            )

        try:
            if await self.get_function_async(str(function_name), timeout=timeout):
                if replace:
                    _logger.info(f"Function {function_name} already exists, replacing it.")
                    await self.delete_function_async(str(function_name), timeout=timeout)
                else:
                    raise ValueError(
                        f"Function {function_name} already exists. Set replace=True to overwrite it."
                    )
        except ServiceException:
            pass

        function_info = CreateFunction(
            catalog_name=function_name.catalog,
            schema_name=function_name.schema,
            name=function_name.function,
            specific_name=function_name.function,
            input_params=FunctionParameterInfos(parameters=parameters),
            data_type=data_type,
            full_data_type=full_data_type,
            routine_body="EXTERNAL",
            routine_definition=routine_definition,
            security_type="DEFINER",
            parameter_style="S",
            external_language="PYTHON",
            sql_data_access="NO_SQL",
            is_deterministic=True,
            is_null_call=False,
            properties=properties,
            comment=comment,
        )
        function_request = CreateFunctionRequest(function_info=function_info)
        function_metadata = await self.uc.functions_client.create_function(
            function_request, _request_timeout=timeout
        )
        if replace:
            self.func_cache.pop(function_metadata.full_name, None)
        return function_metadata

    @override
    @syncify_method
    def create_function(
        self,
        *,
        function_name: str,
        routine_definition: str,
        data_type: str,
        full_data_type: str,
        comment: str,
        parameters: Optional[List[Union[FunctionParameterInfo, Dict[str, str]]]] = None,
        properties: Optional[str] = "null",
        timeout: Optional[float] = None,
        replace: bool = False,
    ) -> FunctionInfo:
        """
        Create a function in Unity Catalog.

        This is a synchronous version of `create_function_async`.

        Args:
            function_name: The full function name in the format <catalog_name>.<schema_name>.<function_name>.
            routine_definition: The function definition.
            data_type: The return data type. Allowed values are:
                "BOOLEAN", "BYTE", "SHORT", "INT", "LONG", "FLOAT", "DOUBLE", "DATE", "TIMESTAMP",
                "TIMESTAMP_NTZ", "STRING", "BINARY", "DECIMAL", "INTERVAL", "ARRAY", "STRUCT",
                "MAP", "CHAR"
            full_data_type: The full return data type, including inner types for collections, i.e.:
                "ARRAY<STRING>". If the return data type is a scalar, this is the same as the 'data_type'
                field.
            comment: The description of the function.
            parameters: The input parameters.
            properties: JSON-serialized key-value pair map encoded as a string.
            timeout: The timeout in seconds.
            replace: Whether to replace the function if it already exists. Defaults to False.

        Returns:
            The created FunctionInfo object.
        """

        pass

    async def create_python_function_async(
        self,
        *,
        func: Callable[..., Any],
        catalog: str,
        schema: str,
        replace: bool = False,
        properties: Optional[str] = "null",
        timeout: Optional[float] = None,
    ) -> FunctionInfo:
        """
        Create a Python function in Unity Catalog asynchronously.

        Args:
            func: The Python function to create in Unity Catalog.
            catalog: The catalog name.
            schema: The schema name.
            replace: Whether to replace the function if it already exists. Defaults to False.
            properties: JSON-serialized key-value pair map encoded as a string. Currently serves
                as a reserved field for future functionality. Required in the client API, but defaulted
                to "null" in this API.
            timeout: The timeout in seconds.

        Returns:
            The created FunctionInfo object.

        Raises:
            ValueError: If `func` is not a valid function to register, for example if it is defined
                with `async def`.
        """

        if not callable(func):
            raise ValueError("The provided function is not callable.")

        callable_info = generate_function_info(func=func)

        function_name = f"{catalog}.{schema}.{callable_info.callable_name}"

        return await self.create_function_async(
            function_name=function_name,
            routine_definition=callable_info.routine_definition,
            data_type=callable_info.data_type,
            full_data_type=callable_info.full_data_type,
            comment=callable_info.comment,
            parameters=callable_info.parameters,
            properties=properties,
            timeout=timeout,
            replace=replace,
        )

    @override
    @syncify_method
    def create_python_function(
        self,
        *,
        func: Callable[..., Any],
        catalog: str,
        schema: str,
        replace: bool = False,
        properties: Optional[str] = "null",
        timeout: Optional[float] = None,
    ) -> FunctionInfo:
        """
        Create a Python function in Unity Catalog.

        This is a synchronous version of `create_python_function_async`.

        Args:
            func: The Python function to create in Unity Catalog.
            catalog: The catalog name.
            schema: The schema name.
            replace: Whether to replace the function if it already exists. Defaults to False.
            properties: JSON-serialized key-value pair map encoded as a string.
            timeout: The timeout in seconds.

        Returns:
            The created FunctionInfo object.

        Raises:
            ValueError: If `func` is not a valid function to register, for example if it is defined
                with `async def`.
        """

        pass

    async def create_wrapped_function_async(
        self,
        *,
        primary_func: Callable[..., Any],
        functions: list[Callable[..., Any]],
        catalog: str,
        schema: str,
        replace: bool = False,
        properties: Optional[str] = "null",
        timeout: Optional[float] = None,
    ) -> FunctionInfo:
        """
        Create a wrapped function in Unity Catalog asynchronously. The primary
        function is the interface function that will be called by the user. The wrapped
        function that are supplied via the functions argument will be in-lined into the
        primary function's definition, above its body contents.

        Args:
            primary_func: The primary function to create in Unity Catalog.
            functions: List of wrapped functions to be in-lined into the primary function.
            catalog: The catalog name.
            schema: The schema name.
            replace: Whether to replace the function if it already exists. Defaults to False.
            properties: JSON-serialized key-value pair map encoded as a string. Currently serves
                as a reserved field for future functionality. Required in the client API, but defaulted
                to "null" in this API.
            timeout: The timeout in seconds.

        Returns:
            The created FunctionInfo object.

        Raises:
            ValueError: If `primary_func` or `functions` are not valid to register, for example if
                `primary_func` is defined with `async def`.
        """

        if not callable(primary_func):
            raise ValueError("The provided primary function is not callable.")

        callable_info = generate_wrapped_function_info(
            primary_func=primary_func, functions=functions
        )

        function_name = f"{catalog}.{schema}.{callable_info.callable_name}"

        return await self.create_function_async(
            function_name=function_name,
            routine_definition=callable_info.routine_definition,
            data_type=callable_info.data_type,
            full_data_type=callable_info.full_data_type,
            comment=callable_info.comment,
            parameters=callable_info.parameters,
            properties=properties,
            timeout=timeout,
            replace=replace,
        )

    @override
    @syncify_method
    def create_wrapped_function(
        self,
        *,
        primary_func: Callable[..., Any],
        functions: list[Callable[..., Any]],
        catalog: str,
        schema: str,
        replace: bool = False,
        properties: Optional[str] = "null",
        timeout: Optional[float] = None,
    ) -> FunctionInfo:
        """
        Create a wrapped function in Unity Catalog. The primary
        function is the interface function that will be called by the user. The wrapped
        functions that are supplied via the `functions` argument will be in-lined into the
        primary function's definition, above its body contents.

        For example:

        def a(x: int) -> int:
            return x + 1

        def b(y: int) -> int:
            return y + 2

        def wrapper(x: int, y:int) -> int:
            '''
            This is a wrapper function that calls the wrapped functions a and b.
            Args:
                x: The first argument.
                y: The second argument.
            Returns:
                The result of the wrapped functions.
            '''
            return a(x) + b(y)

        client.create_wrapped_function(
            primary_func=wrapper,
            functions=[a, b],
            catalog="my_catalog",
            schema="my_schema"
        )

        Args:
            primary_func: The primary function to create in Unity Catalog.
            functions: List of wrapped functions to be in-lined into the primary function.
            catalog: The catalog name.
            schema: The schema name.
            replace: Whether to replace the function if it already exists. Defaults to False.
            properties: JSON-serialized key-value pair map encoded as a string.
            timeout: The timeout in seconds.

        Returns:
            The created FunctionInfo object.

        Raises:
            ValueError: If `primary_func` or `functions` are not valid to register, for example if
                `primary_func` is defined with `async def`.
        """

        pass

    async def get_function_async(
        self, function_name: str, timeout: Optional[float] = None, **kwargs: Any
    ) -> Optional[FunctionInfo]:
        """
        Retrieve a function by its full name asynchronously.

        Args:
            function_name: The full name of the function to retrieve.
                It should be in the format of "catalog.schema.function_name".
            timeout: The timeout in seconds.

        Returns:
            The FunctionInfo object representing the function.
        """

        try:
            return await self.uc.functions_client.get_function(
                function_name, _request_timeout=timeout
            )
        except NotFoundException as e:
            _logger.warning(
                f"Failed to retrieve function {function_name} from Unity Catalog, the function may not exist. "
                f"Exception: {e}"
            )

    @override
    @syncify_method
    def get_function(self, function_name: str, timeout: Optional[float] = None) -> FunctionInfo:
        """
        Retrieve a function by its full name.

        This is a synchronous version of `get_function_async`.

        Args:
            function_name: The full name of the function to retrieve.
                It should be in the format of "catalog.schema.function_name".
            timeout: The timeout in seconds.

        Returns:
            The FunctionInfo object representing the function.
        """

        pass

    async def list_functions_async(
        self,
        catalog: str,
        schema: str,
        max_results: Optional[int] = None,
        page_token: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> PagedList[FunctionInfo]:
        """
        List functions in a given catalog and schema asynchronously.

        Args:
            catalog: The catalog name.
            schema: The schema name.
            max_results: The maximum number of results to return.
            page_token: The token for pagination.
            timeout: The timeout in seconds.

        Returns:
            A PagedList of FunctionInfo objects.
        """
        resp = await self.uc.functions_client.list_functions(
            catalog_name=catalog,
            schema_name=schema,
            max_results=max_results,
            page_token=page_token,
            _request_timeout=timeout,
        )

        return PagedList(resp.functions, resp.next_page_token)

    @override
    @syncify_method
    def list_functions(
        self,
        catalog: str,
        schema: str,
        max_results: Optional[int] = None,
        page_token: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> PagedList[FunctionInfo]:
        """
        List functions in a given catalog and schema.

        This is a synchronous version of `list_functions_async`.

        Args:
            catalog: The catalog name.
            schema: The schema name.
            max_results: The maximum number of results to return.
            page_token: The token for pagination.
            timeout: The timeout in seconds.

        Returns:
            A PagedList of FunctionInfo objects.
        """
        pass

    @override
    def _validate_param_type(self, value: Any, param_info: FunctionParameterInfo) -> None:
        if value is None and is_null_default(param_info.parameter_default):
            return

        value_python_type = column_type_to_python_type(
            param_info.type_name, mapping=SQL_TYPE_TO_PYTHON_TYPE_MAPPING_UC_OSS
        )
        if not is_value_of_column_type(value, param_info.type_name, value_python_type):
            raise ValueError(
                f"Parameter {param_info.name} should be of type {param_info.type_name} "
                f"(corresponding python type {value_python_type}), but got {type(value)}"
            )
        validate_param(value, param_info.type_name, param_info.type_text)

    @override
    def _prepare_parameters(
        self, function_info: FunctionInfo, parameters: dict[str, Any]
    ) -> dict[str, Any]:
        """
        Applies parameter defaults, then converts every argument from its JSON form with
        `convert_json_argument`, so the function gets the same type whether the caller passed
        the argument or it came from the default.
        """
        input_params = (function_info.input_params and function_info.input_params.parameters) or []
        param_types = {param.name: _parameter_type(param) for param in input_params}
        arguments = process_function_parameter_defaults(function_info, parameters)
        return {
            name: convert_json_argument(name, value, param_types.get(name))
            for name, value in arguments.items()
        }

    def _get_callable(self, function_info: FunctionInfo) -> Callable[..., Any]:
        """
        Extracts or dynamically constructs the function from the FunctionInfo, and caches it
        under the function's full name, recording the source it was built from in `_uc_source`.

        The cached function is reused only while the given FunctionInfo produces the same
        source, so a function that was deleted and recreated, or replaced by another client,
        is rebuilt instead of running its old body.
        """
        python_function = get_callable_definition(function_info)
        cached_func = self.func_cache.get(function_info.full_name)
        if getattr(cached_func, "_uc_source", None) == python_function:
            return cached_func
        namespace = {}
        exec(python_function, namespace)
        func = namespace[function_info.name]
        func._uc_source = python_function
        self.func_cache[function_info.full_name] = func
        return func

    @override
    def _execute_uc_function(
        self,
        function_info: FunctionInfo,
        parameters: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> FunctionExecutionResult:
        func = self._get_callable(function_info)
        if self.execution_mode == ExecutionMode.LOCAL:
            try:
                result = func(**parameters)
            except Exception as e:
                return FunctionExecutionResult(error=str(e))
        elif self.execution_mode == ExecutionMode.SANDBOX:
            succeeded, result = run_in_sandbox(func, parameters)
            if not succeeded:
                return FunctionExecutionResult(error=result)
        else:
            raise NotImplementedError(
                f"Execution mode {self.execution_mode} is not supported for function execution."
            )
        if result is None:
            result = NO_OUTPUT_MESSAGE
        return FunctionExecutionResult(format="SCALAR", value=result)

    async def execute_function_async(
        self,
        function_name: str,
        parameters: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> FunctionExecutionResult:
        """
        Execute a function in Unity Catalog asynchronously.

        Args:
            function_name: The name of the function to execute in the form of `<catalog>.<schema>.<function name>`.
            parameters: Optional dictionary of parameters to pass to the function.
            **kwargs: Additional keyword arguments.
        """
        function_info = await self.get_function_async(function_name, **kwargs)
        parameters = self._prepare_parameters(function_info, parameters or {})
        self.validate_input_params(function_info.input_params, parameters)

        func = self._get_callable(function_info)
        if self.execution_mode == ExecutionMode.LOCAL:
            try:
                if asyncio.iscoroutinefunction(func):
                    result = await func(**parameters)
                else:
                    loop = asyncio.get_running_loop()
                    result = await loop.run_in_executor(None, partial(func, **parameters))
            except Exception as e:
                return FunctionExecutionResult(error=str(e))
        elif self.execution_mode == ExecutionMode.SANDBOX:
            succeeded, result = await run_in_sandbox_async(func, parameters)
            if not succeeded:
                return FunctionExecutionResult(error=result)
        else:
            raise NotImplementedError(
                f"Execution mode {self.execution_mode} is not supported for function execution."
            )
        if result is None:
            result = NO_OUTPUT_MESSAGE
        return FunctionExecutionResult(format="SCALAR", value=result)

    async def delete_function_async(
        self,
        function_name: str,
        timeout: Optional[float] = None,
    ) -> None:
        """
        Delete a function by its full name asynchronously.

        Args:
            function_name: The full name of the function to delete.
                It should be in the format of "catalog.schema.function_name".
            timeout: The timeout in seconds.

        Returns:
            None
        """

        await self.uc.functions_client.delete_function(function_name, _request_timeout=timeout)

    @override
    @syncify_method
    def delete_function(self, function_name: str, timeout: Optional[float] = None) -> None:
        """
        Delete a function by its full name.

        This is a synchronous version of `delete_function_async`.

        Args:
            function_name: The full name of the function to delete.
                It should be in the format of "catalog.schema.function_name".
            timeout: The timeout in seconds.

        Returns:
            None
        """

        pass

    def clear_function_cache(self):
        """Clear the function cache."""
        self.func_cache.clear()

    @override
    def to_dict(self) -> Dict[str, Any]:
        elements = ["uc"]
        return {k: getattr(self, k) for k in elements if getattr(self, k) is not None}

    @override
    def get_function_source(self, function_name: str) -> str:
        """
        Returns the Python callable definition as a string for an EXTERNAL Python function that
        is stored within Unity Catalog. This function can only parse and extract the full callable
        definition for Python functions and cannot be used on SQL or TABLE functions.

        NOTE: To unify the behavior of creating a valid Python callable, existing indentation in the
        stored function body will be unified to a consistent indentation level of `4` spaces.

        Args:
            function_name: The name of the function to retrieve the Python callable definition for.

        Returns:
            str: The Python callable definition as a string.
        """
        function_info = self.get_function(function_name)
        if function_info.routine_body != "EXTERNAL":
            raise ValueError(
                f"Function {function_name} is not an EXTERNAL Python function and cannot be retrieved."
            )
        return dynamically_construct_python_function(function_info=function_info)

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


def validate_input_parameter(
    parameter: Union[FunctionParameterInfo, Dict[str, str]],
) -> FunctionParameterInfo:
    """
    Validate the input parameter and convert it to FunctionParameterInfo.

    Args:
        parameter: The input parameter to validate. If it is a dict, it will be converted to FunctionParameterInfo.

    Returns:
        The validated FunctionParameterInfo.
    """

    if isinstance(parameter, dict):
        parameter = FunctionParameterInfo(**parameter)
    elif not isinstance(parameter, FunctionParameterInfo):
        raise TypeError(
            f"Input parameter should be either a dict or an instance of "
            f"FunctionParameterInfo, but got {type(parameter)}"
        )

    required_fields = ["name", "type_name", "type_text", "type_json"]

    if missing_fields := [
        field for field in required_fields if getattr(parameter, field, None) is None
    ]:
        raise ValueError(
            f"Missing required fields in input parameter '{parameter}': {missing_fields}."
        )

    if isinstance(type_name := parameter.type_name, Enum):
        type_name = type_name.value
    elif not isinstance(type_name, str):
        raise ValueError(
            f"Invalid type_name '{type_name}' in input parameter '{parameter.name}'. Must be a string or Enum instance."
        )

    complex_type_names = ["ARRAY", "MAP", "STRUCT", "DECIMAL", "INTERVAL"]
    for complex_type_name in complex_type_names:
        if type_name.startswith(complex_type_name):
            parameter.type_name = complex_type_name
            return parameter

    if type_name not in ALLOWED_DATA_TYPES:
        raise ValueError(
            f"Invalid type_name {type_name} in input parameter "
            f"{parameter}, allowed values are {ALLOWED_DATA_TYPES}."
        )
    return parameter


def _parameter_type(param: FunctionParameterInfo) -> Union[str, Dict[str, Any]]:
    # type_name is a str enum in the OSS client and a plain Enum in the Databricks SDK.
    type_name = getattr(param.type_name, "value", param.type_name)
    if type_name not in ("ARRAY", "MAP", "STRUCT"):
        return type_name
    try:
        type_json = json.loads(param.type_json)["type"]
    except (TypeError, ValueError, KeyError):
        return type_name
    return type_json if _is_type_json(type_json) else type_name


def _is_type_json(type_json: Any) -> bool:
    if isinstance(type_json, str):
        # A bare complex type name, an empty name or SQL text such as `array<date>` does not
        # describe the type in the JSON form that the conversion reads.
        return type_json.lower() not in ("", "array", "map", "struct") and "<" not in type_json
    if not isinstance(type_json, dict):
        return False
    kind = type_json.get("type")
    if kind == "array":
        return _is_type_json(type_json.get("elementType"))
    if kind == "map":
        return _is_type_json(type_json.get("keyType")) and _is_type_json(type_json.get("valueType"))
    if kind == "struct":
        fields = type_json.get("fields")
        return isinstance(fields, list) and all(_is_struct_field(field) for field in fields)
    return False


def _is_struct_field(field: Any) -> bool:
    return (
        isinstance(field, dict)
        and isinstance(field.get("name"), str)
        and _is_type_json(field.get("type"))
    )


def convert_json_argument(
    name: str, value: Any, column_type: Union[str, Dict[str, Any], None]
) -> Any:
    """
    Convert a JSON value, such as an argument of an LLM tool call, to the python type that a
    function parameter of the given column type expects. Other values are returned unchanged.
    DATE and TIMESTAMP strings are parsed as ISO 8601. A TIMESTAMP string with a UTC offset or a
    trailing "Z" becomes an aware datetime, while a TIMESTAMP_NTZ string must not have an offset.
    BINARY strings are base64 decoded. DECIMAL numbers or strings become `decimal.Decimal` and
    must be finite.

    An ARRAY, MAP or STRUCT column type is given as its type from the parameter's type_json, such
    as {"type": "array", "elementType": "date", "containsNull": true}, and each element, map key
    and value, and struct field is converted by its own type. Since JSON object keys are always
    strings, map keys of an integer, FLOAT, DOUBLE or BOOLEAN type are also parsed from strings.

    Raises:
        ValueError: If the value can't be converted, naming the parameter, and the element, key
            or field within it, such as `dates[1]`, `prices['a']` or `address.zip`, or if two keys
            of a map convert to the same key, such as "1.0" and "1.00" for DECIMAL keys.
    """
    if isinstance(column_type, dict):
        return _convert_json_nested_value(name, value, column_type)
    return _convert_json_scalar(name, value, column_type, _convert_json_value)


def _convert_json_scalar(
    name: str, value: Any, column_type: Optional[str], convert: Callable[[Any, str], Any]
) -> Any:
    scalar_type = (column_type or "").upper()
    try:
        return convert(value, scalar_type)
    except ValueError as e:
        raise ValueError(
            f"Parameter {name} should be of type {scalar_type}, but got invalid value {value!r}: {e}"
        ) from e


def _convert_json_nested_value(name: str, value: Any, type_json: Dict[str, Any]) -> Any:
    kind = type_json["type"]
    if kind == "array" and isinstance(value, (list, tuple)):
        elements = [
            convert_json_argument(f"{name}[{i}]", element, type_json["elementType"])
            for i, element in enumerate(value)
        ]
        return tuple(elements) if isinstance(value, tuple) else elements
    if kind == "map" and isinstance(value, dict):
        return _convert_json_map(name, value, type_json["keyType"], type_json["valueType"])
    if kind == "struct" and isinstance(value, dict):
        field_types = {field["name"]: field["type"] for field in type_json["fields"]}
        return {
            key: convert_json_argument(f"{name}.{key}", item, field_types.get(key))
            for key, item in value.items()
        }
    return value


def _convert_json_map(
    name: str,
    value: Dict[Any, Any],
    key_type: Union[str, Dict[str, Any]],
    value_type: Union[str, Dict[str, Any]],
) -> Dict[Any, Any]:
    converted_keys = {
        key: _convert_json_map_key(f"{name} key {key!r}", key, key_type) for key in value
    }
    first_keys = {}
    for key, converted_key in converted_keys.items():
        if converted_key in first_keys:
            raise ValueError(
                f"Parameter {name} has keys {first_keys[converted_key]!r} and {key!r}, which "
                f"convert to the same key {converted_key!r}"
            )
        first_keys[converted_key] = key
    return {
        converted_keys[key]: convert_json_argument(f"{name}[{key!r}]", item, value_type)
        for key, item in value.items()
    }


def _convert_json_map_key(name: str, key: Any, key_type: Union[str, Dict[str, Any]]) -> Any:
    if isinstance(key_type, dict):
        return convert_json_argument(name, key, key_type)
    return _convert_json_scalar(name, key, key_type, _convert_json_map_key_value)


_INTEGER_TYPE_NAMES = ("BYTE", "TINYINT", "SHORT", "SMALLINT", "INT", "INTEGER", "LONG", "BIGINT")


def _convert_json_map_key_value(key: Any, column_type: str) -> Any:
    if not isinstance(key, str):
        return _convert_json_value(key, column_type)
    if column_type in _INTEGER_TYPE_NAMES:
        if not re.fullmatch(r"[+-]?[0-9]+", key):
            raise ValueError("expected an integer")
        return int(key)
    if column_type in ("FLOAT", "DOUBLE"):
        # Unlike float(), which also accepts surrounding spaces and underscores.
        if not re.fullmatch(
            r"[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?|[+-]?(nan|inf|infinity)",
            key,
            re.IGNORECASE,
        ):
            raise ValueError("expected a number")
        number = float(key)
        if not math.isfinite(number):
            raise ValueError("expected a finite number")
        return number
    if column_type == "BOOLEAN":
        if key.lower() not in ("true", "false"):
            raise ValueError("expected true or false")
        return key.lower() == "true"
    return _convert_json_value(key, column_type)


def _convert_json_value(value: Any, column_type: str) -> Any:
    if column_type.startswith("DECIMAL") and isinstance(value, (int, float, str)):
        if isinstance(value, bool):
            return value
        try:
            result = decimal.Decimal(str(value))
        except decimal.InvalidOperation:
            raise ValueError("expected a decimal number") from None
        if not result.is_finite():
            raise ValueError("DECIMAL values must be finite")
        return result
    if not isinstance(value, str):
        return value
    if column_type == "DATE":
        return datetime.date.fromisoformat(value)
    if column_type in ("TIMESTAMP", "TIMESTAMP_NTZ"):
        result = parse_iso_datetime(value)
        if column_type == "TIMESTAMP_NTZ" and result.tzinfo is not None:
            raise ValueError("TIMESTAMP_NTZ values must not have a time zone offset")
        return result
    if column_type == "BINARY":
        return base64.b64decode(value, validate=True)
    return value


def validate_param(param: Any, column_type: str, param_type_text: str) -> None:
    """
    Validate the parameter against the parameter info.
    Args:
        param: The parameter to validate.
        column_type: The column type name.
        param_type_text: The parameter type text.
    """

    if (
        column_type == "INTERVAL"
        and isinstance(param, datetime.timedelta)
        and param_type_text.lower() != "interval day to second"
    ):
        raise ValueError(
            f"Invalid interval type text: {param_type_text}, expecting 'interval day to second', "
            "python timedelta can only be used for day-time interval."
        )
