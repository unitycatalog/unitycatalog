# Client Guide

This guide provides detailed information about the Unity Catalog AI clients, including caveats, environment variables, public APIs, and examples to help you effectively utilize the Unity Catalog AI Core Library.

---

## Unity Catalog Function Client

### Client Overview

The `UnitycatalogFunctionClient` is a specialized client within the Unity Catalog AI Core Library designed for managing and executing functions within Unity Catalog (UC). Built on top of the asynchronous `unitycatalog-client`, this client provides both asynchronous and synchronous interfaces to interact seamlessly with UC functions. It facilitates the creation, retrieval, listing, execution, and deletion of UC functions, enabling developers to integrate both CRUD and execution capabilities into GenAI authoring workflows easily.

#### Caveats

When using the `UnitycatalogFunctionClient` be aware of the following points:

1. **Asynchronous API usage**: The `unitycatalog-client` SDK is based on aiohttp, making it an async client. The `UnitycatalogFunctionClient` exposes async methods for its interfaces to provide seamless experience for asynchronous calls to a Unity Catalog server. The rest of each call still runs on the caller's thread: a synchronous method runs on that thread's event loop, or on a new one when the thread has none. So in an environment that already has a running event loop (such as a Jupyter Notebook), `await` the asynchronous methods there instead of starting another event loop for them, such as with `asyncio.run`. Additionally, all methods within `unitycatalog-ai` offer **synchronous** versions, in case you prefer a simpler interface.
2. **Background thread**: The client sends every request from its own event loop on a background thread, so its synchronous and asynchronous methods, and direct calls through the `ApiClient` you pass in, work from any thread or event loop. The thread starts with the first request and is shared by the clients built on the same `ApiClient`. Requests use a new REST client of the same class as the `ApiClient`'s `rest_client`, built from its configuration, so attributes set on the original `rest_client` object are not used. Response bodies are read in full on the client's loop before a call returns. Call `close()` or `close_async()` when you are done. `close()` blocks until the thread has stopped, later calls raise `RuntimeError("Session is closed")`, and a failed close is logged and not retried. If you used the `ApiClient` on an event loop before passing it in, create the client on that same loop. Then its original session is closed on that loop if the loop is still running, and the close is waited for. If that loop is busy, the session is left open and the error is logged. If the loop has stopped, the session is closed from the client's own loop. If closing that session fails, the error is logged. A process forked from the one that created the client can't use it, so create a new `ApiClient` there, and end such a child with `os._exit()`, since a normal exit can break the parent's next request on a connection the child inherited.
3. **Security Considerations**: Function execution occurs within the environment where a Unity Catalog function is called for execution. Be aware of the contents of any function prior to execution by checking the `routine_definition` entry by calling the `get_function` API if you did not author the function. Additionally, be aware that GenAI-generated Python code (for the use case of building a Unity Catalog function whose sole purpose is to execute arbitrary code) execution is **inherently unsafe and should be performed in an isolated VM** that is not connected to user data or is in an environment that is not ephemeral (a VM is ideal for this use case).
4. **External Dependencies**: The environment that is executing the function that you're calling needs to have the appropriate packages pre-installed in order for functions that use external non-core-Python import statements. Ensure that dependent libraries are installed via `pip`. Additionally, import statements should be contained within the function body (using local imports) to ensure that the dependency is available for use by your function's internal logic.
5. **Function overwriting**: The `create_function` and `create_function_async` APIs expose the ability to overwrite a function definition for convenience. Ensure that you are fully aware of the implications of replacing a function as this operation is permanent and could be disruptive to other Agent workflows that are dependent on existing functionality.

#### Key Features

- **Asynchronous and Synchronous Operations**: Offers both async and sync methods, allowing flexibility based on the application's concurrency requirements.
- **Function Management**: Simplifies the process of creating, retrieving, listing, executing, and deleting UC functions.
- **Integration with GenAI**: Supports the registration of UC functions as tools for Generative AI agents, enabling intelligent tool calling within AI-driven workflows.
- **Type Validation and Caching**: Ensures that function parameters and return types adhere to defined schemas and caches the callable built for each function, rebuilding it when the function definition changes.
- **Wrapped Function Creation**: Registers wrapped functions by in-lining helper functions into a primary function’s definition. The primary function serves as the interface for function execution while helper functions are bundled into the definition, promoting modular design and ease of deployment.

### Using the UnityCatalog Functions Client

**Warning**: Function execution for the UnityCatalog APIs involves executing code locally from the point of invocation of
your GenAI application. For deterministic functions that you are authoring yourself, this does not pose a security concern.
However, if you are writing an application that allows for code to be injected to the function from an LLM
(a Python code execution function), there is a risk to the environment that you are running your agent from if the code being
executed is unsafe (involving file system operations or accessing networks). If your use case involves such a function declaration that permits execution of arbitrary Python code, it is **highly advised** to run your Agent from an isolated environment
with restricted permissions.

#### Examples and Tutorials

To see interactive examples of end-to-end workflows using Unity Catalog client capabilities for GenAI tool use, you can view or download the following notebooks:

- [Quickstart Notebook](https://github.com/unitycatalog/unitycatalog/blob/main/ai/core/UnityCatalog_Functions_Quickstart.ipynb)
- [Dev Loop Notebook for function authoring](https://github.com/unitycatalog/unitycatalog/blob/main/ai/core/UnityCatalog_AI_DevLoop.ipynb)

### Using the Client for Agent tool calling

#### Installation

- **Installation**: ensure that you have the following package installed from PyPI:

```shell
pip install unitycatalog-openai
```

#### Initialization

Configure and instantiate the Unity Catalog Python Client to connect to your running Unity Catalog server:

```python
import asyncio
from unitycatalog.ai.core.client import UnitycatalogFunctionClient
from unitycatalog.client import ApiClient, Configuration

config = Configuration()
config.host = "http://localhost:8080/api/2.1/unity-catalog"

# The base ApiClient is async
api_client = ApiClient(configuration=config)

uc_client = UnitycatalogFunctionClient(api_client=api_client)

CATALOG = "my_catalog"
SCHEMA = "my_schema"
```

##### Catalog and Schema Handlers

As a measure of convenience, a catalog and schema handler class is available. This can either be instantiated independently:

```python
from unitycatalog.ai.core.client import UnitycatalogClient
from unitycatalog.client import ApiClient, Configuration

config = Configuration(host="http://localhost:8080/api/2.1/unity-catalog")
api_client = ApiClient(configuration=config)

# Instantiate the catalog and schema handler directly to create catalogs and schemas as needed
core_client = UnitycatalogClient(api_client=api_client)

catalog_info = core_client.create_catalog(
    name="MyTestCatalog",
    comment="A catalog used for testing purposes",
    properties={"key": "value"},
)
schema_info = core_client.create_schema(
    name="MyTestSchema",
    catalog_name="MyTestCatalog",
    comment="A schema for testing",
    properties={"key": "value"},
)
```

Alternatively, these same APIs are available by accessing the `uc` property on the instance of `UnitycatalogFunctionClient`, as shown below.

> Tip: Ensure that you have created a catalog and a schema before attempting to create functions.

The `UnitycatalogFunctionClient` provides helper methods for creating both Catalogs and Schemas in Unity Catalog. For full
API-based CRUD operations, you will need to use the `unitycatalog-client` package.

To create a Catalog, you can call the `create_catalog` method:

```python
uc_client.uc.create_catalog(
    name=CATALOG,
    comment="A catalog for demonstrating the use of Unity Catalog function usage in GenAI applications",
)
```

> NOTE: If the Catalog already exists, you will receive a warning and the existing `CatalogInfo` metadata will be returned.

To create a Schema, you can call the `create_schema` method:

```python
uc_client.uc.create_schema(
    name=SCHEMA,
    catalog_name=CATALOG,
    comment="A schema for holding UC functions for GenAI use cases",
)
```

> NOTE: Similar to the `create_catalog` API, if a schema exists with the name that you specify, you will receive a warning
and the existing schema's metadata will be returned.

#### Creating Functions for tool use

In order to make a Python callable recognizable to the Unity Catalog functions data model, there are a few requirements that need to be met in the authoring of your functions:

1. The function must use type hints in both the signature and the return of the function.
2. A Google-style or reStructuredText (reST) field-list docstring must be used. A description of the function is required and descriptions of the parameters are strongly recommended for proper use by GenAI agents.
3. Dependent libraries must be imported within the body of the function. Imports outside of the function will not be resolvable when executing otherwise.
4. The function you register must be a regular `def`. An `async def` function, or a `functools.wraps` wrapper around an `async def`, is rejected when you create it. This rule is about the function you register, not the client. The async client methods such as `create_python_function_async` still take a regular `def`.

Below, we show a proper function definition (with type hints and docstring) that is then used to register the function to Unity Catalog using the async API for creating functions.

```python
def my_test_func(a: str, b: str) -> str:
    """
    Returns an upper case concatenation of two strings separated by a space.

    Args:
        a: the first string
        b: the second string

    Returns:
        Uppercased concatenation of the two strings.
    """
    concatenated = f"{a} {b}"
    return concatenated.upper()

# Asynchronously create the function within a Jupyter notebook
my_function = await uc_client.create_python_function_async(
    func=my_test_func,
    catalog=CATALOG,
    schema=SCHEMA,
)
```

> Note: within a Python script, you will need to directly call `asyncio.run()` on your async API call
in order to create an event loop. In a Jupyter Notebook environment, an event loop is provided for you.

Alternatively, you can use the synchronous API:

```python
my_function = uc_client.create_python_function(
    func=my_test_func,
    catalog=CATALOG,
    schema=SCHEMA,
)
```

#### Creating Wrapped Functions

Wrapped functions are created using the `create_wrapped_function` and `create_wrapped_function_async` APIs. In a wrapped function, the primary function serves as the interface for callers, and additional helper functions are in-lined into the primary function’s definition. This bundles related functionality together and simplifies the registration process.

For example, consider the following definitions:

```python
def a(x: int) -> int:
    return x + 1

def b(y: int) -> int:
    return y + 2

def wrapper(x: int, y: int) -> int:
    """
    Calls the helper functions `a` and `b` and returns their combined result.

    Args:
        x (int): The first number.
        y (int): The second number.

    Returns:
        int: The sum of a(x) and b(y).
    """
    return a(x) + b(y)
```

The wrapped function is registered as follows:

```python
wrapped_function = uc_client.create_wrapped_function(
    primary_func=wrapper,
    functions=[a, b],
    catalog=CATALOG,
    schema=SCHEMA,
)
```

This API in-lines the helper functions (`a` and `b`) into the primary function (`wrapper`) so that they are part of the same function definition stored in Unity Catalog.

The primary function must be a regular `def`. A helper can be an `async def` as long as the primary function runs it, for example with `asyncio.run`.

The helpers are defined in the stored function body after the `import` and `from ... import` statements that start the primary function's body, each on a line of its own, and before the rest of the body. A helper's decorators, default values, base classes, class-level assignments and annotations run when the helper is defined, so they can use built-in names that the primary function does not bind, delete or declare `global`, such as with an assignment, an annotation or `except ... as`, the names those imports bind, the primary function's parameters and the helpers listed before it. An annotation that runs when the helper is defined and uses any other name, such as a name the primary function imports later in its body, is stored as a string, as with `from __future__ import annotations`, so that the helper can still be defined. A decorator that reads such an annotation when the helper is defined gets the string, and `typing.get_type_hints` needs that name passed in `localns`, on every Python version including 3.14. Import the types a helper uses at the start of the primary function to keep them as real types.

#### Testing a function

Before attempting to use the function within an Agent integration, you can validate that the function is behaving as
intended by using the `execute_function` API. Unlike with the variants of the `create_python_function` API, there is **not** an async version of this API.

Testing with the synchronous API:

```python
result = uc_client.execute_function(
    function_name=f"{CATALOG}.{SCHEMA}.my_test_func",
    parameters={"a": "hello", "b": "world"}
)

result.value  # Outputs: HELLO WORLD
```

#### Building and using a toolkit instance with an OpenAI Agent

In order for a supported GenAI library to use our function, we need to wrap it in a `UCFunctionToolkit` instance. These abstractions exist for all supported integrations within the `unitycatalog-ai` ecosystem and permit their respective integration package to directly interact with the functions that you define within Unity Catalog.

For example, creating a `UCFunctionToolkit` instance for integrating with OpenAI is done as follows:

```python
import openai
from unitycatalog.ai.openai.toolkit import UCFunctionToolkit

# Assume we have two functions for our agent:
function_1 = f"{CATALOG}.{SCHEMA}.calculate_dew_point"
function_2 = f"{CATALOG}.{SCHEMA}.calculate_vapor_pressure_deficit"

toolkit = UCFunctionToolkit(
    client=uc_client,
    function_names=[function1, function2]
)

agent_tools = toolkit.tools

message = [
    {
        "role": "system",
        "content": "You are an assistant that provides accurate assessments of atmospheric conditions based on questions asked."
    },
    {
        "role": "user",
        "content": "It's 98.9F today with 60 percent humidity. After it rains this afternoon, how long will it be before the haze lifts?"
    }
]

tool_call_response = openai.chat.completions.create(
    model="gpt-4o-mini",
    messages=message,
    tools=agent_tools,
)
```

The response from calling `gpt-4o-mini` will show a request for the execution of the functions that we provided in order to answer the original question.

We can use the `generate_tool_call_messages` utility API within `unitycatalog-openai` to process this request, execute the functions, and generate the appropriate interface structure for send back to the LLM for the final processing.

```python
from unitycatalog.ai.openai.utils import generate_tool_call_messages

response_message = generate_tool_call_messages(response=tool_call_response, client=uc_client)

# merge the conversation history for context
final_message = message + response_message

answer = openai.chat.completions.create(
    model="gpt-4o-mini",
    messages=final_message,
    tools=agent_tools,
)
```

---

## Databricks Function Client

The `DatabricksFunctionClient` is a core component of the Unity Catalog AI Core Library that allows you to interact with Unity Catalog (UC) functions on Databricks. It provides APIs for creating, retrieving, listing, executing, and deleting UC functions.

### Caveats for Databricks

- **Python Version**: Python 3.10 or higher is **required** when using `databricks-connect` for serverless compute.
- **Databricks Connect**: To create UC functions using SQL body definitions or to execute functions using serverless compute, `databricks-connect` version `15.1.0` or above is required.
- **Serverless Compute**: In order to create and execute functions, a serverless compute connection **is required**.

### Dependencies and Environments

In Databricks runtime version 17 and higher, the ability to specify dependencies within a function execution environment is supported. Earlier runtime
versions do not support this feature and will error if the arguments `dependencies` or `environment` are submitted with a `create_python_function` or `create_wrapped_python_function` call.

To specify PyPI dependencies to include in your execution environment, you can see the minimum example below:

```python
# Define a function that requires an external PyPI dependency

def dep_check(x: str) -> str:
    """
    A function to test the dependency support for UC

    Args:
        x: An input string
    
    Returns:
        A string that reports the dependency support for UC
    """

    import scrapy  # NOTE that you must still import the library to use within the function.

    return scrapy.__version__

# Create the function and supply the dependency in standard PyPI format
client.create_python_function(func=dep_check, catalog=CATALOG, schema=SCHEMA, replace=True, dependencies=["scrapy==2.10.1"])
```

### Environment Variables for Databricks

You can configure the behavior of function execution using the following environment variables:

| Environment Variable                                                | Description                                                                                                                                                                     | Default Value |
|---------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|
| `UCAI_DATABRICKS_SESSION_RETRY_MAX_ATTEMPTS`                        | Total number of attempts when the session token expires, including the first. Values below 1 are treated as 1.                                           | 5           |
| `UCAI_DATABRICKS_SERVERLESS_EXECUTION_RESULT_ROW_LIMIT`             | Maximum number of rows when executing functions using serverless compute with `databricks-connect`.                                                                              | 100           |

### Initialization

In order to perform CRUD operations and to execute UC functions, you will need to instantiate an instance of the UC functions Client. This client interface
is used not only for direct interface with functions, but also is the mechanism by which a function will be called as a tool by a GenAI application.

``` python
from unitycatalog.ai.core.databricks import DatabricksFunctionClient

client = DatabricksFunctionClient()

```

---

## Caveats

- **Type Annotations**: When creating functions from Python code, all parameters and return types must have type annotations.
- **Supported Types**: Not all Python types are supported in SQL. Refer to the [Python to SQL Compatibility Matrix](#python-to-sql-compatibility-matrix) for supported types.
- **Docstrings**: Use Google-style or reST field-list docstrings to provide metadata for functions. This enhances function discoverability and usability in GenAI applications.

---

## Client Public APIs

### Creating functions from a Python Callable

The UC Functions Client's `create_python_function` API provides a high-level Python-native approach to creating a UC function.
This API automates the conversion process between a Python function's definition and the required syntax of a SQL Body statement by
parsing the contents of your function definition and extracting the relevant information.

#### Caveats of Python Callable function creation

- **type hints**: All declared arguments and the return of the function must use valid type hints. Failing to define these hints will raise an Exception.
- **type hints in collections**: If you are using a collection (`tuple`, `list`, or `dict`), all internal types **must be defined**. Generic collections are not permitted.
- **generics**: the `Any` type is not supported. All types must be concrete.
- **defaults**: Default values that are defined in your function signature will be extracted as UC function `DEFAULT` entries in your function. Ensure that the default values are valid for your function and that your type hints are correct (using `Optional[<type>]`).
- **docstring formatting**: In order for relevant information to be extracted from the docstring, the syntax of your docstring must match the [Google Docstring](https://sphinxcontrib-napoleon.readthedocs.io/en/latest/example_google.html) conventions or use reST field lists. From reST fields, `:param`, `:parameter`, `:arg`, `:argument`, `:key` and `:keyword` are read as parameter descriptions and `:returns:` or `:return:` as the return description; `:type`, `:rtype:` and `:raises` are ignored, and so is any other field that follows a field; an unknown field before the first field stays in the description. `Epytext` and `Numpydoc` style docstrings are **not supported**.
- **external dependencies**: There is limited library support within the function execution environment. The list of supported available libraries [can be seen here](https://docs.databricks.com/en/sql/language-manual/sql-ref-syntax-ddl-create-sql-function.html#supported-libraries-in-python-udfs) and is subject to change over time.
- **overwriting functions**: To replace an existing function, specify the argument `replace=True` when calling `create_python_function`.

#### Python to SQL Compatibility Matrix

These are the common Python to SQL type mappings for `create_python_function`. Some types depend on the client, or on whether the type hint is for a parameter or the return value.

| Python type hint | SQL type |
|------------------|----------|
| `int` | `LONG` |
| `float` | `DOUBLE` |
| `str` | `STRING` |
| `bool` | `BOOLEAN` |
| `bytes` | `BINARY` |
| `decimal.Decimal` | `DECIMAL(38, 18)` |
| `datetime.date` | `DATE` |
| `datetime.datetime` | `TIMESTAMP` |
| `datetime.timedelta` | `INTERVAL DAY TO SECOND` |
| `unitycatalog.ai.core.types.Variant` | `VARIANT` with `DatabricksFunctionClient`. `UnitycatalogFunctionClient` rejects top-level `Variant` parameters and returns. |
| `list[T]`, `tuple[T]` or `tuple[T, ...]` | `ARRAY<T>` |
| `dict[str, V]` | `MAP<STRING, V>` |

`T` and `V` stand for any type in the table, so collections can be nested. The `typing` forms, such as `List[T]`, work the same way. `Optional[T]`, `Union[T, None]` and `T | None` have the same SQL type as `T`. A return type hint of `None` becomes `NULL`; `None` alone is not supported for a parameter.

Use `str` for the keys of a `dict`, also inside other collections. A function with another key type, such as `dict[int, float]`, can be created, but the agent toolkits cannot build a tool for it, and `execute_function` of `DatabricksFunctionClient` cannot pass such an argument. A key type cannot be `Optional`.

#### Example of a Valid Function

``` python
def your_function_name(param: str) -> str:
    """
    Converts the input string to uppercase.

    Args:
        param (str): The input string.

    Returns:
        str: The uppercase string.
    """
    return param.upper()

client.create_python_function(
    func=your_function_name,
    catalog="your_catalog",
    schema="your_schema"
)
```

> Note: the parameters `dependencies` and `environment_version` for the `create_python_function` API are only compatible with Databricks runtime versions that support these SQL parameters for function creation. Currently, this is Databricks runtime versions **17 and higher**.

#### Example of an Invalid Function

The following function definition will not successfully be created as a UC function due to several reasons:

- Missing type annotations for arguments and for the return value.
- Missing docstring.

``` python
def invalid_func(a, b):
    return a + b

# This will raise a ValueError
client.create_python_function(
    func=invalid_func,
    catalog="your_catalog",
    schema="your_schema"
)
```

### Creating functions from a SQL Body statement

If you prefer to have full control over your function definition, the `create_function` API in the client allows you to submit your function definition as a [SQL Body statement](https://docs.databricks.com/en/sql/language-manual/sql-ref-syntax-ddl-create-sql-function.html#syntax).

``` python
sql_body = """
CREATE FUNCTION your_catalog.your_schema.your_function_name(param STRING COMMENT 'A string to convert to uppercase.')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'Converts an input string to uppercase.'
AS $$
    return param.upper()
$$
"""

client.create_function(sql_function_body=sql_body)
```

The general guidelines for function creation within UC apply to the SQL Body statement. There are no additional restrictions applied to this API.

> Note: It is highly recommended to provide verbose and accurate `COMMENT` blocks to both the function and the parameters configured. This information is
provided to LLMs that will be deciding on whether it is appropriate to call the defined tool. Detailed descriptions can reduce the chances of a tool call
failing due to ambiguous references on how to use the tool.

If you create a function without both a `COMMENT` block (the function description) and `COMMENT` entries for each parameter defined for your function,
a warning will be issued upon creation. It is **highly advised** to correct your function definition and overwrite your function when you see this warning.
Most LLM's will not be able to effectively use your defined function as a tool if the description is a placeholder or is lacking appropriate information
that describes the purpose of and how to use your defined function as a tool.

> Note: Specifying environment and dependency configurations on version of Databricks runtime prior to verison 17 will generate exceptions if the SQL body contains these statements.

#### Specifying Custom Package Dependencies

If you are on Databricks Runtime **17 or above**, you can specify external package dependencies when writing your SQL body, as follows:

``` python
sql_body = """
CREATE FUNCTION my_catalog.my_schema.my_func()
RETURNS STRING
LANGUAGE PYTHON
ENVIRONMENT (dependencies='["pandas", "fastapi", "httpx"]', environment_version='1')
COMMENT 'A function that uses external additional libraries.'
AS $$
    import fastapi
    return fastapi.__version__
$$
"""
```

## Retrieving Functions

You can retrieve the function definition from UC by using the `get_function` client API:

``` python
function_info = client.get_function("your_catalog.your_schema.your_function_name")
```

## Retrieving a UC function callable

There are two primary ways of retrieving a function definition in native Python Callable format from Unity Catalog; one designed for use of the callable, and one designed for debugging.

### Fetch a Python Callable directly

The `get_function_as_callable` API is used to retrieve a recreated callable from a registered Unity Catalog Python function.
The return type is directly usable:

```python
# Define a python callable

def sample_python_func(a: int, b: int) -> int:
    """
    Returns the sum of a and b.

    Args:
        a: an int
        b: another int

    Returns:
        The sum of a and b
    """
    return a + b

# Create the function within Unity Catalog
client.create_python_function(catalog=CATALOG, schema=SCHEMA, func=sample_python_func, replace=True)

my_callable = client.get_function_as_callable(function_name=f"{CATALOG}.{SCHEMA}.sample_python_func")

# Use the callable directly
my_callable(2, 4)
```

This API exposes 2 additional parameters:

- `register_function`: boolean value that determines whether to register the recreated function to the global (or, if provided, a custom) namespace.
- `namespace`: A dict representing a namespace definition that can be used to register the recreated function to if a global scope is not desired for function reference usage.

### Fetch a Python Callable as a string

The `get_function_source` API is used to retrieve a recreated python callable definition (as a string) from a registered Unity Catalog Python function.
In order to use this API, the function that you are fetching **must be** an `EXTERNAL` (python function) type function. When called, the function's metadata will
be retrieved and the structure of the original callable will be rebuilt and returned as a string.

For example:

```python
# Define a python callable

def sample_python_func(a: int, b: int) -> int:
    """
    Returns the sum of a and b.

    Args:
        a: an int
        b: another int

    Returns:
        The sum of a and b
    """
    return a + b

# Create the function within Unity Catalog
client.create_python_function(catalog=CATALOG, schema=SCHEMA, func=sample_python_func, replace=True)

# Fetch the callable definition
my_func_def = client.get_function_source(function_name=f"{CATALOG}.{SCHEMA}.sample_python_func")
```

The returned value from the `get_function_source` API will be the same as the original input with a few caveats:

- `tuple` types will be cast to `list` due to the inability to express a Python `tuple` within Unity Catalog
- The docstring of the original function will be stripped out. Unity Catalog persists the docstring information in the logged function and it is available in the return of the `get_function` API call if needed.
- `DATE` parameters are annotated as `datetime.date`, `TIMESTAMP`, `TIMESTAMP_NTZ` and `TIMESTAMP_LTZ` as `datetime.datetime`, day-time `INTERVAL` as `datetime.timedelta`, year-month `INTERVAL` as `str`, `DECIMAL` as `Decimal` and `VARIANT` as `Variant`, also inside `ARRAY` and `MAP` types and in the return type. The definition then starts with the `import datetime`, `from decimal import Decimal` or `from unitycatalog.ai.core.types import Variant` statement that these annotations need. The imports cover the annotations only, so a function body that uses `datetime`, `Decimal` or `Variant` still needs its own import, as it does for `execute_function`. The annotations describe the parameter types, not what `execute_function` passes. `UnitycatalogFunctionClient` converts `DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ`, `DECIMAL` and `BINARY` arguments from their JSON values, also inside `ARRAY`, `MAP` and `STRUCT` arguments, and it accepts an `INTERVAL` argument only as a `datetime.timedelta`. The `local` execution mode of `DatabricksFunctionClient` converts no arguments, so a `DATE` string reaches the function as a string.
- Parameter defaults are kept, so an argument that the original function could leave out can be left out of the returned callable too. A `DEFAULT NULL` parameter gets `= None`, while its annotation is the plain type, such as `str` for an `Optional[str]` parameter. A default that has no Python value, such as the SQL expression `current_date()`, a typed literal such as `DATE'2024-01-15'`, a `DATE` or `TIMESTAMP` string that is not in the extended ISO 8601 form, such as `20240115`, `Infinity` and `NaN` for a `DOUBLE` parameter, a complex value with an infinite part such as `1e309j`, also inside an `ARRAY` or `MAP`, a non-empty `ARRAY` or `MAP` of `DECIMAL`, `DATE` or `TIMESTAMP` values, or a container default whose elements execution would convert, such as a `DATE` string in a `STRUCT`, leaves that parameter without a default in the definition. It also leaves every parameter before it without one, because Python does not allow a parameter without a default after one with a default. A `DATE` default has to be `YYYY-MM-DD`, and a `TIMESTAMP` default the extended ISO 8601 form, such as `2024-01-15T10:30:00Z`, with a fraction of 3 or 6 digits if it has one. A default that the client cannot read at all, such as a `MAP` key that cannot be a dict key, leaves every parameter without a default. A `DECIMAL`, `BINARY`, `DATE` or `TIMESTAMP` default is converted the way `UnitycatalogFunctionClient` converts it for execution. In the `local` execution mode of `DatabricksFunctionClient`, an omitted `DATE` default reaches the function as a string and a `BINARY` default as its base64 text, while the returned callable gives a `datetime.date` and `bytes`.

The result of calling the `get_function_source` API on the `sample_python_func` registered function will be (when printed):

```text
def sample_python_func(a: int, b: int) -> int:
    """
    Returns the sum of a and b.

    Args:
        a: an int
        b: another int

    Returns:
        int
    """
    return a + b
```

Note: If you want to convert the extracted string back into an actual Python callable, you can use the utility `load_function_from_string` in the module `unitycatalog.ai.core.utils.execution_utils`. See below for further details on this API.

This API is useful for extracting already-registered functions that will be used as additional in-line calls within another function through the use of the `create_wrapped_python_function` API, saving the effort required to either hand-craft a function definition or having to track down where the original implementation of a logged function was defined.

## Listing Functions

You can list all functions that are defined within a given catalog and schema by using the `list_functions` client API:

``` python
functions = client.list_functions(catalog="your_catalog", schema="your_schema", max_results=10)
```

## Deleting Functions

A function can be deleted through the use of the `delete_function` client API:

``` python
client.delete_function("your_catalog.your_schema.your_function_name")
```

## Executing Functions

Executing a function directly using the client is done through the `execute_function` API:

``` python
result = client.execute_function(
    "your_catalog.your_schema.uppercase_function",
    parameters={"param": "hello world"}
)

print(result.value)  # Outputs: HELLO WORLD
```

With the `UnitycatalogFunctionClient`, `result.value` is the Python object that the function returned, such as a `datetime.date` or a `decimal.Decimal`, so it can be passed on to another function. `result.to_json()` sends `DATE`, `TIMESTAMP`, `DECIMAL`, `BINARY` and `INTERVAL` values in a JSON form instead. A `DATE` or `TIMESTAMP` value is sent as an ISO 8601 string such as `"2024-01-02T03:04:05"`, a `DECIMAL` value as a string, a `BINARY` value as base64 text, and a day-time `INTERVAL` value as an `INTERVAL '...' DAY TO SECOND` string. This includes values inside an `ARRAY`, a `MAP` or a `STRUCT`, and `MAP` keys of these types. `to_json()` raises a `ValueError` when two keys of a `MAP` would be sent as the same string. `result.to_json_value()` returns the converted value, for building your own tool result message, and the OpenAI integration sends it as JSON. `result.to_text()` returns the text of the converted value, such as `['2024-01-02', 'aGk=']` for a list, or `str(result.value)` when the value has no JSON form. The Anthropic and LiteLLM integrations send that text, and the other integrations send `to_json()`.

### Client Execution Modes

Functions are executed by specifying a fully qualified function name to the `execute_function` or `execute_function_async` APIs. Integration packages
(Toolkit instances) will call this client API when a GenAI service indicates that a tool call is needed to fulfill a request.

The manual mode of executing a function via the client API is:

```python
full_func_name = f"{CATALOG}.{SCHEMA}.add_numbers"
parameters = {"a": 10.5, "b": 5.5}

# Async access
result = await uc_client.execute_function_async(full_func_name, parameters)

# Sync access
result = uc_client.execute_function(full_func_name, parameters)

print(result.value)  # Outputs: 16.0
```

There are two options for executing functions with the `UnitycatalogFunctionClient`:

#### Sandbox Mode

The `"sandbox"` option for callable execution allows for several enhanced security measures and system stability features that are not available
in the within-main-process execution mode of `"local"`. It is the default configuration for instances of `UnitycatalogFunctionClient`.

The sandbox mode offers:

- Isolated process execution
- Restrictions on total CPU runtime of the callable execution (to protect against computationally excessive functions)
- Restrictions on virtual memory allocated to the process running the callable (only available on Linux)
- Total wall-clock based timeout protection

These configurations can be controlled by setting the following environment variables (listed with their defaults):

| Environment Variable          | Default Value | Description                                             |
|-------------------------------|---------------|---------------------------------------------------------|
| `EXECUTOR_MAX_CPU_TIME_LIMIT` | 10 (seconds)  | Maximum allowable CPU execution time                    |
| `EXECUTOR_MAX_MEMORY_LIMIT`   | 100 (MB)      | Maximum Virtual Memory the callable can add to process  |
| `EXECUTOR_TIMEOUT`            | 20 (seconds)  | Maximum Total wall clock time                           |
| `EXECUTOR_DISALLOWED_MODULES` | (see below)   | A list of blocked library imports                       |

Note that the maximum CPU time limit is not based on wall clock time; rather, it is the time that the CPU has spent at 100% allocation working on executing
the callable. Based on system scheduling and concurrent process activity, this is almost never equal to wall clock time and is in reality longer in duration
than the wall clock execution time.

The memory limit applies to the virtual memory that the callable allocates on top of what the sandbox process inherits
from your application when it is forked, so the callable gets the same allowance no matter how much memory your application
already uses. The `"local"` mode of the `DatabricksFunctionClient` runs the callable in a fresh subprocess instead, and there
the limit caps the whole virtual memory of that subprocess.

There are restrictions in which packages can be imported for use within a sandbox environment.

The following imports are not permitted:

- `sys`
- `subprocess`
- `ctypes`
- `socket`
- `importlib`
- `pickle`
- `marshal`
- `shutil`

If you want to customize the allowed package imports, you can override the entire list by submitting a list of standard package names to the
environment variable `EXECUTOR_DISALLOWED_MODULES` (must be a list[str]).

In addition, callables executed within the sandbox environment do not have access to the built-in file `open` command.

These restrictions block direct imports and direct calls to the built-in `open` in your callable's own code only. Libraries that
your callable imports, such as `statistics`, `gzip`, `numpy` or `pandas`, can still import these modules and open files, also on
your callable's behalf. These Python-level checks are not a security boundary for untrusted code.

If your function requires access to these modules or needs to have access to the local operating system's file store, use the `"local"` mode of
execution instead.

The sandbox runs callables in a forked subprocess, so it needs the `fork` multiprocessing start method, which is not available on Windows.
On such a platform, the client logs a warning when it is created in `"sandbox"` mode, and each function call fails with an error that points
to the `"local"` mode.

#### Local Mode

When creating an instance of a `UnitycatalogFunctionClient` you can specify the `execution_mode` as `"local"` to run your function in the main
process in which you are calling the `execute_function` API.

Local execution mode has no restrictions regarding allowable imports or the ability to access local file system directories and files, unlike the
`"sandbox"` option. However, the sandbox mode is recommended in order to gain the stability benefits of isolated process execution, CPU and memory
limits for callable execution, and a best-effort check on direct imports of the restricted modules (i.e., `sys`, `shutil`, `marshal`, `subprocess`). The check looks through decorators that set `__wrapped__`, such as those using `functools.wraps`, and through `functools.partial`, but not through other wrappers, so the body of a function wrapped that way is not checked.

Read the notes above about security considerations for unknown code execution before calling this API.

To configure the client to use `"local"` mode, you can instantiate your client as follows:

```python
import asyncio
from unitycatalog.ai.core.client import UnitycatalogFunctionClient
from unitycatalog.client import ApiClient, Configuration

# Configure the Unity Catalog API client
config = Configuration(
    host="http://localhost:8080/api/2.1/unity-catalog"  # Replace with your UC server URL
)

# Initialize the asynchronous ApiClient
api_client = ApiClient(configuration=config)

# Instantiate the UnitycatalogFunctionClient
uc_client = UnitycatalogFunctionClient(api_client=api_client, execution_mode="local")
```

### Databricks Function Client Execution Modes

Functions are executed by specifying a fully qualified function name to the `execute_function` API. Integration packages
(Toolkit instances) will call this client API when a GenAI service indicates that a tool call is needed to fulfill a request.

There are two options for executing functions with the `DatabricksFunctionClient`:

#### Serverless Mode

```python
client = DatabricksFunctionClient(execution_mode="serverless")
```

The `"serverless"` option for callable execution allows for enhanced remote callable execution via a SQL Serverless endpoint, keeping your
agent's process free from the burden or security risks associated with arbitrary code execution locally. This is the default configuration
of the `DatabricksFunctionClient` and is highly recommended for production use cases.

When your agent requests a tool to be executed, a request will be made with the appropriate function name and the parameters to pass in order
to successfully execute the function. This remote code execution helps to ensure that callables with excessive computational complexity will not
impact the functionality of your agent or impact the VM that it is running within.

For a scalar function, `FunctionExecutionResult.value` holds the result as text, or `None` for `NULL`, as in the SQL warehouse execution:

- `ARRAY`, `MAP`, `STRUCT` and `VARIANT` values, and `BOOLEAN` and number values, are JSON text, for example `{"name": "Ann", "age": 3}` for a `STRUCT`, `[1, 2]` for an `ARRAY` and `true` for a `BOOLEAN`.
- Other values are plain text, not JSON: a `STRING` as it is, ISO 8601 text for `DATE` and `TIMESTAMP`, base64 text for `BINARY`, the text of a `DECIMAL` value, such as `12.50`, and `INTERVAL '...' DAY TO SECOND` text for a day-time `INTERVAL`. Inside an `ARRAY`, `MAP` or `STRUCT`, these values are JSON strings.
- A `VARIANT` value keeps Spark's JSON text, also inside another value, so decimals such as `1.10` keep their digits. NaN and infinite floats inside an `ARRAY`, `MAP` or `STRUCT` are the strings `"NaN"`, `"Infinity"` and `"-Infinity"`, so the text is strict JSON, and a `STRUCT` map key becomes its JSON text, since a JSON object key must be a string.
- A value of a type that has no JSON form, such as a `TIME` value, is returned as its text, and inside another value as a JSON string of that text.

#### Local Mode

```python
client = DatabricksFunctionClient(execution_mode="local")
```

To help simplify development, the `"local"` execution mode is available. This mode of operation allows the `DatabricksFunctionClient` to utilize
a local subprocess to execute your tool calls without having to make a request to a SQL serverless endpoint. It can be benficial when debugging
agents and their tool calls to have a local stack trace for debugging. However, there are some restrictions on the content of callables within this mode.

The `"local"` mode offers:

- Restrictions on total CPU runtime of the callable execution (to protect against computationally excessive functions)
- Restrictions on virtual memory allocated to the process running the callable (only available on Linux)
- Total wall-clock based timeout protection

These configurations can be controlled by setting the following environment variables (listed with their defaults):

| Environment Variable          | Default Value | Description                                             |
|-------------------------------|---------------|---------------------------------------------------------|
| `EXECUTOR_MAX_CPU_TIME_LIMIT` | 10 (seconds)  | Maximum allowable CPU execution time                    |
| `EXECUTOR_MAX_MEMORY_LIMIT`   | 100 (MB)      | Maximum Virtual Memory of process, incl. interpreter    |
| `EXECUTOR_TIMEOUT`            | 20 (seconds)  | Maximum Total wall clock time                           |

Note that the maximum CPU time limit is not based on wall clock time; rather, it is the time that the CPU has spent at 100% allocation working on executing
the callable. Based on system scheduling and concurrent process activity, this is almost never equal to wall clock time and is in reality longer in duration
than the wall clock execution time.

Output that the callable writes to stdout, for example with `print()`, is not part of its result. It is logged at debug level by the `unitycatalog.ai.core.executor.local_subprocess` logger when the run finishes. A run that times out logs nothing.

The value that the callable returns keeps its Python type, so a `DATE` function returns a `datetime.date`, a `DECIMAL` function a `Decimal` and a `BINARY` function `bytes`, also inside an `ARRAY` or a `MAP`. The `"serverless"` mode returns the value as text instead. The value is passed back pickled, and the calling process reads only built-in values such as strings, numbers, lists and dicts, and `datetime.date`, `datetime.datetime`, `datetime.time`, `datetime.timedelta`, `datetime.timezone` and `Decimal` values, so reading it runs no code from the callable. A value of any other class, such as a class the callable defines, an `OrderedDict` or a `datetime` with a `zoneinfo` time zone, is reported as unreadable, and a value that can't be pickled, such as a generator or a list that contains itself, is reported as an error. The result is also reported as an error unless `FunctionExecutionResult.to_json()` can send it: it may hold only `str`, `bytes`, `bytearray`, `int`, `float`, `bool`, `None`, `datetime.date`, `datetime.datetime`, `datetime.timedelta` and `Decimal` values, and lists, tuples and dicts of them, with dict keys of these types that don't convert to the same JSON key, such as `1` and `"1"`. So a set, a frozenset, a `datetime.time` or a dict with a tuple key is an error. A result nested more than 100 lists, tuples or dicts deep is reported as an error. So is an `int` with more digits than `sys.get_int_max_str_digits()` allows (4300 by default), which JSON can't hold. A result whose pickled form is larger than `EXECUTOR_MAX_MEMORY_LIMIT` is reported as an error without being read, and the process stops writing it at that size. Since a value that appears more than once, such as the inner list of `[[]] * 1000`, is passed back once for each time it appears, the lists, tuples, dicts and sets of a result and the items in them are counted before it is read, at 64 bytes for each list, tuple, dict or set and 8 bytes for each item, plus the table that holds the keys of a dict until that dict is added to another list, tuple or dict. A result that would take more than `EXECUTOR_MAX_MEMORY_LIMIT` that way is also reported as an error without being read. At the default limit, that is a single dict of more than about 1.4 million keys. So is a result whose dict keys take more CPU time to insert than `EXECUTOR_MAX_CPU_TIME_LIMIT`, which happens only with keys that collide with many others, and a dict that holds both a `Decimal` key and an `int` key of more than 4096 bits. The nesting depth is checked before the result is read too, also for a result file that the callable writes itself. A result file that uses a pickle opcode the process never writes for these values, such as `BUILD` or `OBJ`, is reported as unreadable without being read. An error that the callable raises is reported with at most the last 80000 characters of its traceback. If exception notes follow the line that names the exception, that line is kept at the end.

## Execute a UC Python function locally

A utility `load_function_from_string` is available in `unitycatalog.ai.core.utils.execution_utils.py`. This utility allows you to couple the functionality
in the `get_function_source` API to create a locally-available python callable that can be direclty accessed, precisely as if it were originally defined
within your current REPL.

```python
from unitycatalog.ai.core.utils.execution_utils import load_function_from_string

func_str = """
def multiply_numbers(a: int, b: int) -> int:
    \"\"\"
    Multiplies two numbers.

    Args:
        a: first number.
        b: second number.

    Returns:
        int
    \"\"\"
    return a * b
"""

# If specifying `register_global=False`, the original function name cannot be called and must be used
# with the returned callable reference.
my_new_multiplier = load_function_from_string(func_str, register_global=False)
my_new_multiplier(a=1, b=2)  # returns `2`

# Alternatively, if allowing for global reference `register_global=True` (default)
# The original callable name can be used. This will not work in interactive environments like Jupyter.
load_function_from_string(func_str)
multiply_numbers(a=2, b=2)  # returns `4`

# For interactive environments, setting the return object directly within globals() is required in order
# to utilize the original function name
alias = load_function_from_string(func_str)
globals()["multiply_numbers"] = alias
multiply_numbers(a=3, b=3)  # returns `9`

# Additionally, a scoped namespace can be provided to restrict scope and access to scoped arguments
from types import SimpleNamespace

func_str2 = """
def multiply_numbers_with_constant(a: int, b: int) -> int:
    \"\"\"
    Multiplies two numbers with a constant.

    Args:
        a: first number.
        b: second number.
        
    Returns:
        int
    \"\"\"
    return a * b * c
"""

c = 100  # Not part of the scoped namespace; local constant

scoped_namespace = {
    "__builtins__": __builtins__,
    "c": 42,
}
    
load_function_from_string(func_str, register_function=True, namespace=scoped_namespace)

scoped_ns = SimpleNamespace(**scoped_namespace)

scoped_ns.multiply_numbers_with_constant(a=2, b=3)  # returns 252, utilizing the `c` constant of the namespace

```

## Function Parameter Defaults

Defining and executing functions with parameter defaults behave similarly to standard Python function argument defaults. If a parameter is not provided that is marked as having a default value when called via the `execute_function` API, the existing default parameter value will be mapped to the function invocation call.

With `DatabricksFunctionClient`, a default can also be a SQL expression such as `current_date()` or `concat('v', '2')`. In the `serverless` and SQL warehouse execution modes, Databricks evaluates the expression when the argument is left out. The `local` execution mode runs only the Python body and cannot evaluate it, so it raises a `ValueError` that names the parameter. Pass a value for that parameter or use the `serverless` mode.

If using defaults in your function signatures, ensure that the descriptions are accurate and declare what the default value is to ensure that Agentic use of your function is accurate.

---

## Examples

### Create and Execute a Function

``` python
from unitycatalog.ai.core.databricks import DatabricksFunctionClient

# Initialize the client, connecting to serverless
client = DatabricksFunctionClient()

# Define the function
def add_numbers(a: float, b: float) -> float:
    """
    Adds two numbers and returns the result.

    Args:
        a (float): First number.
        b (float): Second number.

    Returns:
        float: The sum of the two numbers.
    """
    return a + b

# Create the function in UC
client.create_python_function(
    func=add_numbers,
    catalog="your_catalog",
    schema="your_schema"
)

# Execute the function
result = client.execute_function(
    "your_catalog.your_schema.add_numbers",
    parameters={"a": 10.5, "b": 5.5}
)

print(result.value)  # Outputs: 16.0

```

### Additional Notes

- **Error Handling**: If a function execution fails, `FunctionExecutionResult` will contain an `error` attribute with details on the failure.
