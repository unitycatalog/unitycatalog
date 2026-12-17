# Changelog for Unity Catalog AI releases

## Unreleased

### Major Changes

- Unity Catalog AI packages share the Unity Catalog release version starting with 0.8.0.
- `unitycatalog-ai` now requires the `unitycatalog-client` release of the matching Unity Catalog version, for example `>=0.9.0,<0.10.0`, instead of `>=0.4.0,<0.5.0`. Install the matching client release; it is published to PyPI before the AI packages. A source checkout uses the client generated from the same checkout.
- **Sandbox memory limit is relative to the inherited address space**: In the `sandbox` execution mode, `EXECUTOR_MAX_MEMORY_LIMIT` (added in 0.3.0) is now the extra virtual memory, in MB, that the function can allocate on top of the address space the forked sandbox process inherits from your application. It used to be an absolute cap on the whole process, so functions could not allocate anything once your application used more memory than the limit. An existing lower limit is never raised, and no memory limit is applied when the current address space size cannot be read. The `local` execution mode of `DatabricksFunctionClient` is unchanged and still caps the whole subprocess. To keep a hard cap on the whole process in sandbox mode, set an address space limit on your application, for example with `ulimit -v`, which the sandbox inherits.

### Bug Fixes

- Fixed `DatabricksFunctionClient` methods decorated with `retry_on_session_expiration` (`create_function`, `create_python_function`, `create_wrapped_function`, and function execution with serverless) silently doing nothing and returning `None` when `UCAI_DATABRICKS_SESSION_RETRY_MAX_ATTEMPTS` was set to `0` or a negative integer. The wrapped operation now always runs at least once: a value below `1` means one attempt with no retries.
- Fixed function creation from Python callables ignoring reStructuredText docstrings. `parse_docstring` said it handled reST, but `:param x:` and `:returns:` fields were stored as part of the function description, and parameters were reported as undocumented. The `:param`, `:parameter`, `:arg`, `:argument`, `:key` and `:keyword` fields now set parameter descriptions, `:returns:` and `:return:` set the return description, and `:type`, `:rtype:`, `:raises` and any other field that follows a field are skipped. Google-style docstrings parse as before. A docstring that has only reST fields and no summary now raises `Function description is missing`, where before the fields were stored as the description.
- Fixed the `sandbox` execution mode of `UnitycatalogFunctionClient` rejecting functions that import an ordinary library such as `statistics`, `gzip`, `xml.etree.ElementTree`, `numpy`, `pandas` or `requests` with `ImportError: The import of module 'sys' is restricted`, when the application had not loaded that library yet. The import and `open` restrictions now apply only to the function's own code, so imports and file reads made inside the libraries it imports are allowed. Direct restricted imports and direct calls to the built-in `open` remain blocked. Imported libraries can perform these operations on the function's behalf, and these Python-level checks do not provide a security boundary for untrusted code.
- Fixed the `local` execution mode of `DatabricksFunctionClient` failing with `Failed to parse subprocess output` for every function that writes to stdout, for example with `print()` or `os.system()`, even when the function succeeded. A function that printed and then raised lost its traceback the same way, and stdout that is not valid text made the call raise. The result is now passed back through a temporary file, so stdout no longer affects it, and the stdout of a run that finishes is logged at debug level. A function that exits the process, or whose result cannot be read, is now reported with its exit code and the end of its standard error output, and a process killed by a signal reports the signal number with the `EXECUTOR_MAX_CPU_TIME_LIMIT` and `EXECUTOR_MAX_MEMORY_LIMIT` guidance. In `local` mode the memory limit covers the whole process, the Python interpreter included. A function named like a name the runner uses, such as `main`, `result` or `json`, now returns its result.
- Fixed `UnitycatalogFunctionClient` and `UnitycatalogClient` calls failing with `RuntimeError: Timeout context manager should be used inside a task` or `... attached to a different loop` when made from a thread or event loop other than the one the `ApiClient` was created or first used on. This broke tools run by LangGraph agents (sync and async), LangChain `ainvoke`, and LlamaIndex `acall` and `FunctionAgent`. The client now sends every request from its own event loop on a background thread, which `close()` and `close_async()` stop. `close()` blocks until that thread has stopped, so async code should use `close_async()`. Response bodies are read in full before a call returns, so a direct `ApiClient` call gets the body already read. Requests are sent with a new REST client of the same class as the `ApiClient`'s `rest_client`, built from the `ApiClient`'s configuration, so attributes set on the original `rest_client` object, or changes to its session, are no longer used. Calls made after a sync `close()` now raise `RuntimeError("Session is closed")`, as they already did after `close_async()`. Calls made in a process forked from the one that created the client now raise `RuntimeError`, so the child has to create its own `ApiClient`.
- Fixed sandbox results being lost, with a misleading "no output was produced" message, when the application uses more memory than `EXECUTOR_MAX_MEMORY_LIMIT`. The sandbox now reports the exit code when the process exits without a result, and reports a result that cannot be read as a failure instead of raising.
- Fixed tool calls sending `STRUCT` and `BINARY` arguments in a form the function client cannot use. LangChain, DSPy and CrewAI tools sent a struct, including a struct inside an `ARRAY` or a `MAP`, as text such as `"city='Oslo' zip=150"`, and a binary argument as `"b'aGk='"`. AutoGen tools sent a binary argument as the bytes of its base64 text, so the function received that text instead of the decoded data. Gemini tools sent every `STRUCT`, `ARRAY` and `MAP` argument of a function call as the text of a protobuf object. LangChain, DSPy, CrewAI and Gemini now send the JSON value the model passed, the same as the OpenAI, Anthropic and LiteLLM integrations. AutoGen now decodes the base64 text of a top-level binary argument into bytes, and keeps bytes passed to `run()` as they are. Bytes passed directly as a top-level `BINARY` argument to a LangChain, DSPy, CrewAI or LlamaIndex tool are sent as their base64 text, so the function receives the same bytes. Binary values inside an `ARRAY`, a `MAP` or a `STRUCT` are covered by the entry for #2445.
- Fixed the Gemini and DSPy toolkits failing with `AttributeError: 'NoneType' object has no attribute 'parameters'` for a function without parameters, including when such a function is matched by a `catalog.schema.*` function name. Gemini now declares the tool without parameters and DSPy builds it with no arguments, like the other integrations.
- Fixed `filter_accessible_functions=True` not leaving out the functions the client cannot access when they are matched by a `catalog.schema.*` function name. The OpenAI, Anthropic, AutoGen, LangChain, CrewAI and Gemini toolkits put `None` in `tools` for each such function, the DSPy toolkit failed with `AttributeError: 'NoneType' object has no attribute 'tool'` when reading `tools`, and the LlamaIndex toolkit failed with `AttributeError: 'NoneType' object has no attribute 'metadata'` when it was created. The LiteLLM toolkit ignored `filter_accessible_functions` and raised `PermissionError` for such a function, whether it was matched by `catalog.schema.*` or named on its own. These functions are now left out of every toolkit when `DatabricksFunctionClient` raises `PermissionError` for them, so a toolkit is empty when the client cannot access any of the functions. The OSS client raises `ForbiddenException` instead, so the flag still has no effect with it.
- Fixed `generate_tool_call_messages` in the OpenAI, Anthropic and LiteLLM integrations sending the model an empty result when the function failed. OpenAI sent `{"content": null}`, and Anthropic and LiteLLM sent `None`, so the model treated the failed call as a success. The tool result now carries the JSON of the execution result, such as `{"error": "date is in the past"}`, like the other toolkits, and the Anthropic `tool_result` block is marked with `is_error`. `ToolCallData.execute` in the Anthropic and LiteLLM integrations returns the same JSON for a failed function. A `tool_result` block built with `execute()` and `to_tool_result_message()` is marked with `is_error` too. As in the other toolkits, the error is the text the client reports, which in the sandbox and subprocess executors is the full Python traceback. Results of functions that succeed are unchanged.
- Fixed Gemini tools failing with `Parameter x should be of type LONG (corresponding python type <class 'int'>), but got <class 'float'>` for every `BYTE`, `SHORT`, `INT`, `INTEGER`, `LONG` or `BIGINT` top-level argument. Integers nested inside a `STRUCT`, an `ARRAY` or a `MAP` reached the function as floats, and are now sent as ints. Gemini passes the arguments of a function call as a protobuf Struct, which returns every number as a float, so `2` reached the function client as `2.0`. Gemini now sends a whole number as an int where the parameter type is an integer type. A number of magnitude 2**53 or more is still sent as a float, since the protobuf Struct may have rounded it, so the function client rejects it for a top-level parameter instead of running the function with a different integer. For a top-level integer parameter, a number with a fractional part is still sent as it is, so the function client reports it. Fractional values nested inside a `STRUCT`, `ARRAY` or `MAP` are not checked by the client. The value is not checked against the range of its type, the same as other integer arguments, so 300 for a `BYTE` parameter is sent as 300.
- Fixed `get_function_as_callable` and `get_function_source` of `UnitycatalogFunctionClient` and `DatabricksFunctionClient` building a definition that could not be loaded for common types. A `DATE`, `TIMESTAMP` or `TIMESTAMP_LTZ` parameter or return type was annotated as `date`, `datetime` or `timestamp_ltz` without an import, so loading the definition failed with `NameError`. A `DECIMAL(38, 18)` type was annotated as `decimal(38, 18)`, a plain `DECIMAL` as `Decimal` without an import, and a `VARIANT` type as `Variant` without an import, which all failed with a `NameError` too. `SMALLINT`, `TINYINT`, `INTEGER`, `CHAR(5)` and `VARCHAR(10)` types fell back to lowercased SQL text and failed the same way, and an `INTERVAL` type such as `INTERVAL DAY TO SECOND` or `INTERVAL YEAR TO MONTH` fell back to SQL text that is not valid Python and failed with `ValueError: Function definition not found in the provided string.` These types, also inside an `ARRAY` or a `MAP` and in the `Returns:` section of the docstring, are now annotated as `datetime.date`, `datetime.datetime`, `Decimal`, `datetime.timedelta`, `Variant`, `int` and `str` (including `CHAR(n)`, `VARCHAR(n)`, `STRING COLLATE` types such as `STRING COLLATE UTF8_BINARY`, and year-month `INTERVAL` types), and the definition starts with the `import datetime`, `from decimal import Decimal` or `from unitycatalog.ai.core.types import Variant` statement it needs. `TIMESTAMP_NTZ` and `TIMESTAMP_LTZ` are annotated as `datetime.datetime`, and any day-time `INTERVAL` as `datetime.timedelta`. The annotations describe the parameter types, not what `execute_function` passes. `UnitycatalogFunctionClient` accepts an `INTERVAL` argument only as a `datetime.timedelta`, and the `local` execution mode of `DatabricksFunctionClient` converts no arguments, so these values reach the function as their JSON values.
- Fixed LangChain tools dropping the argument for a function parameter named `config` or `run_manager`. LangChain put its own run config and callback manager in place of these arguments when the tool was called with `invoke`, `ainvoke` or `arun`, with a plain input or a tool call, so the function never received the value the model passed. A parameter with a default ran with its default value, and a parameter without one failed with an error such as `Parameter config is required but not provided.` These arguments now reach the function like any other, and callbacks passed to the tool still run. A func or coroutine set directly on a `UnityCatalogTool` no longer receives LangChain's callbacks or `RunnableConfig`, and all tool arguments are passed to it as given.
- Fixed Gemini toolkits failing with a bare `ValueError` when two functions with the same name in different schemas, such as `catalog.sales.test` and `catalog.hr.test`, were passed to `GenerativeModel(tools=...)`. Gemini declared each tool by the function name alone, so both were declared as `test`. Gemini now declares each tool by its tool name, such as `catalog__sales__test`, the name the other integrations use. The declared name follows the Gemini `FunctionDeclaration` rules: a character other than a letter, a digit, an underscore or a dash becomes an underscore, and a name longer than 63 characters keeps its last 63, so for a name with such a character or more than 63 characters it differs from the tool name of the other integrations. When two functions in a toolkit would be declared by the same name, each gets a short hash of the function name as passed to the toolkit appended, and the hash is taken again with a counter until the name is not used by another tool. The new name is the `name` of a function call, such as `fc.name`, the `name` and `schema["name"]` of each `GeminiTool` in `toolkit.tools`, and the `name` that `UCFunctionToolkit.convert_to_gemini_schema` returns. To migrate, compare `fc.name` with `tool.name` instead of the function name.
- Fixed Anthropic tools leaving out the fields of `STRUCT` parameters. The `input_schema` of a function with a `STRUCT` parameter, or with a struct inside an `ARRAY`, a `MAP` or another `STRUCT`, pointed at the struct with a reference such as `{"$ref": "#/$defs/Struct_75ac7686"}` but had no `$defs` section, so the model never saw the struct's fields and JSON Schema validators could not resolve the reference. `input_schema` now includes the `$defs` section of the parameter schema. Tools for functions without struct parameters are unchanged.
- Fixed Anthropic, LangChain, LlamaIndex, CrewAI and AutoGen tool schemas marking every function parameter without a default as optional. Such a parameter was given `"default": null` and left out of `required`, so the model was told it could leave the argument out. These schemas now list a parameter without a default as required and give it no default, the same rule the function client applies when the function is called. This includes a nullable parameter without a default. LangChain and AutoGen tools now reject a call that leaves out such an argument with a pydantic `ValidationError` that names the missing field, and CrewAI tools raise a `ValueError` that wraps the same error. Before, they sent `None` to the function client, which rejected it. The OpenAI and LiteLLM schemas are unchanged, because both are built with OpenAI's `pydantic_function_tool`, which already lists every parameter as required. The Gemini schema is unchanged, because it already listed these parameters as required. The DSPy schema is unchanged because its integration builds argument schemas separately. DSPy already marks every argument as required.
- Fixed tool calls to `UnitycatalogFunctionClient` functions that return a `DATE`, `TIMESTAMP`, `DECIMAL`, `BINARY` or `INTERVAL` value failing with `TypeError: Object of type date is not JSON serializable` after the function ran. `FunctionExecutionResult.to_json()` and the OpenAI integration's `generate_tool_call_messages` passed the Python object in `value`, such as a `datetime.date`, to `json.dumps`, which can't serialize it. This broke `generate_tool_call_messages` and the LangChain, LlamaIndex, CrewAI, AutoGen, DSPy and Gemini tools, which send `to_json()`. They now send dates and timestamps as ISO 8601 strings such as `"2024-01-02T03:04:05"`, decimals as strings such as `"1.50"`, `bytes` and `bytearray` values as base64 text and day-time intervals as `INTERVAL '...' DAY TO SECOND` strings, also inside an `ARRAY`, a `MAP` or a `STRUCT`. A dict key of one of these types is converted the same way and a tuple is sent as a list. Other values are sent unchanged, so a dict with a tuple key still can't be serialized. `value` itself is unchanged and still holds the Python object, so it can be passed to another function. The Anthropic and LiteLLM integrations, which send the text of the value, now send the text of the converted value, such as `2024-01-02T03:04:00` instead of `2024-01-02 03:04:00`, and `['2024-01-02']` instead of `[datetime.date(2024, 1, 2)]`. `to_json()` raises a `ValueError` that names both keys when two keys of a dict would be written as the same JSON key, such as `b"hi"` and `"aGk="` or `Decimal("0.1")` and `0.1`, and a `ValueError` when the value contains itself. Keys such as `1` and `"1"`, which used to be sent as two JSON members with the same name, now raise this error too. Keys are compared by their JSON text, so a NaN or infinite float key is sent as `NaN` or `Infinity` and raises this error only when another key has the same text, such as a second NaN key or `Decimal("NaN")`. The Anthropic and LiteLLM tools send text, not JSON, so for such a value they send `str(value)` as before. The new `FunctionExecutionResult.to_json_value()` returns the converted value that `to_json()` sends.
- Fixed `UnitycatalogFunctionClient` hanging forever when two or more function calls ran at the same time on one event loop, for example with `asyncio.gather` over `execute_function_async`, or when a coroutine called the sync `execute_function` while another call was running on the same loop, including while a sync call in `sandbox` mode was waiting for its subprocess. The client held a lock while it ran a nested run of that loop, and the other call then blocked the same thread on that lock. `execute_function_async` now fetches the function with `get_function_async` and takes no lock, `execute_function` only holds the lock while the function runs, and the lock can be taken again by the thread that holds it, so a call made on the same loop during a nested run no longer waits for itself. Sync calls from several threads still run the functions one at a time, as before.
- Fixed tool schemas marking `DEFAULT NULL` parameters as non-nullable. LangChain and AutoGen previously rejected an explicit `null` for these parameters. Both function clients now also accept `None` when the SQL `NULL` default uses lowercase letters or surrounding spaces.
- Fixed Gemini tools failing to build for an `ARRAY` of `STRUCT` parameter, or a `STRUCT` with a nullable field. `generate_callable_tool_list()` raised `ValueError: Unknown field for Schema: $ref` or `Unknown field for Schema: default`. The Gemini schema now inlines every struct definition and leaves out defaults.
- Fixed `DatabricksFunctionClient` passing the source text of a SQL expression default as the argument value when the argument was left out, in the default `serverless` and in the `local` execution mode. A function with a default such as `current_timestamp() - INTERVAL 7 DAYS`, `current_date()` or `DATE'2024-01-01'` failed to cast or to parse, and a `STRING` parameter with a default such as `concat('v', '2')` or `current_user()` silently got that text instead of the value. The `serverless` mode now leaves omitted arguments out of the call, as the SQL warehouse mode already did, so Databricks evaluates every default. The `local` mode still fills in literal defaults, and raises a `ValueError` that names the parameter for a default it cannot evaluate. AutoGen tools sent every parameter the model left out with the tool schema default, which is the stored default text, so even the SQL warehouse mode got the expression text, and a string default such as `'lit'` reached the function with its quotes. AutoGen tools now send only the arguments the model passed.
- Fixed a string parameter default that contains a newline, a carriage return or another control character, such as `sep: str = "\n"`, reaching the function with its SQL quotes when the function was created with `create_python_function` of `UnitycatalogFunctionClient` and called without that argument. The default was stored with the raw character between the quotes, which the function client could not parse, so `a + sep + b` returned `x'\n'y` instead of `x\ny`. A tab, a newline and a carriage return in a string default are now written as `\t`, `\n` and `\r`, and any other control character as a `\uXXXX` escape, both in the stored default and in the SQL body that `DatabricksFunctionClient` sends. Spark SQL reads these escapes back as the same characters.
- Fixed Gemini toolkits failing with a pydantic `ValidationError` saying that type unions are not supported for a function with a `DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ`, `INTERVAL DAY TO SECOND` or `DECIMAL` parameter, also inside an `ARRAY` or a `STRUCT`. A `catalog.schema.*` function name failed for the whole schema when one of its functions had such a parameter. These types are now declared as a string, and `DECIMAL` as a number, which is the JSON form the function clients already convert. The parameter description names the type, such as `(type: date)`, so the model knows which value to send, and gives an example of the SQL literal form for an `INTERVAL`. A function with a nullable `STRUCT` field, which is how Spark declares struct fields by default, no longer fails with `ValueError: Unknown field for Schema: default` when its tool is used with `GenerativeModel`, since the field's default is left out of the Gemini schema. A function with an `ARRAY` of nullable `STRUCT` elements, which is how Spark declares arrays by default, no longer fails with `ValueError: Unknown field for Schema: $ref` when its tool is used with `GenerativeModel`, since the struct's fields are now declared in place of the reference.
- Fixed `UnitycatalogFunctionClient` passing `DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ`, `DECIMAL` and `BINARY` values inside an `ARRAY`, `MAP` or `STRUCT` argument to the function as their JSON values. Only top-level arguments were converted, so a tool call for a function with a `List[datetime.date]` parameter gave the function strings such as `"2026-01-11"`, and `max(days).isoformat()` failed with `AttributeError: 'str' object has no attribute 'isoformat'`. A `Dict[str, Decimal]` parameter got numbers and strings, and an `ARRAY<BINARY>` parameter got the base64 text. Elements, map keys and values, and struct fields are now converted by their own types from the parameter's `type_json`, at any depth and with the same rules as top-level arguments. Map keys of an integer, `FLOAT`, `DOUBLE` or `BOOLEAN` type, which JSON can only send as strings, are parsed too, so `{"1": "x"}` for a `MAP<BIGINT, STRING>` parameter reaches the function as `{1: 'x'}`. An integer key must be digits with an optional sign, and a `FLOAT` or `DOUBLE` key must be a finite number without spaces or underscores, so `"1_000"`, `" 1.5 "` and `"nan"` raise a `ValueError`. Each key is checked after it is converted, so a single NaN or infinite key is rejected. Two keys that convert to the same key, such as `"1.0"` and `"1.00"` for `DECIMAL` keys, raise a `ValueError` that names both instead of one entry being dropped. Nested values are not type-checked the way top-level arguments are, so a nested value of another JSON type, such as `5` in an `ARRAY<DATE>`, is still passed to the function unchanged. Null elements and values stay `None`, and struct fields that are not in the type are passed unchanged. When the `type_json` of a parameter cannot be read or does not fully describe its element, key, value and field types, the argument is passed unchanged as before. A value that cannot be converted raises a `ValueError` whose message starts with where it is and its type, such as `Parameter days[1] should be of type DATE, but got invalid value '2026-13-01'`. The message for a `DECIMAL` value that is not a number now ends with `expected a decimal number` instead of `[<class 'decimal.ConversionSyntax'>]`. On Python 3.11 and later, conversion errors for top-level arguments now show type names such as `DATE` instead of `ColumnTypeName.DATE`. Type-mismatch errors are unchanged. The tool schemas now decode the base64 text of a `BINARY` value inside an `ARRAY`, `MAP` or `STRUCT` argument when they validate it, as they already did for a top-level one, and `to_tool_call_parameters` sends bytes at any depth as their base64 text. So AutoGen tools no longer send the bytes of the base64 text (#2298), and bytes passed directly inside such an argument to a LangChain, CrewAI or LlamaIndex tool no longer fail with `Incorrect padding` or reach the function changed. What LangChain, DSPy and CrewAI tools send for the base64 text that a model passes is unchanged. `DatabricksFunctionClient` now also sends `bytes` and `bytearray` values inside an `ARRAY`, `MAP` or `STRUCT` argument as their base64 text in the `serverless` and SQL warehouse execution modes, where it used to fail in `json.dumps`, so AutoGen tools with such an argument work with it. Its `local` execution mode still converts no arguments.
- Fixed `DECIMAL` arguments and defaults losing digits on their way to the function. A `DECIMAL` default was read as a float, so a function called without that argument got a rounded value, such as `12345678901234568` for a default of `12345678901234567.89`. This happened with `UnitycatalogFunctionClient` and with the `local` execution mode of `DatabricksFunctionClient`. The `serverless` mode and SQL warehouse execution of `DatabricksFunctionClient` also turned a `Decimal` argument into a float before sending it. Defaults the client fills in are now read as `Decimal`, and `serverless` and the warehouse get the exact digits as text, cast to the parameter's `DECIMAL` type. In the `local` mode, a function called without a `DECIMAL` argument now gets a `Decimal` instead of a `float`, also for a short default such as `0.5`, and a `Decimal` it returns comes back as a `Decimal`. Values with up to 15 significant digits were already exact. A `float` argument is still a float, so it can already be rounded before it reaches the client. Since JSON object keys cannot be a `Decimal`, a `local` mode function that uses an omitted `DECIMAL` argument as a key of the dict it returns now gets the error `TypeError: keys must be str, int, float, bool or None`, as it already did for a `Decimal` argument that was passed. Convert such a key with `str()`.
- Fixed DSPy tools leaving out the fields of nullable `STRUCT` parameters and structs inside `ARRAY`, `MAP`, or nested `STRUCT` types. `TypeAdapter.json_schema()` emitted local `"$ref": "#/$defs/..."` pointers inside each parameter schema, while `dspy.Tool` places each parameter under `parameters.properties` without hoisting `$defs` to the tool schema root. `UCFunctionToolkit.convert_to_dspy_schema()` now inlines local `$defs` entries into each parameter schema. Tools for functions without struct definitions are unchanged.
- Fixed `get_function_as_callable` and `get_function_source` of `UnitycatalogFunctionClient` and `DatabricksFunctionClient` breaking when a function or parameter description contains a backslash or three double quotes in a row. The descriptions were written into the docstring without escaping, so a description such as `Reads a file under C:\Users\me.` made `get_function_as_callable` fail with `ValueError: Function definition not found in the provided string.` and `get_function_source` return source that could not be loaded. A description with the two characters `\n` or `\t` loaded with a newline or a tab in its place, and a description that ends with a backslash lost the line break after it. Three double quotes ended the docstring early, so text after them in a description was read as code, and could run when the loaded function was called. Backslashes and triple quotes in descriptions are now escaped in the source, so backslashes and triple quotes survive in the loaded docstring.
- Fixed CrewAI agents failing calls to Unity Catalog tools with `Arguments validation failed: ... security_context Extra inputs are not permitted`, so the function never ran. CrewAI's `ToolUsage` adds a `security_context` argument to each tool call it runs, and the CrewAI tool schema rejected it. From CrewAI 0.114.0 to 1.8.1 every agent tool call goes through `ToolUsage`. From 1.9.0 on, only agents whose LLM does not support native function calling use it, while native function calls never send `security_context` and were not affected. CrewAI tools now drop `security_context` before validation unless the function has a parameter with that name. Other arguments that are not function parameters are still rejected, as before. Calling a tool directly with `run` or `invoke` was not affected.
- Fixed the OpenAI and LiteLLM toolkits marking a tool as `strict` when its function has a `MAP` parameter, including a `MAP` inside an `ARRAY`. A map's keys are chosen by the model, so the parameter schema sets `additionalProperties` to the value schema, while OpenAI strict mode requires `additionalProperties: false` on every object and returns an error for a strict tool whose schema it does not support. These tools now have `strict` set to `false`, as OpenAI tools with a `STRUCT` parameter already did. The LiteLLM toolkit marked every tool as `strict` before, and now sets it the same way as the OpenAI toolkit, so LiteLLM tools that the OpenAI toolkit already sent as non-strict, such as those for functions with a `STRUCT` or `DATE` parameter, are now sent with `strict: false` too. Tools for other functions are unchanged.
- Fixed every toolkit failing with `PydanticSchemaGenerationError: Unable to generate pydantic-core schema for <class 'unitycatalog.ai.core.types.Variant'>` for a `DatabricksFunctionClient` function with a `VARIANT` parameter, also when the `VARIANT` is inside an `ARRAY`, a `MAP` or a `STRUCT`. This affected the OpenAI, Anthropic, LangChain, LlamaIndex, CrewAI, AutoGen, DSPy, LiteLLM and Gemini integrations, and a `catalog.schema.*` function name failed for the whole schema when it matched such a function. `Variant` can now be used as a pydantic field type. It accepts any value that `Variant.validate` accepts, so the tool schema declares a `VARIANT` parameter without a type, and the OpenAI tool for such a function is not strict. For Gemini, only the tool building is fixed: the `VARIANT` property has no type, which the Gemini API's `Schema` requires, so a Gemini call with such a tool may still be rejected.
- Fixed LangChain tools dropping a plain string input, as sent by a classic ReAct agent for `Action Input` or by `tool.invoke("Oslo")`, `run`, `ainvoke` and `arun`. A function with one parameter failed with `Parameter city is required but not provided.`, or ran with the parameter's default value when it had one. The string is now bound to the first parameter and coerced to its type, the same as dict input, so `"5"` for a `LONG` parameter is sent as `5`. Dict input and tool calls are unchanged.
- Fixed wrapped functions failing on every call when a helper passed to `create_wrapped_function` or `create_wrapped_function_async` uses a name that the primary function imports at its start, in a type hint such as `def total(xs: List[int]) -> int`, a default value, a decorator or a base class. The helpers were defined at the top of the stored function body, before any import in the primary function ran, so the helper failed with `NameError: name 'List' is not defined`, or with `UnboundLocalError` when the primary function imports the name, although the function was created without an error. On Python 3.14 type hints alone no longer failed, since annotations are evaluated later there. The helpers are now defined after the `import` and `from ... import` statements that start the primary function's body, each on a line of its own. A helper's decorators, default values, base classes, class-level assignments and annotations can use built-in names that the primary function does not bind, delete or declare `global`, such as with an assignment, an annotation or `except ... as`, the names those imports bind, the primary function's parameters and the helpers listed before it. An annotation that is evaluated when the helper is defined and uses any other name, such as a name the primary function imports later in its body, is stored as a string, as with `from __future__ import annotations`, so that the helper can be defined. These are the parameter and return annotations of a function or a method and the variable annotations of a class body, also under an `if`, `try`, `with`, `for`, `while` or `match` statement in it. A decorator that reads such an annotation when the helper is defined gets the string, and `typing.get_type_hints` needs the name passed in `localns`, on every Python version including 3.14. A helper with the same name as a name that those imports bind now replaces the imported name in the body, where before the import replaced the helper. This applies to `UnitycatalogFunctionClient` and `DatabricksFunctionClient`. A function created before this fix has to be created again to pick it up.
- Fixed LangChain and CrewAI tools sending every parameter the model left out with its tool schema default. The tool schema default is the stored default read as JSON, so a default such as `7`, `true` or `NULL` was sent as its value, and any other default as its text. LangChain tools did this with langchain-core 1.2.5 or later. CrewAI tools did this through `invoke` and `ainvoke` of the structured tool that agents use, and from CrewAI 1.10.0 also through `BaseTool.run`. A string default such as `'v1'` reached the function with its quotes. With `DatabricksFunctionClient` in `serverless` mode or on a SQL warehouse, a function with a SQL expression default such as `current_date()` got the text `current_date()` and failed to cast, and a `STRING` parameter with a default such as `current_user()` got that text instead of the value. The tools now send only the arguments the model passed, as AutoGen tools already do, so the function client applies the defaults. `serverless` mode and the warehouse evaluate expression defaults. `UnitycatalogFunctionClient` and the `local` mode of `DatabricksFunctionClient` read literal defaults, so an omitted argument with the default `'v1'` now reaches the function as `v1`. They do not evaluate expression defaults: with `UnitycatalogFunctionClient` an omitted argument with an expression default still gets its text, and in the `local` mode such an argument now raises a `ValueError` that names the parameter, where before the function got the text. An omitted `DEFAULT NULL` argument is now left out instead of being sent as `None`.
- Fixed `load_function_from_string` (used by `get_function_as_callable` on `UnitycatalogFunctionClient` and `DatabricksFunctionClient`) failing with `NameError` at call time when the source includes module-level imports (such as `from decimal import Decimal` emitted for `DECIMAL` signatures), module-level helper definitions, or self-recursion with `register_function=False`. The compiled module now runs with a single execution namespace backed by a live fallback to the caller's `namespace`, so module-level imports, helpers, and self-references resolve inside the callable without writing those names or `__builtins__` into the caller's `namespace`, while late bindings and load-order-independent references between registered functions continue to work. `global` assignments in the loaded function now stay in its own execution namespace instead of modifying the caller's `namespace`, and once the function has written such a name, later changes to that name in `namespace` are not seen by it.
- Fixed `get_function_as_callable` and `get_function_source` of `UnitycatalogFunctionClient` and `DatabricksFunctionClient` leaving out parameter defaults, so every parameter of the rebuilt function was required. Calling it without an argument that the original function could leave out failed with a `TypeError` such as `greet() missing 1 required positional argument: 'greeting'`, while `execute_function` applied the stored default. The definition now gives each parameter the literal default stored in Unity Catalog, such as `greeting: str = 'Hello'`, `day: datetime.date = datetime.date(2024, 1, 15)`, `amount: Decimal = Decimal('1.10')` or `note: str = None` for `DEFAULT NULL`. A default that has no Python value, such as the SQL expression `current_date()`, a typed literal such as `DATE'2024-01-15'`, a `DATE` or `TIMESTAMP` string that is not in the extended ISO 8601 form, or that has a fraction of other than 3 or 6 digits, `Infinity` and `NaN` for a `DOUBLE` parameter, also inside an `ARRAY` or `MAP`, or a container default whose elements execution would convert, such as a `DATE` string in a `STRUCT`, still leaves that parameter and every parameter before it without a default. A `DECIMAL`, `BINARY`, `DATE` or `TIMESTAMP` default is converted the way `UnitycatalogFunctionClient` converts it for execution, so a `BINARY` default of `'AQI='` gives `b'\x01\x02'`. The default parser that execution uses also changed: a `STRING` default that doubles a quote, such as `'it''s'`, is now read as `it's` instead of `its`, by both clients and in the rebuilt function. A `MAP` default with a key that cannot be a dict key, such as `{[1]: 2}`, still fails execution with `TypeError: unhashable type: 'list'`, and leaves the rebuilt function without defaults.
- Fixed the Gemini `generate_tool_call_messages` running the earlier function calls of a response before failing on a later call that names an unknown tool or a declaration without a Python callable. Every function call is now checked before any runs, and both cases raise a `ValueError` that names the tool. An unknown tool raised `KeyError` before.

### Change Log

- Keep sandbox results from being lost when the parent uses a lot of memory by @maharanay22 in #2218
- Report unreadable sandbox results as failures and tidy up the memory limit docs by @maharanay22 in #2223
- Run OSS function client calls on one event loop so they work from any thread by @maharanay22 in #2242
- Send STRUCT and BINARY tool arguments as JSON values in every integration by @maharanay22 in #2244
- Build Gemini and DSPy tools for functions without parameters by @maharanay22 in #2245
- Leave inaccessible functions out of wildcard toolkits by @maharanay22 in #2320
- Send the function error to the model when a tool call fails by @maharanay22 in #2314
- Send integer arguments of Gemini function calls as int by @maharanay22 in #2310
- Annotate DATE, TIMESTAMP, DECIMAL and INTERVAL so get_function_as_callable and get_function_source load by @maharanay22 in #2322
- Pass LangChain tool arguments named config or run_manager to the function by @maharanay22 in #2343
- Declare Gemini tools by their tool name so same-named functions can be used together by @maharanay22 in #2349
- Keep struct definitions in Anthropic tool input schemas by @maharanay22 in #2345
- Mark parameters without a default as required in tool schemas by @maharanay22 in #2321
- Serialize date, decimal, binary and interval function results for tool calls by @maharanay22 in #2451
- Stop concurrent function calls on one event loop from hanging by @maharanay22 in #2468
- Declare DEFAULT NULL parameters as nullable in tool schemas by @maharanay22 in #2469
- Let Databricks evaluate SQL expression parameter defaults by @maharanay22 in #2471
- Escape control characters in string parameter defaults by @maharanay22 in #2472
- Declare DATE, TIMESTAMP, INTERVAL and DECIMAL Gemini tool parameters as JSON types by @maharanay22 in #2473
- Convert DATE, TIMESTAMP, DECIMAL and BINARY values inside ARRAY, MAP and STRUCT arguments in the OSS function client by @maharanay22 in #2445
- Let libraries imported by sandboxed functions import their own dependencies by @maharanay22 in #2475
- Keep DECIMAL arguments and defaults exact instead of rounding them through float by @maharanay22 in #2470
- Inline struct definitions in DSPy tool schemas by @greglum in #2391
- Escape backslashes and triple quotes in docstrings built by get_function_source by @maharanay22 in #2541
- Ignore the security_context argument CrewAI adds to tool calls by @maharanay22 in #2543
- Turn off OpenAI strict mode for OpenAI and LiteLLM tools with MAP parameters by @maharanay22 in #2542
- Build tools for functions with VARIANT parameters by @maharanay22 in #2544
- Send only the arguments the model passed from LangChain and CrewAI tools by @maharanay22 in #2545
- Share execution namespace when loading Python callables by @greglum in #2582
- Keep parameter defaults in get_function_as_callable and get_function_source by @maharanay22 in #2546

## Unity Catalog AI 0.4.0

The 0.4.0 release of Unity Catalog AI includes a new framework integration, LangChain v1 compatibility, expanded Databricks client options, and dependency/security improvements.

### Artifacts in this release

- [unitycatalog-ai](https://pypi.org/project/unitycatalog-ai/0.4.0/)
- [unitycatalog-langchain](https://pypi.org/project/unitycatalog-langchain/0.4.0/)
- [unitycatalog-openai](https://pypi.org/project/unitycatalog-openai/0.4.0/)

### Major Changes

- **Warehouse ID Support in DatabricksFunctionClient**: For workspaces where serverless compute is unavailable or restricted, `DatabricksFunctionClient` now accepts an optional `warehouse_id` parameter to dispatch function execution via the Statement Execution API. Serverless remains the default and recommended execution path.

- **Python 3.10+ Required**: The minimum supported Python version has been raised to 3.10, as Python 3.9 has reached end-of-life.

### Bug Fixes

- Fixed Gemini toolkit test failures.
- Fixed LangGraph integration test failures.
- Fixed OSS client function creation edge cases.
- Fixed an issue where the pandas import was incorrectly declared as a top-level dependency.

### Change Log

- Dspy integration with AI functions by @puneet-jain159 in #1063
- Update DSPy README and code examples by @BenWilson2 in #1157
- LangChain v1 compatibility for `unitycatalog-langchain` by @bbqiu in #1120
- Update Python version requirements and integration tests for AI Functions by @puneet-jain159 in #1065
- Add `warehouse_id` support to `DatabricksFunctionClient` by @smurching in #1428
- Security: add version bounds to `ai/core` Python deps by @serena-ruan in #1457
- Fix `unitycatalog-ai` dependency (remove redundant pydantic check, move pandas import) by @serena-ruan in #1519
- Pin litellm version by @BenWilson2 in #1427
- Set maximum version of `databricks-connect` for Databricks integration by @aravind-segu in #1062
- Fix Gemini toolkit test by @emmanuelferdman in #1024
- Fix LangGraph test by @serena-ruan in #1014
- Migrate UCAI workflows to uv with pinned deps by @serena-ruan in #1467
- Bump version and prepare for 0.4.0 release by @serena-ruan in #1514
- Bump `unitycatalog-langchain` and `unitycatalog-openai` package versions by @serena-ruan in #1515

## Unity Catalog AI 0.3.1

The 0.3.1 release of Unity Catalog AI includes important bug fixes, improved error handling, and enhanced reliability for function execution and client connections.

### Bug Fixes and Improvements

- 🔧 **Improved Function Client Defaults**: Fixed default client configuration in `get_uc_function_client` to automatically set up DatabricksFunctionClient when Databricks environment is available, eliminating unnecessary warnings during toolkit initialization.

- 🛡️ **Enhanced SQL NULL Handling**: Improved handling of SQL NULL default parameters in both Databricks and OSS clients, ensuring proper validation and execution when NULL values are used as function parameter defaults.

- 🔄 **Better Connection Recovery**: Enhanced retry handling logic for DatabricksFunctionClient with improved session expiration detection patterns, including support for `INVALID_HANDLE` errors and more robust reconnection notifications.

- 🐞 **Smarter Spark Session Management**: Optimized Spark session creation to only initialize when needed - sessions are now created on-demand for function creation rather than during client initialization in local execution mode.

- 📋 **Improved Error Messages**: Added better error handling for Pydantic validation errors with user-friendly messages, particularly for SQL NULL parameter issues and type validation failures.

- 🔧 **Dependency Version Updates**: Set maximum version constraint for `databricks-connect` to `<16.4` to ensure compatibility with serverless compute environments.

- 📚 **Enhanced Documentation**: Added comprehensive development loop tutorial notebook and updated integration documentation with corrected examples and improved usage patterns.

### Technical Improvements

- Function execution now returns native Python types instead of string-wrapped values for better type consistency
- Improved function parameter default processing with better JSON parsing fallback mechanisms  
- Enhanced retry mechanisms with exponential backoff for session expiration scenarios
- Better separation of concerns between execution modes and client initialization
- Streamlined toolkit creation process with automatic client detection

### Change log

- Set default client in get_uc_function_client by @serena-ruan and @BenWilson2 in #940
- Add Unity Catalog AI client devloop tutorial by @BenWilson2 in #950
- Add notification for successful serverless endpoint reconnection in Unity Catalog AI client by @BenWilson2 in #951
- Unity Catalog AI client handling of SQL NULL default parameters by @BenWilson2 in #952
- Update match coverage for serverless endpoint unavailability for DatabricksFunctionClient by @BenWilson2 in #953
- Remove string wrapping from function clients return values by @BenWilson2 in #958
- Improve retry handling logic for DatabricksFunctionClient by @BenWilson2 in #961
- Fix incorrect function execution call in documentation by @BenWilson2 in #969
- Only create Spark session in serverless mode by @serena-ruan in #998
- Set maximum version of databricks-connect for Databricks integration by @smurching in #1011
- Fix OSS client create function handling when function doesn't exist by @serena-ruan in #1012

## Unity Catalog AI 0.3.0

The 0.3.0 release of Unity Catalog AI includes several usability improvements, a safer function execution mode, features that expand the functionality of versatile function usage and enhancements to aid in more flexible composition of complex functions.

### Major Changes

- 🛡️ **Enhanced Security**: Functions now execute in a safer Process pool by default (using `'sandbox'` `execution_mode`), replacing the original main process implementation. This allows for timeout restrictions, CPU resource limitations, and blocks modules that access system resources. The legacy mode remains available via the `'local'` `execution_mode` parameter within the client constructor.

- 🐞 **Developer-Friendly Debugging**: A new development-only execution mode for `DatabricksFunctionClient` enables local subprocess execution with runtime protection and timeout controls. While not for production use, this simplifies debugging and rapid iteration without requiring serverless cluster execution. Configure by changing the `execution_mode` from `'serverless'` to `'local'`.

- 🔌 **Streamlined Integration in Databricks**: When using integration packages (e.g., `unitycatalog-openai`) with a `UCFunctionToolkit` instance, you no longer need to explicitly declare a `DatabricksFunctionClient` within the toolkit interface when a serverless connection is available and the ability to create a `WorkspaceClient` is met. A default connection will be established using standard credentials unless custom configuration is required.

- 🔄 **Improved Connection Reliability**: Fixed credential refresh issues in the `DatabricksFunctionClient`, including the 24-hour cluster idle time error. Connections to inactive serverless compute instances now robustly reacquire authentication credentials.

- 🧩 **Python Callable Access**: New `get_function_as_callable` APIs allow retrieval of UC-registered Python functions as direct Python callables, significantly improving developer productivity when testing, debugging, and validating complex functions.

- 🔍 **Function Source Inspection**: Added `get_function_source` APIs to retrieve UC Python function definitions as strings, enabling easier inspection, debugging, modification, and reuse of existing functions.

- 🤫 **Warning Suppression**: The persistent Pydantic V2 warning from LangChain API calls has been silenced.

### Change log

- Enable the ability to define a `UCFunctionToolkit` instance when a Databricks compute environment is available that will use the default serverless connection configuration if a client instance is not supplied to the constructor by @BenWilson2 in #938
- Remove the included and outdated external `asyncio` package from the build files which causes issues with Python 3.13 by @BenWilson2 in #937
- Address invoker access rights in the DatabricksFunctionClient by @aravind-segu in #933
- Bridge the Workspace client configuration to the Databricks Connect interface by @aravind-segu in #930
- Add support for safer local function execution in Unity Catalog and add a development-mode local execution mode for Databricks clients by @BenWilson2 in #925
- Silence the LangChain pydantic version warning by @BenWilson2 in #927
- Fix an issue where a connection to a serverless compute instance would not properly refresh client credentials and would not recover from a terminated instance by @BenWilson2 in #918
- Remove the explicit version pinning for the databricks-connect dependency by @BenWilson2 in #928
- Fix an issue in the toolkit creation example where a client definition was missing by @avriiil in #915
- Add functionality for callable retrieval as a string definition from a registered UC Python function by @BenWilson2 in #912
- Fix the toolkit instantiation example for LlamaIndex within the documentation usage guide by @BenWilson2 in #906
- Fix the documentation guide sidebar to properly display all package integrations by @BenWilson2 in #900
- Update links in the documentation to point to the correct notebooks within the repository by @avriiil in #894

## Unity Catalog AI 0.2.0

The 0.2.0 release of Unity Catalog AI brings some exciting new functionality for using Unity Catalog for GenAI function execution.

### Major Changes

- [unitycatalog-autogen](https://pypi.org/project/unitycatalog-autogen) has been overhauled to support the new `0.4.x` overhaul of [AutoGen](https://www.microsoft.com/en-us/research/project/autogen/). Support for earlier versions of the `autogen` or `pyautogen` packages has been dropped. To read more about what this reimagining of the library is all about and to learn how to migrate to the new APIs, see [this post](https://www.microsoft.com/en-us/research/blog/autogen-v0-4-reimagining-the-foundation-of-agentic-ai-for-scale-extensibility-and-robustness/).
- [unitycatalog-gemini](https://pypi.org/project/unitycatalog-gemini) has been released. You can now use Unity Catalog functions as tools when interfacing with Gemini models that support tool calling.
- [unitycatalog-litellm](https://pypi.org/project/unitycatalog-litellm) has been released. You can now interface with the universal common interface of LiteLLM to pass tool usage definitions to integrated providers in LiteLLM that support tool calling.
- New APIs have been added for function wrapping. This change eliminates the need for making multiple copies of utility functions that need to be embedded in your Unity Catalog functions, greatly simplifying the devloop for authoring. See the documentation for examples on how to use these new APIs!
- The Databricks Unity Catalog Client now only supports serverless endpoints using dbconnect for all CRUD and execution APIs. This change aims to simpilfy the usage of the client APIs and to reduce latency in cold start scenarios.
- Support for `requirements`, `environment_version` and `Variant` type have been added to the Databricks client. Ensure that the runtime that you are using supports these features to leverage the power of dependency management and JSON-like inputs and outputs to your functions.

### Change log

- Fix an issue with default parameter value handling during function execution and permit handling of default `NULL` and boolean SQL values by @BenWilson2 in #896
- Add documentation for `unitycatalog-gemini` and `unitycatalog-litellm` by @BenWilson2 in #881 and #888
- Add support for declaring both `dependencies` and `environment_version` when creating functions in Databricks, allowing for additional PyPI packages to be included when executing your functions by @BenWilson2 in #862
- Add support for function wrapping in new client APIs by @BenWilson2 in #885
- Adjust the frequency of warnings associated with endpoint execution of functions by @BenWilson2 in #880
- Documentation cleanup by @BenWilson2 in #886
- Add support for `Variant` types in Databricks Unity Catalog Client by @BenWilson2 in #889
- Introduce the `unitycatalog-litellm` integration that permits tool usage with supported LLMs when using the LiteLLM package by @micheal-berk in #699
- Remove support for non-serverless workspace endpoints within the Databricks Client to simplify API usage by @BenWilson2 in #873
- Add support for retriever-based functions having a native integration with MLflow tracing by @annzhang-db in #861
- Correct issues with the `anthropic` test suites to ensure that API signatures with citation references are covered by the integration by @BenWilson2 in #865
- Introduce the `unitycatalog-gemini` integration that permits tool usage with Google Gemini endpoints by @puneet-jain159 in #808
- Add a cache invalidator to the function cache in the Unity Catalog Client to support a more seamless devloop by @BenWilson2 in #853
- Refactor the `AutoGen` integration in `unitycatalog-autogen` to work with versions 0.4.0 and later by @BenWilson2 in #852 and #875
- Fix integration tests for retriever tracing integration by @serena-ruan in #854 and #860
- Update `AutoGen` documentation and build files to target the official Microsoft Research supported package by @BenWilson2 in #813 and #843
- Update the `CrewAI` integration to support new API arguments for tool calling by @BenWilson2 in #825
- Fix an issue with the `list_functions` API to allow returning function metadata for users that do not have access to the underlying function definition by @serena-ruan in #804

## Unity Catalog AI 0.1.0

We are excited to announce the initial release of Unity Catalog AI! This initial release covers the following features and packages.

Packages included in this release:

- [unitycatalog-ai](https://pypi.org/project/unitycatalog-ai/) - the core client package for function CRUD operations and execution of functions as GenAI tools.
- [unitycatalog-langchain](https://pypi.org/project/unitycatalog-langchain/) - Integration package that allows for using UC functions as tools within [LangChain](https://github.com/langchain-ai/langchain) and [LangGraph](https://github.com/langchain-ai/langgraph).
- [unitycatalog-llamaindex](https://pypi.org/project/unitycatalog-llamaindex/) - Integration package for using UC functions as Agent tools within [LlamaIndex](https://github.com/run-llama/llama_index).
- [unitycatalog-openai](https://pypi.org/project/unitycatalog-openai/) - Integration package to utilize tool calling functionality with the [OpenAI SDK](https://github.com/openai/openai-python).
- [unitycatalog-anthropic](https://pypi.org/project/unitycatalog-anthropic/) - Integration package to allow Claude models to use UC functions as tools with the [Anthropic SDK](https://github.com/anthropics/anthropic-sdk-python).
- [unitycatalog-crewai](https://pypi.org/project/unitycatalog-crewai/) - Integration package for Crew usage of UC functions as tools within [CrewAI](https://github.com/crewAIInc/crewAI).
- [unitycatalog-autogen](https://pypi.org/project/unitycatalog-autogen/) - Integration package for the use of UC functions within [AutoGen](https://github.com/microsoft/autogen).

### Unity Catalog Functions Client

The `unitycatalog-ai` package contains the interface for connecting to either a Unity Catalog server or a managed Databricks Unity Catalog service.
With this library, you can:

- Create Catalogs and Schemas
- List and Delete Unity Catalog Functions
- Create Unity Catalog functions from Python Callable definitions
- Execute a Unity Catalog Function

The client that is created within this package is used within the integration packages listed below to retrieve and execute tool calls from GenAI applications.

### Integration Packages

The initial release of the integration packages allows for seamless definition of GenAI tools within agent code for GenAI applications. The unified `UCFunctionToolkit` interface is identical among all of them, providing a unified tool definition interface that will interact with each of the integrated libraries without any complex tool handling code required.

### Change log

- Adjust logic for `list_functions` to support metadata-only queries by @serena-ruan in #804
- Refine tutorials and README files for initial release by @BenWilson2 in #797
- Add integration tests for each library integration to utilize a running UC server by @BenWilson2 in #790, #789, #788
- Add catalog and schema create utility methods to the functions clients by @BenWilson2 in #765
- Update the `unitycatalog-ai` README for connection guidance using the official `unitycatalog-client` SDK by @BenWilson2 in #775
- Increase the default byte limit for returned values from function calls to support large return payloads by @serena-ruan in #760
- Add support for the Unity Catalog client to use the `unitycatalog-client` SDK by @BenWilson2 in #748
- Add end-to-end Jupyter Notebook tutorials by @BenWilson2 in #763
- Add LlamaIndex integration tests by @BenWilson2 in #741
- Update pyproject.toml configurations to support additional package installation options by @BenWilson2 in #737
- Add Unity Catalog AI documentation to the Unity Catalog docs by @BenWilson2 in #625
- Fix an issue with the CrewAI integration suite by @serena-ruan in #746
- Add warnings to insufficiently annotated function creation when using SQL body statements to create functions by @BenWilson2 in #726
- Add end-to-end examples of integrations when using Databricks managed Unity Catalog by @serena-ruan in #691
- Address Spark Session issues when running function execution on Databricks by @serena-ruan in #724
- Fix a bug with function information validation by @serena-ruan in #700
- Add usage warnings for externally created functions that do not have appropriate function comments for GenAI usage by @BenWilson2 in #690
- Fix a bug with parsing string inputs when executing a function on Databricks serverless warehouses by @serena-ruan in #689
- Add support for CrewAI as a library integration by @michael-berk in #633
- Add support for AutoGen as a library integration by @puneet-jain159 in #644
- Adjust the sanitization logic of input parameters for function execution to only apply locally by @BenWilson2 in #674
- Fix flaky integration suites by @BenWilson2 in #664
- Add escape sequences for parameter inputs that are code blocks (GenAI-generated code execution) by @BenWilson2 in #660
- Add function names to tool definitions by @serena-ruan in #658
- Relocate integration suites to ai directory by @BenWilson2 in #663
- Add support for UC function execution with parameter-less function calls by @serena-ruan in #661
- Add tutorials for Anthropic and LlamaIndex by @BenWilson2 in #653
- Refactor to migrate to the ai directory by @BenWilson2 in #652
- Convert unitycatalog-ai and all integrations to be namespace packages by @BenWilson2 in #643
- Add notebook examples for OpenAI and LangChain integrations by @serena-ruan in #627
- Add client retry logic for Databricks function Client by @BenWilson2 in #626
- Add integration suites for LlamaIndex by @BenWilson2 in #615
- Add support for Anthropic as an integration package by @BenWilson2 in #614
- Enhance docstring parsing for Python callable metadata parsing by @BenWilson2 in #612
- Add support for OpenAI as an integration package by @serena-ruan in #611
- Add support for LangChain as an integration package by @serena-ruan in #610
- Add function utilies, callable utilities, and refactor for CI setup by @serena-ruan, @BenWilson2 in #605, #606, #609
- Add support for defining a Python callable to create a UC function by @BenWilson2 in #577
- Add support for executing functions on Databricks by @serena-ruan in #578
- Add client tests for Databricks by @serena-ruan in #538
- Add client utilities for Databricks by @serena-ruan in #537
- Implement core client library for Databricks by @serena-ruan in #536
