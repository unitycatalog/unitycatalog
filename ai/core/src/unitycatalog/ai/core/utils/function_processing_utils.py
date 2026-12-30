import ast
import base64
import datetime
import decimal
import inspect
import json
import logging
import os
import re
from dataclasses import dataclass
from hashlib import md5
from io import StringIO
from typing import Annotated, Any, Callable, Dict, List, Optional, Set, Tuple, Union

from pydantic import BaseModel, BeforeValidator, Field, PlainSerializer, create_model
from pydantic.json_schema import GenerateJsonSchema
from pydantic_core import to_jsonable_python

from unitycatalog.ai.core.utils.callable_utils import ServiceCredential
from unitycatalog.ai.core.utils.config import JSON_SCHEMA_TYPE, UC_LIST_FUNCTIONS_MAX_RESULTS
from unitycatalog.ai.core.utils.pydantic_utils import (
    PydanticField,
    PydanticFunctionInputParams,
    PydanticType,
    handle_pydantic_validation_errors,
)
from unitycatalog.ai.core.utils.type_utils import (
    UC_DEFAULT_VALUE_TO_PYTHON_EQUIVALENT_MAPPING,
    UC_TYPE_JSON_MAPPING,
    encode_nested_bytes,
)
from unitycatalog.ai.core.utils.validation_utils import FullFunctionName

_logger = logging.getLogger(__name__)


class UnsupportedTypeError(TypeError):
    """Raised when a Unity Catalog type can't be mapped to a tool parameter type."""


# Models of parameters and STRUCT fields have each name as the alias of its field, so that a
# model dump uses the Unity Catalog names. `serialize_by_alias` takes effect from pydantic 2.11.
FIELD_ALIAS_CONFIG = {"serialize_by_alias": True}


def pydantic_field_name(name: str, used: Set[str]) -> str:
    """
    Returns the pydantic field name for the parameter or STRUCT field `name`, which is its alias.
    Pydantic rejects names that start with an underscore and names of `BaseModel` members such
    as `model_dump`, and reads `model_config` as the model's configuration, so those fields get
    another name. The name is not in `used`, and it is added to `used`, so that two names do not
    share a field.
    """
    if not name.startswith("_") and not (name.startswith("model_") and hasattr(BaseModel, name)):
        return name
    field_name = f"field_{name.lstrip('_')}"
    while field_name in used or hasattr(BaseModel, field_name):
        field_name += "_"
    used.add(field_name)
    return field_name


def uc_type_json_to_pydantic_type(
    uc_type_json: Union[str, Dict[str, Any]], strict: bool = False
) -> PydanticType:
    """
    Convert Unity Catalog type json to Pydantic type.

    For simple types, the type json is a string representing the type name. For example:
        "STRING" -> str
        "INTEGER" -> int
    For complex types, the type json is a dictionary representing the type. For example:
        {"type": "array", "elementType": "STRING", "containsNull": true} -> List[Optional[str]]

    Args:
        uc_type_json: The Unity Catalog function input parameter type json.
        strict: Whether the type strictly follows the JSON schema type.
            Used for the OpenAI and LiteLLM strict flag.

    Returns:
        PydanticType:
            pydantic_type: The python type or Pydantic type.
            strict: Whether the type strictly follows the JSON schema type.
                Used for the OpenAI and LiteLLM strict flag.
    """
    if isinstance(uc_type_json, str):
        type_name = uc_type_json.upper()
        if type_name.startswith(("CHAR(", "VARCHAR(")):
            type_name = "STRING"
        if type_name in UC_TYPE_JSON_MAPPING:
            pydantic_type = Union[UC_TYPE_JSON_MAPPING[type_name]]
        # the type text contains the precision and scale
        elif type_name.startswith("DECIMAL"):
            pydantic_type = Union[decimal.Decimal, float]
        # python timedelta is only accepted for DAY TO SECOND, other intervals are SQL literal strings
        elif type_name.startswith("INTERVAL "):
            type_name = "STRING"
            pydantic_type = str
        else:
            raise UnsupportedTypeError(
                f"Type {uc_type_json} is not supported. Supported "
                f"types are: {UC_TYPE_JSON_MAPPING.keys()}"
            )
        if type_name == "BINARY":
            pydantic_type = Annotated[
                pydantic_type,
                BeforeValidator(_decode_base64_text),
                PlainSerializer(encode_nested_bytes, return_type=str, when_used="json"),
            ]
        if type_name not in JSON_SCHEMA_TYPE:
            strict = False
    elif isinstance(uc_type_json, dict):
        type_ = uc_type_json["type"]
        if type_ == "array":
            element_pydantic_type = uc_type_json_to_pydantic_type(
                uc_type_json["elementType"], strict=strict
            )
            strict = strict and element_pydantic_type.strict
            element_type = element_pydantic_type.pydantic_type
            if uc_type_json["containsNull"]:
                element_type = Optional[element_type]
            pydantic_type = Union[List[element_type], Tuple[element_type, ...]]
        elif type_ == "map":
            key_type = uc_type_json["keyType"]
            if key_type != "string":
                raise UnsupportedTypeError(
                    f"Only support STRING key type for MAP but got {key_type}."
                )
            value_pydantic_type = uc_type_json_to_pydantic_type(uc_type_json["valueType"])
            # OpenAI strict mode needs additionalProperties false, which rules out free-form keys.
            strict = False
            value_type = value_pydantic_type.pydantic_type
            if uc_type_json["valueContainsNull"]:
                value_type = Optional[value_type]
            pydantic_type = Dict[str, value_type]
        elif type_ == "struct":
            fields = {}
            names = {field["name"] for field in uc_type_json["fields"]}
            for field in uc_type_json["fields"]:
                field_pydantic_type = uc_type_json_to_pydantic_type(field["type"])
                strict = strict and field_pydantic_type.strict
                field_type = field_pydantic_type.pydantic_type
                comment = field.get("metadata", {}).get("comment")
                default = ...
                if field.get("nullable"):
                    field_type = Optional[field_type]
                    default = None
                fields[pydantic_field_name(field["name"], names)] = (
                    field_type,
                    Field(default=default, description=comment, alias=field["name"]),
                )
            uc_type_json_str = json.dumps(uc_type_json, sort_keys=True)
            type_hash = md5(uc_type_json_str.encode(), usedforsecurity=False).hexdigest()[:8]
            pydantic_type = create_model(
                f"Struct_{type_hash}", **fields, __config__=FIELD_ALIAS_CONFIG
            )
        else:
            raise UnsupportedTypeError(f"Type {type_} is not supported.")
    else:
        raise TypeError(f"Unknown type {uc_type_json}.")
    return PydanticType(pydantic_type=pydantic_type, strict=strict)


def get_tool_name(func_name: str) -> str:
    # OpenAI has constriant on the function name:
    # Must be a-z, A-Z, 0-9, or contain underscores and dashes, with a maximum length of 64.
    full_func_name = FullFunctionName.validate_full_function_name(func_name)
    tool_name = full_func_name.to_tool_name()
    if len(tool_name) > 64:
        _logger.warning(
            f"Function name {tool_name} is too long, truncating to 64 characters {tool_name[-64:]}."
        )
        return tool_name[-64:]
    return tool_name


def construct_original_function_name(tool_name: str) -> str:
    """
    Args:
        tool_name: The tool name in the form of `catalog__schema__function`.
            It's the tool name converted by `get_tool_name` function.

    Note:
        This only works if catalog, schema and function names in the
        original function name don't include `__` and the total length
        of the original function name is less than 64 characters.

    Returns:
        Original function name in the form of `catalog.schema.function`.
    """
    parts = tool_name.split("__")
    if len(parts) != 3:
        raise ValueError(f"Invalid tool name: {tool_name}")
    return ".".join(parts)


def process_function_names(
    function_names: List[str],
    tools_dict: Dict[str, Any],
    client,
    uc_function_to_tool_func: Callable,
    **kwargs,
) -> Dict[str, Any]:
    """
    Process function names and update the tools dictionary.
    Iterates over the provided function names, converts them into tool instances
    using the provided conversion function, and updates the `tools_dict`.
    Handles wildcard function names (e.g., function name ending with '*') by
    listing all functions in the specified catalog and schema.
    Args:
        function_names (List[str]): A list of function names to process.
        tools_dict (Dict[str, Any]): A dictionary to store the tool instances.
        client: The client used to list functions.
        uc_function_to_tool_func (Callable): A function that converts a UC function
            into a tool instance, or returns None to leave the function out, for example
            when the client cannot access it. This function should accept kwargs only to
            make sure the parameters are passed correctly.
        **kwargs: Additional keyword arguments to pass to the conversion function for
            tool framework-specific configuration.
    Returns:
        Dict[str, Any]: The updated tools dictionary.
    """
    max_results = int(
        os.environ.get("UC_LIST_FUNCTIONS_MAX_RESULTS", UC_LIST_FUNCTIONS_MAX_RESULTS)
    )
    for name in function_names:
        if name not in tools_dict:
            full_func_name = FullFunctionName.validate_full_function_name(name)
            if full_func_name.function == "*":
                token = None
                # functions with BROWSE permission should not be included since this
                # function should include only the functions that can be executed
                list_kwarg = (
                    {"include_browse": False}
                    if "include_browse" in inspect.signature(client.list_functions).parameters
                    else {}
                )
                while True:
                    functions = client.list_functions(
                        catalog=full_func_name.catalog,
                        schema=full_func_name.schema,
                        max_results=max_results,
                        page_token=token,
                        **list_kwarg,
                    )
                    # TODO: get functions in parallel
                    for f in functions:
                        if f.full_name not in tools_dict:
                            try:
                                tool = uc_function_to_tool_func(
                                    function_name=f.full_name, client=client, **kwargs
                                )
                            except UnsupportedTypeError as e:
                                _logger.warning(f"Skipping function {f.full_name}: {e}")
                                continue
                            if tool:
                                tools_dict[f.full_name] = tool
                    token = functions.token
                    if token is None:
                        break
            else:
                tool = uc_function_to_tool_func(function_name=name, client=client, **kwargs)
                # Skip adding this tool if this function returns None
                if tool:
                    tools_dict[name] = tool
    return tools_dict


def is_null_default(parameter_default: Optional[str]) -> bool:
    """
    Returns whether a parameter default is the SQL NULL literal, in any case and with any padding.
    """
    return parameter_default is not None and parameter_default.strip().upper() == "NULL"


def _parse_parameter_default(parameter_default: str, type_name: Any = None) -> Any:
    """
    Parse a stored ``parameter_default`` string into its Python value.

    This is the one parser for stored defaults: the execution path
    (``process_function_parameter_defaults``) and the tool-schema path
    (``param_info_to_pydantic_type``) both use it, so a parameter's default
    means the same thing in the tool schema as it does at call time.
    ``type_name`` is the parameter's Unity Catalog type name, which the
    DECIMAL and doubled-quote STRING forms need to be told apart from
    plain numbers and adjacent string literals.

    Only the following stored forms are parsed:

    - ``NULL`` (any case), which returns None, and the names in
      ``UC_DEFAULT_VALUE_TO_PYTHON_EQUIVALENT_MAPPING`` (``TRUE`` and
      ``FALSE``).
    - Spark SQL binary literals (``X'<hex>'``), which return bytes;
      odd-length hex follows Spark's rule and is read as if a 0 were
      prepended.
    - Spark SQL day-time interval literals
      (``INTERVAL '[+|-]d h:m:s[.ffffff]' DAY TO SECOND``), which return
      a ``datetime.timedelta``.
    - DECIMAL defaults, which return an exact ``decimal.Decimal``, and
      STRING defaults that escape a quote by doubling it (``'it''s'``).
    - Python literals accepted by ``ast.literal_eval``, then JSON
      values accepted by ``json.loads``.

    Any other text is returned unchanged, as the raw string.
    """
    default_str = parameter_default.strip()
    upper_str = default_str.upper()
    # NB: Pydantic requires a NoneType definition to be explicitly set directly. If retrieving
    # this type from a lookup mapping (as is done with True / False as registered in
    # UC_DEFAULT_VALUE_TO_PYTHON_EQUIVALENT_MAPPING), it will not be recognized
    # as a NoneType properly.
    if upper_str == "NULL":
        return None
    elif upper_str in UC_DEFAULT_VALUE_TO_PYTHON_EQUIVALENT_MAPPING:
        return UC_DEFAULT_VALUE_TO_PYTHON_EQUIVALENT_MAPPING[upper_str]
    elif upper_str.startswith("X'") and default_str.endswith("'") and len(default_str) > 2:
        # Spark SQL binary literal (X'<hex>'), the form format_default_value
        # writes for bytes defaults; ast.literal_eval cannot parse it.
        try:
            hex_str = default_str[2:-1]
            if len(hex_str) % 2:
                # Spark prepends a 0 to odd-length hex literals
                # (X'123' parses as X'0123'); bytes.fromhex needs
                # an even number of digits, so match Spark's rule.
                hex_str = "0" + hex_str
            return bytes.fromhex(hex_str)
        except ValueError:
            return default_str
    elif (
        upper_str.startswith("INTERVAL")
        and (interval := _parse_day_time_interval_literal(default_str)) is not None
    ):
        # Spark SQL day-time interval literal (INTERVAL '...' DAY TO SECOND),
        # the form format_default_value writes for timedelta defaults;
        # ast.literal_eval and json.loads cannot parse it.
        return interval
    elif (decimal_default := _parse_decimal_default(type_name, default_str)) is not None:
        return decimal_default
    elif (quoted_default := _parse_doubled_quote_string(type_name, default_str)) is not None:
        return quoted_default
    else:
        try:
            return ast.literal_eval(default_str)
        except (ValueError, SyntaxError):
            try:
                return json.loads(default_str)
            except json.JSONDecodeError:
                return default_str


def param_info_to_pydantic_type(param_info: Any, strict: bool = False) -> PydanticField:
    """
    Convert Unity Catalog function parameter information to Pydantic type.

    Args:
        param_info: The Unity Catalog function parameter information.
            It must be either databricks.sdk.service.catalog.FunctionParameterInfo or
            unitycatalog.types.function_info.InputParamsParameter object.
        strict: Whether the type strictly follows the JSON schema type.
            Used for the OpenAI and LiteLLM strict flag.
    """
    if not isinstance(param_info, supported_param_info_types()):
        raise TypeError(f"Unsupported parameter info type: {type(param_info)}")
    if param_info.type_json is None:
        raise ValueError(f"Parameter type json is None for parameter {param_info.name}.")
    type_json = json.loads(param_info.type_json)
    nullable = type_json.get("nullable")
    pydantic_type = uc_type_json_to_pydantic_type(type_json["type"], strict=strict)
    pydantic_field_type = pydantic_type.pydantic_type
    default = None
    description = param_info.comment or ""
    if param_info.parameter_default is not None:
        # Note: DEFAULT is supported for LANGUAGE SQL only.
        # Build the schema default with the same parser as execution, so the
        # schema default is the value a call would actually use.
        default = _parse_parameter_default(param_info.parameter_default, param_info.type_name)
        if is_null_default(param_info.parameter_default):
            pydantic_field_type = Optional[pydantic_field_type]
        description = f"{description} (Default: {param_info.parameter_default})"
    elif nullable:
        pydantic_field_type = Optional[pydantic_field_type]
    return PydanticField(
        pydantic_type=pydantic_field_type,
        description=description,
        default=default,
        strict=pydantic_type.strict,
    )


class _FunctionInputParamsJsonSchema(GenerateJsonSchema):
    """
    JSON schema generator for generated function-input models.

    Bytes defaults are encoded with standard-alphabet base64, the
    representation the execution path decodes (``base64.b64decode``
    with ``validate=True``) and that ``model_dump(mode="json")``
    produces for BINARY fields. Pydantic's own default encoding is
    UTF-8 text, which corrupts non-UTF-8 defaults and raises
    ``UnicodeDecodeError`` on some of them, so the encoding is applied
    here, where the default is still a Python value; the model's own
    serialization is untouched.
    """

    def encode_default(self, dft: Any) -> Any:
        return super().encode_default(encode_nested_bytes(dft))


class _FunctionInputParamsModel(BaseModel):
    """Base class for generated function-input models."""

    @classmethod
    def model_json_schema(cls, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        kwargs.setdefault("schema_generator", _FunctionInputParamsJsonSchema)
        return super().model_json_schema(*args, **kwargs)


def generate_function_input_params_schema(
    function_info: Any, strict: bool = False
) -> PydanticFunctionInputParams:
    """
    Generate a Pydantic model based on a Unity Catalog function information.

    Args:
        function_info: The Unity Catalog function information.
            It must either be databricks.sdk.service.catalog.FunctionInfo or
            unitycatalog.types.function_info.FunctionInfo object.
        strict: Whether the type strictly follows the JSON schema type.
            Used for the OpenAI and LiteLLM strict flag.

    Returns:
        PydanticFunctionInputParams:
            pydantic_model: The Pydantic model representing the function input parameters.
            strict: Whether the type strictly follows the JSON schema type.
                Used for the OpenAI and LiteLLM strict flag.
    """
    if not isinstance(function_info, supported_function_info_types()):
        raise TypeError(f"Unsupported function info type: {type(function_info)}")
    params_name = (
        f"{function_info.catalog_name}__{function_info.schema_name}__{function_info.name}__params"
    )
    if function_info.input_params is None:
        return PydanticFunctionInputParams(pydantic_model=create_model(params_name), strict=strict)
    param_infos = function_info.input_params.parameters
    if param_infos is None:
        raise ValueError("Function input parameters are None.")
    fields = {}
    names = {param_info.name for param_info in param_infos}
    for param_info in param_infos:
        pydantic_field = param_info_to_pydantic_type(param_info, strict=strict)
        strict = strict and pydantic_field.strict
        # Required without a default, the same rule validate_input_params applies at call time.
        default = ... if param_info.parameter_default is None else pydantic_field.default
        fields[pydantic_field_name(param_info.name, names)] = (
            pydantic_field.pydantic_type,
            Field(default=default, description=pydantic_field.description, alias=param_info.name),
        )
    model = create_model(
        params_name,
        __base__=_FunctionInputParamsModel,
        __config__={**FIELD_ALIAS_CONFIG, "extra": "forbid"},
        **fields,
    )

    return PydanticFunctionInputParams(pydantic_model=model, strict=strict)


def _decode_base64_text(value: Any) -> Any:
    """
    Decodes the base64 text that an LLM sends for a BINARY parameter, so the model holds the bytes.
    Bytes passed in are kept as they are.
    """
    return base64.b64decode(value, validate=True) if isinstance(value, str) else value


def to_tool_call_parameters(arguments: Dict[str, Any]) -> Dict[str, Any]:
    """
    Returns the JSON values to send to `execute_function` for the arguments of a tool call. Bytes
    and bytearrays, also inside lists, tuples and dicts, become base64 text, the form that a model
    sends for a BINARY value. Other values are converted with `to_jsonable_python`, falling back to
    their string form, so a pydantic model is sent in its JSON form, where the BINARY fields of a
    tool's schema are base64 text too. A `bytes` field of another pydantic model is sent as pydantic
    serializes it, which is UTF-8 text, so bytes that are not UTF-8 raise a `UnicodeDecodeError`.
    """
    return {
        name: to_jsonable_python(encode_nested_bytes(value), fallback=str)
        for name, value in arguments.items()
    }


def supported_param_info_types():
    types = ()
    try:
        from databricks.sdk.service.catalog import FunctionParameterInfo

        types += (FunctionParameterInfo,)
    except ImportError:
        pass

    try:
        from unitycatalog.client.models import FunctionParameterInfo as UCFunctionParameterInfo

        types += (UCFunctionParameterInfo,)
    except ImportError:
        pass

    return types


def supported_function_info_types():
    types = ()
    try:
        from databricks.sdk.service.catalog import FunctionInfo

        types += (FunctionInfo,)
    except ImportError:
        pass
    try:
        from unitycatalog.client.models import FunctionInfo as UCFunctionInfo

        types += (UCFunctionInfo,)
    except ImportError:
        pass

    return types


def process_retriever_output(result: "FunctionExecutionResult") -> List[Dict[str, Any]]:
    """
    Process retriever output from result into mlflow.entities.Document format for tracing.

    Args:
        result: The result of the function execution to be processed.

    Returns:
        Retriever output formatted into a list of Documents.
    """
    if result.format == "CSV":
        import pandas as pd

        df = pd.read_csv(StringIO(result.value))
        if "metadata" in df.columns:
            df["metadata"] = df["metadata"].apply(ast.literal_eval)
        output = df.to_dict(orient="records")
    else:
        value = result.value
        output = ast.literal_eval(value) if isinstance(value, str) else value

    return output


def _execute_uc_function_with_retriever_tracing(
    _execute_uc_function: Callable,
    function_info: "FunctionInfo",
    parameters: Dict[str, Any],
    **kwargs: Any,
) -> "FunctionExecutionResult":
    """
    Executes a UC function with MLflow tracing with span type RETRIEVER enabled. If MLflow cannot
    be imported, the function executes without tracing and logs a warning.

    Args:
        _execute_uc_function (Callable): A function that executes the given UC function.
        function_info (FunctionInfo): Metadata about the UC function to be executed.
        parameters (Dict[str, Any]): Parameters to be passed to the function during execution.
        **kwargs (Any): Additional keyword arguments to be passed to the function.

    Returns:
        Any: The output of the function execution.
    """
    try:
        import mlflow
        from mlflow.entities import SpanType
    except ImportError as e:
        _logger.warn(
            f"Skipping tracing {function_info.full_name} as a retriever because of the following error:\n {e}"
        )
        return _execute_uc_function(function_info, parameters, **kwargs)

    result = None

    @mlflow.trace(name=function_info.full_name, span_type=SpanType.RETRIEVER)
    def execute_retriever(parameters):
        # Set inputs manually so we log {"query": "..."} instead of {"parameters": {"query": "..."}}
        if span := mlflow.get_current_active_span():
            span.set_inputs(parameters)

        nonlocal result
        result = _execute_uc_function(function_info, parameters, **kwargs)

        # Re-raise errors so they can get traced
        if result.error:
            raise Exception(result.error)

        return process_retriever_output(result)

    try:
        execute_retriever(parameters)
    except Exception:
        # An error result, and an output that process_retriever_output cannot convert, are
        # traced and their result returned. Any error raised before a result exists, such as a
        # failed function call or a tracing setup failure, is raised to the caller.
        if result is None:
            raise

    return result


_DAY_TIME_INTERVAL_LITERAL_RE = re.compile(
    r"""
    INTERVAL\s+
    (?:(?P<outer_sign>[+-])\s*)?
    '\s*(?P<inner_sign>[+-])?
    (?P<days>\d+)\s+
    (?P<hours>\d{1,2}):(?P<minutes>\d{1,2}):(?P<seconds>\d{1,2})
    (?:\.(?P<fraction>\d{1,6}))?
    \s*'
    \s+DAY\s+TO\s+SECOND
    """,
    re.IGNORECASE | re.VERBOSE,
)


def _parse_day_time_interval_literal(value: str) -> Optional[datetime.timedelta]:
    """
    Parse a Spark SQL `INTERVAL '[+|-]d h:m:s[.ffffff]' DAY TO SECOND` literal into a
    `datetime.timedelta`, returning `None` when the text is not a valid day-time interval literal.
    """
    match = _DAY_TIME_INTERVAL_LITERAL_RE.fullmatch(value)
    if match is None:
        return None
    outer_sign = match.group("outer_sign")
    inner_sign = match.group("inner_sign")
    if outer_sign and inner_sign:
        return None
    days = int(match.group("days"))
    hours = int(match.group("hours"))
    minutes = int(match.group("minutes"))
    seconds = int(match.group("seconds"))
    if hours > 23 or minutes > 59 or seconds > 59:
        return None
    fraction = match.group("fraction")
    microseconds = int(fraction.ljust(6, "0")) if fraction is not None else 0
    try:
        delta = datetime.timedelta(
            days=days,
            hours=hours,
            minutes=minutes,
            seconds=seconds,
            microseconds=microseconds,
        )
        if (outer_sign or inner_sign) == "-":
            delta = -delta
    except OverflowError:
        return None
    return delta


def _parse_decimal_default(type_name: Any, default_str: str) -> Optional[decimal.Decimal]:
    # ast.literal_eval would read a DECIMAL default as a float and round away digits.
    # type_name is a str enum in the OSS client and a plain Enum in the Databricks SDK.
    if str(getattr(type_name, "value", type_name)).upper() != "DECIMAL":
        return None
    try:
        parsed = decimal.Decimal(default_str)
    except decimal.InvalidOperation:
        return None
    # NaN and Infinity fall through to the float parsing, so the finite check still rejects them.
    return parsed if parsed.is_finite() else None


_DOUBLED_QUOTE_STRING_RE = re.compile(r"'(?:[^'\\]|\\.|'')*'", re.DOTALL)


def _parse_doubled_quote_string(type_name: Any, default_str: str) -> Optional[str]:
    """
    Parses a STRING default that escapes a quote by doubling it, as SQL allows ('it''s').
    ast.literal_eval would read it as two adjacent strings and drop the quote. Returns None for
    any other default, and for one that still does not parse, so the caller keeps its raw text.
    Only a top-level STRING is handled: a doubled quote inside an ARRAY, MAP or STRUCT default
    is still read by ast.literal_eval, so ['it''s'] gives ['its'].
    """
    if (
        str(getattr(type_name, "value", type_name)).upper() != "STRING"
        or not _DOUBLED_QUOTE_STRING_RE.fullmatch(default_str)
        or "''" not in default_str[1:-1]
    ):
        return None
    # Keep escape pairs such as \' whole, so only a real doubled quote becomes an escaped quote.
    body = re.sub(
        r"\\.|''",
        lambda m: "\\'" if m.group() == "''" else m.group(),
        default_str[1:-1],
        flags=re.DOTALL,
    )
    try:
        return ast.literal_eval(f"'{body}'")
    except (ValueError, SyntaxError):
        return None


@handle_pydantic_validation_errors
def process_function_parameter_defaults(
    function_info: "FunctionInfo", parameters: Optional[dict[str, Any]] = None
) -> dict[str, Any]:
    """
    Handle default values for input parameters.

    Args:
        function_info: The FunctionInfo object containing the function metadata.
        parameters: The parameters to handle.

    Returns:
        The updated parameters with default values filled in.
    """
    defaults = {}
    if function_info.input_params and function_info.input_params.parameters:
        for param in function_info.input_params.parameters:
            if param.parameter_default is not None:
                defaults[param.name] = _parse_parameter_default(
                    param.parameter_default, param.type_name
                )

    if parameters is None:
        parameters = {}
    return defaults | parameters


def is_literal_default(parameter_default: str, value: Any) -> bool:
    """
    Returns whether process_function_parameter_defaults parsed a parameter default into the
    Python value given. A default it cannot parse, such as current_date(), comes back as its
    own source text. This check relies on that fallback, so a parser change must keep it.
    """
    return value != parameter_default.strip()


def extract_function_name(sql_body: str) -> str:
    """
    Extract function name from the sql body.
    CREATE FUNCTION syntax reference: https://docs.databricks.com/en/sql/language-manual/sql-ref-syntax-ddl-create-sql-function.html#syntax
    """
    # NOTE: catalog/schema/function names follow guidance here:
    # https://docs.databricks.com/en/sql/language-manual/sql-ref-names.html#catalog-name
    pattern = re.compile(
        r"""
        CREATE\s+(?:OR\s+REPLACE\s+)?      # Match 'CREATE OR REPLACE' or just 'CREATE'
        (?:TEMPORARY\s+)?                  # Match optional 'TEMPORARY'
        FUNCTION\s+(?:IF\s+NOT\s+EXISTS\s+)?  # Match 'FUNCTION' and optional 'IF NOT EXISTS'
        (?P<name>[^ /.]+\.[^ /.]+\.[^ /.]+)          # Capture the function name (including schema if present)
        \s*\(                              # Match opening parenthesis after function name
    """,
        re.IGNORECASE | re.VERBOSE,
    )

    match = pattern.search(sql_body)
    if match:
        result = match.group("name")
        full_function_name = FullFunctionName.validate_full_function_name(result)
        # backticks are only required in SQL, not in python APIs
        return str(full_function_name)
    raise ValueError(
        f"Could not extract function name from the sql body: {sql_body}.\nPlease "
        "make sure the sql body follows the syntax of CREATE FUNCTION "
        "statement in Databricks: "
        "https://docs.databricks.com/en/sql/language-manual/sql-ref-syntax-ddl-create-sql-function.html#syntax."
    )


@dataclass(frozen=True)
class FunctionEnvironment:
    """
    Dataclass to store the execution environment declared on a Unity Catalog function.

    Attributes:
        dependencies: The dependencies declared for the function, empty when none were declared.
        environment_version: The environment version declared for the function, or None when the
            function did not declare one and Unity Catalog selected it implicitly.
    """

    dependencies: List[str]
    environment_version: Optional[str]


def _function_properties(function_info: Any) -> Dict[str, Any]:
    """
    Decode the `properties` field of a FunctionInfo into a dictionary.

    Unity Catalog returns function properties as a JSON-encoded string rather than a typed field,
    and the values within it are themselves JSON-encoded.

    Args:
        function_info: The FunctionInfo to read from.

    Returns:
        The decoded properties, or an empty dictionary if the function has none or they are not
        decodable.
    """
    properties = getattr(function_info, "properties", None)
    if not properties:
        return {}
    try:
        decoded = json.loads(properties)
    except (TypeError, ValueError):
        _logger.warning("Unable to decode the properties of function %s.", function_info.name)
        return {}
    return decoded if isinstance(decoded, dict) else {}


def _decode_property(properties: Dict[str, Any], key: str) -> Any:
    """
    Decode a single JSON-encoded property value.

    Args:
        properties: The decoded function properties.
        key: The property key to read.

    Returns:
        The decoded value, or None when the key is absent or its value is not decodable.
    """
    raw = properties.get(key)
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        _logger.warning("Unable to decode the %s property of a function.", key)
        return None


def get_function_environment(function_info: Any) -> FunctionEnvironment:
    """
    Read the execution environment declared on a Unity Catalog function.

    Args:
        function_info: The FunctionInfo to read from.

    Returns:
        FunctionEnvironment: The declared dependencies and environment version.
    """
    properties = _function_properties(function_info)
    dependencies = _decode_property(properties, "environment.dependencies")
    return FunctionEnvironment(
        dependencies=dependencies if isinstance(dependencies, list) else [],
        environment_version=properties.get("environment.environment_version"),
    )


def get_function_credentials(function_info: Any) -> List[ServiceCredential]:
    """
    Read the service credentials declared on a Unity Catalog function.

    Note that a credential declared without an alias is stored as an alias equal to its name, so
    it is indistinguishable from one explicitly aliased to its own name; both are reported with
    `alias` set to None.

    Args:
        function_info: The FunctionInfo to read from.

    Returns:
        The declared service credentials, ordered by the name they are referenced by.
    """
    properties = _function_properties(function_info)
    mappings = _decode_property(properties, "routine_credential.credentials_mappings")
    if not isinstance(mappings, dict):
        return []

    default_credential = _decode_property(properties, "routine_credential.default_credential")
    return [
        ServiceCredential(
            name=name,
            alias=alias if alias != name else None,
            is_default=name == default_credential,
        )
        for alias, name in sorted(mappings.items())
    ]


def get_function_secrets(function_info: Any) -> List[str]:
    """
    Read the Unity Catalog secrets declared on a function.

    Args:
        function_info: The FunctionInfo to read from.

    Returns:
        The declared secrets as three-part 'catalog.schema.key' names.
    """
    properties = _function_properties(function_info)
    secrets = _decode_property(properties, "routine_secrets.secrets")
    if not isinstance(secrets, dict):
        return []
    return [
        f"{secret['catalog']}.{secret['schema']}.{secret['key']}"
        for secret in secrets.get("secrets", [])
        if isinstance(secret, dict) and {"catalog", "schema", "key"} <= secret.keys()
    ]
