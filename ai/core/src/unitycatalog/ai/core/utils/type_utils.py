import base64
import datetime
import decimal
import json
from types import UnionType
from typing import Any, Dict, Union, get_args, get_origin

from unitycatalog.ai.core.types import Variant

PYTHON_TO_SQL_TYPE_MAPPING = {
    int: "LONG",
    float: "DOUBLE",
    str: "STRING",
    bool: "BOOLEAN",
    datetime.date: "DATE",
    datetime.datetime: "TIMESTAMP",
    datetime.timedelta: "INTERVAL DAY TO SECOND",
    decimal.Decimal: "DECIMAL(38, 18)",  # default to maximum precision to prevent truncation
    list: "ARRAY",
    tuple: "ARRAY",
    dict: "MAP",
    bytes: "BINARY",
    None: "NULL",
    Variant: "VARIANT",
}

SQL_TYPE_TO_PYTHON_TYPE_MAPPING = {
    # numpy array is not accepted, it's not json serializable
    "ARRAY": (list, tuple),
    "BIGINT": int,
    "BINARY": (bytes, str),
    "BOOLEAN": bool,
    # tinyint type
    "BYTE": int,
    "CHAR": str,
    "DATE": (datetime.date, str),
    # no precision and scale check, rely on SQL function to validate
    "DECIMAL": (decimal.Decimal, float),
    "DOUBLE": float,
    "FLOAT": float,
    "INT": int,
    "INTERVAL": (datetime.timedelta, str),
    "LONG": int,
    "MAP": dict,
    # ref: https://docs.databricks.com/en/error-messages/datatype-mismatch-error-class.html#null_type
    # it's not supported in return data type as well `[UNSUPPORTED_DATATYPE] Unsupported data type "NULL". SQLSTATE: 0A000`
    "NULL": type(None),
    "SHORT": int,
    "STRING": str,
    "STRUCT": dict,
    # not allowed for python udf, users should only pass string
    "TABLE_TYPE": str,
    "TIMESTAMP": (datetime.datetime, str),
    "TIMESTAMP_NTZ": (datetime.datetime, str),
    # it's a type that can be defined in scala, python shouldn't force check the type here
    # ref: https://www.waitingforcode.com/apache-spark-sql/used-defined-type/read
    "USER_DEFINED_TYPE": object,
    "VARIANT": Variant,
}

UC_TYPE_JSON_MAPPING = {
    **SQL_TYPE_TO_PYTHON_TYPE_MAPPING,
    "INTEGER": int,
    # The binary field should be a string expression in base64 format
    "BINARY": bytes,
    "INTERVAL DAY TO SECOND": (datetime.timedelta, str),
}

UC_DEFAULT_VALUE_TO_PYTHON_EQUIVALENT_MAPPING = {
    "TRUE": True,
    "FALSE": False,
}


def column_type_to_python_type(
    column_type: str, mapping: Dict[str, Any] = SQL_TYPE_TO_PYTHON_TYPE_MAPPING
) -> Any:
    """
    Convert a SQL column type to the corresponding Python type.
    Looks up the provided SQL column type in a mapping dictionary and returns
    the corresponding Python type. Raises a `ValueError` if the column type
    is unsupported.
    Args:
        column_type (str): The SQL column type to convert.
    Returns:
        Any: The corresponding Python type.
    Raises:
        ValueError: If the column type is unsupported.
    """
    if t := mapping.get(column_type):
        return t
    raise ValueError(
        f"Unsupported column type: {column_type}; supported types are: {list(mapping.keys())}"
    )


INT_COMPATIBLE_COLUMN_TYPES = frozenset({"FLOAT", "DOUBLE", "DECIMAL"})


def is_value_of_column_type(value: Any, column_type: str, python_type: Any) -> bool:
    """
    Check whether a parameter value is acceptable for a SQL column type.
    Integers are accepted for FLOAT, DOUBLE and DECIMAL columns because JSON (and therefore
    LLM tool call arguments) does not distinguish `2` from `2.0`. Booleans are rejected
    for those columns even though `bool` is a subclass of `int` in Python.
    Args:
        value (Any): The parameter value.
        column_type (str): The SQL column type name.
        python_type (Any): The python type (or tuple of types) mapped to the column type.
    Returns:
        bool: True if the value is acceptable for the column type, False otherwise.
    """
    if column_type in INT_COMPATIBLE_COLUMN_TYPES and isinstance(value, int):
        return not isinstance(value, bool)
    return isinstance(value, python_type)


def is_time_type(column_type: str) -> bool:
    """
    Check if the column type is a time-related type.
    Determines if the given SQL column type represents a date or timestamp type.
    Args:
        column_type (str): The SQL column type to check.
    Returns:
        bool: True if the column type is time-related, False otherwise.
    """
    return column_type in (
        "DATE",
        "TIMESTAMP",
        "TIMESTAMP_NTZ",
    )


def convert_timedelta_to_interval_str(time_val: datetime.timedelta) -> str:
    """
    Convert a timedelta object to a string representing an interval in the format of
    'INTERVAL "[-]d h:m:s.ffffff" DAY TO SECOND'. A leading '-' applies to the whole
    literal, and the fractional part is zero-padded to six digits.
    """
    # Python stores negative timedeltas as negative days plus a positive time of
    # day (timedelta(hours=-1) is days=-1, seconds=82800). One '-' sign makes the
    # whole SQL literal negative, so format the magnitude and put the sign first.
    sign = "-" if time_val < datetime.timedelta(0) else ""
    time_val = abs(time_val)
    days = time_val.days
    hours, remainder = divmod(time_val.seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    microseconds = time_val.microseconds
    return f"INTERVAL '{sign}{days} {hours}:{minutes}:{seconds}.{microseconds:06d}' DAY TO SECOND"


def convert_to_json_value(value: Any) -> Any:
    """
    Convert a function's return value to the form that is sent to an LLM as JSON. DATE and
    TIMESTAMP values become ISO 8601 strings, DECIMAL values become strings so that no precision
    is lost, BINARY values become base64 strings and day-time INTERVAL values become
    `INTERVAL '...' DAY TO SECOND` strings. Values inside lists, tuples and dicts, and dict keys
    that are such values, are converted too, and tuples become lists. Other values, including dict
    keys of other types such as tuples, are returned unchanged.

    Raises:
        ValueError: If the value contains itself, or if two keys of a dict would be written as the
            same JSON key, such as `Decimal("0.1")` and `0.1`, or `1` and `"1"`.
    """
    return _convert_to_json_value(value, frozenset())


def _convert_to_json_value(value: Any, ancestor_ids: frozenset[int]) -> Any:
    if not isinstance(value, (list, tuple, dict)):
        return _convert_scalar_to_json_value(value)
    if id(value) in ancestor_ids:
        raise ValueError("Circular reference detected")
    ancestor_ids = ancestor_ids | {id(value)}
    if isinstance(value, dict):
        raise_json_key_collision(value)
        return {
            _convert_scalar_to_json_value(k): _convert_to_json_value(v, ancestor_ids)
            for k, v in value.items()
        }
    return [_convert_to_json_value(item, ancestor_ids) for item in value]


def raise_json_key_collision(value: dict) -> None:
    """
    Raises ValueError if two keys of `value` would be written as the same JSON key by
    `convert_to_json_value`, such as `1` and `"1"`.
    """
    keys_by_json_key = {}
    for key in value:
        json_key = _json_key_text(key)
        if json_key in keys_by_json_key:
            raise ValueError(
                f"The dict keys {keys_by_json_key[json_key]!r} and {key!r} both convert "
                f"to the key {json_key!r}, so the dict can't be converted to JSON"
            )
        keys_by_json_key[json_key] = key


def _json_key_text(key: Any) -> Any:
    converted = _convert_scalar_to_json_value(key)
    if converted is None or isinstance(converted, (bool, int, float)):
        return json.dumps(converted)
    return converted


def _convert_scalar_to_json_value(value: Any) -> Any:
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return convert_timedelta_to_interval_str(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(value).decode("ascii")
    return value


def encode_nested_bytes(value: Any) -> Any:
    """
    Return `value` with every `bytes` or `bytearray` value replaced by its base64 text, which
    Spark SQL `from_json` reads back as BINARY. Lists and tuples become lists, and dict values
    are encoded recursively while dict keys are kept unchanged. Other values, including base64
    text, are returned unchanged.

    Raises:
        ValueError: If a container contains itself.
    """
    return _encode_nested_bytes(value, frozenset())


def _encode_nested_bytes(value: Any, ancestor_ids: frozenset[int]) -> Any:
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(value).decode("ascii")
    if not isinstance(value, (list, tuple, dict)):
        return value
    if id(value) in ancestor_ids:
        raise ValueError("Circular reference detected")
    ancestor_ids = ancestor_ids | {id(value)}
    if isinstance(value, dict):
        return {key: _encode_nested_bytes(item, ancestor_ids) for key, item in value.items()}
    return [_encode_nested_bytes(item, ancestor_ids) for item in value]


def python_type_to_sql_type(py_type: Any) -> str:
    """
    Convert a Python type to its SQL equivalent. Handles nested types (e.g., List[Dict[str, int]])
    by recursively mapping the inner types using PYTHON_TO_SQL_TYPE_MAPPING.

    Args:
        py_type: The Python type to be converted (e.g., List[int], Dict[str, List[int]]).

    Returns:
        str: The corresponding SQL type (e.g., ARRAY<MAP<STRING, LONG>>).

    Raises:
        ValueError: If the type cannot be mapped to a SQL type.
    """
    if py_type is Any:
        raise ValueError(
            "Unsupported Python type: typing.Any is not allowed. Please specify a concrete type."
        )

    origin = get_origin(py_type)

    if origin is dict:
        if not get_args(py_type):
            raise ValueError(f"Unsupported Python type: typing.Dict requires key and value types.")

        key_type, value_type = get_args(py_type)
        if get_origin(key_type) in (Union, UnionType) and type(None) in get_args(key_type):
            raise ValueError(f"Unsupported Python type: {py_type}. MAP keys cannot be NULL.")
        key_sql_type = python_type_to_sql_type(key_type)
        value_sql_type = python_type_to_sql_type(value_type)
        return f"MAP<{key_sql_type}, {value_sql_type}>"

    elif origin in (list, tuple):
        args = get_args(py_type)
        if not args:
            raise ValueError(
                f"Unsupported Python type: typing.List or typing.Tuple requires an element type."
            )
        if origin is tuple and len(args) == 2 and args[1] is Ellipsis:
            args = args[:1]
        if len(args) != 1:
            raise ValueError(
                f"Unsupported Python type: {py_type}. Expected List[T], Tuple[T] or "
                "Tuple[T, ...]; a list or tuple annotation with more than one "
                "element type is not supported."
            )

        element_sql_type = python_type_to_sql_type(args[0])
        return f"ARRAY<{element_sql_type}>"

    elif origin in (Union, UnionType):
        # An element or value that can be None, such as Optional[int] in List[Optional[int]],
        # since SQL arrays and maps can hold NULL.
        non_none_types = [t for t in get_args(py_type) if t is not type(None)]
        if len(non_none_types) == 1:
            return python_type_to_sql_type(non_none_types[0])

    if sql_type := PYTHON_TO_SQL_TYPE_MAPPING.get(py_type):
        return sql_type

    raise ValueError(f"Unsupported Python type: {py_type}")
