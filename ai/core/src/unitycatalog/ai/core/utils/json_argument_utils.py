import base64
import datetime
import decimal
import json
import math
import re
from typing import TYPE_CHECKING, Any, Callable, Dict, Optional, Union

from unitycatalog.ai.core.utils.validation_utils import parse_iso_datetime

if TYPE_CHECKING:
    from unitycatalog.client import FunctionParameterInfo


def _parameter_type(param: "FunctionParameterInfo") -> Union[str, Dict[str, Any]]:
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


# The DATE and TIMESTAMP text that a SQL cast reads: fields may have one digit, and the month, the
# day and the time may be left out. ISO 8601 parsing needs two digits and the whole date.
_SQL_DATE_RE = re.compile(
    r"(\d{4})(?:-(\d{1,2})(?:-(\d{1,2})(?:[ T](.*))?)?)?", re.ASCII | re.DOTALL
)
_SQL_TIME_RE = re.compile(
    r"(\d{1,2})(?::(\d{1,2})(?::(\d{1,2})(?:\.(\d*))?)?)?"
    r" *(?:(Z|UTC|GMT)|([+-])(\d{1,2})(?::?(\d{1,2}))?)?",
    re.ASCII,
)


def _sql_datetime_to_iso(text: str, column_type: str) -> str:
    """
    Rewrites the text of a DATE, TIMESTAMP or TIMESTAMP_NTZ default in ISO 8601 form, or returns
    it unchanged if it has another form. As in a SQL cast, a DATE ignores what follows the day,
    and a TIMESTAMP_NTZ ignores the time zone.
    """
    date_match = _SQL_DATE_RE.fullmatch(text.strip())
    if not date_match:
        return text
    year, month, day, rest = date_match.groups()
    date = f"{year}-{int(month or 1):02}-{int(day or 1):02}"
    if column_type == "DATE" or not rest:
        return date
    time_match = _SQL_TIME_RE.fullmatch(rest)
    if not time_match:
        return text
    hour, minute, second, fraction, utc, sign, zone_hour, zone_minute = time_match.groups()
    result = f"{date}T{int(hour):02}:{int(minute or 0):02}:{int(second or 0):02}"
    if fraction:
        result += f".{fraction[:6]:0<6}"
    if column_type == "TIMESTAMP_NTZ":
        return result
    if utc:
        return result + "+00:00"
    if sign:
        return result + f"{sign}{int(zone_hour):02}:{int(zone_minute or 0):02}"
    return result


def convert_sql_default(
    name: str, value: Any, column_type: Union[str, Dict[str, Any], None]
) -> Any:
    """
    Convert the parsed value of a parameter's literal default like `convert_json_argument`, except
    that a string is read as SQL casts it to the parameter's type: a DATE or TIMESTAMP may have
    one-digit fields, such as '2023-1-5', and a BINARY gets the UTF-8 bytes of the string.
    """
    if isinstance(value, str) and isinstance(column_type, str):
        scalar_type = column_type.upper()
        if scalar_type == "BINARY":
            return value.encode("utf-8")
        if scalar_type in ("DATE", "TIMESTAMP", "TIMESTAMP_NTZ"):
            value = _sql_datetime_to_iso(value, scalar_type)
    return convert_json_argument(name, value, column_type)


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
