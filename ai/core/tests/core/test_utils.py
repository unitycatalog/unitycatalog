import datetime
import decimal
import json
from typing import Dict, List, Optional, Tuple, Union

import pytest
from databricks.sdk.service.catalog import (
    FunctionInfo,
    FunctionParameterInfo,
    FunctionParameterInfos,
)
from pydantic import BaseModel, TypeAdapter, ValidationError

from unitycatalog.ai.core.paged_list import PagedList
from unitycatalog.ai.core.utils.function_processing_utils import (
    FullFunctionName,
    generate_function_input_params_schema,
    param_info_to_pydantic_type,
    process_function_names,
    process_function_parameter_defaults,
    uc_type_json_to_pydantic_type,
)
from unitycatalog.ai.core.utils.type_utils import (
    column_type_to_python_type,
    convert_timedelta_to_interval_str,
)
from unitycatalog.ai.core.utils.validation_utils import is_base64_encoded


def test_full_function_name():
    result = FullFunctionName.validate_full_function_name("catalog.schema.function")
    assert result.catalog == "catalog"
    assert result.schema == "schema"
    assert result.function == "function"

    with pytest.raises(ValueError, match=r"Invalid function name"):
        FullFunctionName.validate_full_function_name("catalog.schema.function.extra")


def test_column_type_to_python_type_errors():
    with pytest.raises(ValueError, match=r"Unsupported column type"):
        column_type_to_python_type("INVALID_TYPE")


def test_is_base64_encoded():
    assert is_base64_encoded("aGVsbG8=")
    assert not is_base64_encoded("hello")


@pytest.mark.parametrize(
    ("time_val", "expected"),
    [
        (
            datetime.timedelta(days=1, seconds=1, microseconds=123456),
            "INTERVAL '1 0:0:1.123456' DAY TO SECOND",
        ),
        (datetime.timedelta(hours=100), "INTERVAL '4 4:0:0.000000' DAY TO SECOND"),
        (
            datetime.timedelta(days=1, hours=10, minutes=3),
            "INTERVAL '1 10:3:0.000000' DAY TO SECOND",
        ),
        (datetime.timedelta(0), "INTERVAL '0 0:0:0.000000' DAY TO SECOND"),
        (datetime.timedelta(milliseconds=5), "INTERVAL '0 0:0:0.005000' DAY TO SECOND"),
        (datetime.timedelta(days=-2), "INTERVAL '-2 0:0:0.000000' DAY TO SECOND"),
        (datetime.timedelta(hours=-1), "INTERVAL '-0 1:0:0.000000' DAY TO SECOND"),
        (datetime.timedelta(minutes=-90), "INTERVAL '-0 1:30:0.000000' DAY TO SECOND"),
        (
            datetime.timedelta(days=-1, hours=-2, minutes=-30),
            "INTERVAL '-1 2:30:0.000000' DAY TO SECOND",
        ),
        (
            datetime.timedelta(seconds=-1, microseconds=-500000),
            "INTERVAL '-0 0:0:1.500000' DAY TO SECOND",
        ),
        (datetime.timedelta(microseconds=-1), "INTERVAL '-0 0:0:0.000001' DAY TO SECOND"),
    ],
)
def test_convert_timedelta_to_interval_str(time_val, expected):
    assert convert_timedelta_to_interval_str(time_val) == expected


@pytest.mark.parametrize(
    ("uc_type_json", "expected_type_or_input"),
    [
        (
            {"type": "array", "elementType": "byte", "containsNull": True},
            Union[List[Optional[int]], Tuple[Optional[int], ...]],
        ),
        (
            {
                "type": "struct",
                "fields": [
                    {
                        "name": "a",
                        "type": "short",
                        "nullable": False,
                        "metadata": {"comment": "short field"},
                    },
                    {
                        "name": "b",
                        "type": {
                            "type": "map",
                            "keyType": "string",
                            "valueType": "float",
                            "valueContainsNull": True,
                        },
                        "nullable": True,
                        "metadata": {},
                    },
                    {"name": "c", "type": "integer", "nullable": False, "metadata": {}},
                ],
            },
            {"a": 123, "b": {"key": 123.0}, "c": 123},
        ),
        ("binary", bytes),
        ("interval day to second", Union[datetime.timedelta, str]),
        ("timestamp", Union[str, datetime.datetime]),
        ("timestamp_ntz", Union[str, datetime.datetime]),
        ("date", Union[str, datetime.date]),
        (
            {
                "type": "map",
                "keyType": "string",
                "valueType": {"type": "array", "elementType": "integer", "containsNull": True},
                "valueContainsNull": True,
            },
            Dict[str, Optional[Union[List[Optional[int]], Tuple[Optional[int], ...]]]],
        ),
        ("decimal(10,2)", Union[float, decimal.Decimal]),
        ("double", float),
        ("float", float),
        ("long", int),
        ("boolean", bool),
        ("integer", int),
        ("short", int),
        ("string", str),
        (
            {
                "type": "array",
                "elementType": {"type": "array", "elementType": "string", "containsNull": False},
                "containsNull": False,
            },
            Union[
                List[Union[List[str], Tuple[str, ...]]],
                Tuple[Union[List[str], Tuple[str, ...]], ...],
            ],
        ),
    ],
)
def test_uc_type_json_to_pydantic_type(uc_type_json, expected_type_or_input):
    param_type = uc_type_json_to_pydantic_type(uc_type_json).pydantic_type
    if isinstance(param_type, type(BaseModel)):
        param_type(**expected_type_or_input)
    else:
        assert param_type == expected_type_or_input


def generate_function_info(parameters: List[Dict], catalog="catalog", schema="schema", name="test"):
    return FunctionInfo(
        catalog_name=catalog,
        schema_name=schema,
        name=name,
        full_name=f"{catalog}.{schema}.{name}",
        input_params=FunctionParameterInfos(
            parameters=[FunctionParameterInfo(**param) for param in parameters]
        ),
    )


@pytest.mark.parametrize(
    ("function_info", "valid_inputs"),
    [
        # create a function info with only one input parameter
        # type_name represents the SQL type of the parameter
        # type_json represents the detailed information about the parameter type
        # test valid inputs are accepted by the function info
        (
            generate_function_info(
                [
                    {
                        "name": "a",
                        "type_text": "struct<a:smallint,b:map<string,float>,c:int>",
                        "type_json": '{"name":"a","type":{"type":"struct","fields":[{"name":"a","type":"short","nullable":false,"metadata":{"comment":"short field"}},{"name":"b","type":{"type":"map","keyType":"string","valueType":"float","valueContainsNull":true},"nullable":true,"metadata":{}},{"name":"c","type":"integer","nullable":false,"metadata":{}}]},"nullable":true,"metadata":{}}',
                        "type_name": "STRUCT",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 0,
                        "parameter_type": "PARAM",
                    }
                ]
            ),
            [
                {"a": {"a": 123, "b": {"key": 123.0}, "c": 123}},
                {"a": {"a": 123, "b": {"key": None}, "c": 123}},
                {"a": {"a": 123, "b": None, "c": 234}},
                {"a": {"a": 0, "c": 234}},
            ],
        ),
        (
            generate_function_info(
                [
                    {
                        "name": "b",
                        "type_text": "array<tinyint>",
                        "type_json": '{"name":"b","type":{"type":"array","elementType":"byte","containsNull":true},"nullable":true,"metadata":{}}',
                        "type_name": "ARRAY",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 1,
                        "parameter_type": "PARAM",
                    }
                ]
            ),
            [{"b": [100] * 10}, {"b": None}],
        ),
        (
            generate_function_info(
                [
                    {
                        "name": "c",
                        "type_text": "binary",
                        "type_json": '{"name":"c","type":"binary","nullable":true,"metadata":{"comment":"BINARY field"}}',
                        "type_name": "BINARY",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 2,
                        "parameter_type": "PARAM",
                        "comment": "BINARY field",
                    }
                ]
            ),
            [{"c": b"binary"}, {"c": "aGVsbG8="}],
        ),
        (
            generate_function_info(
                [
                    {
                        "name": "d",
                        "type_text": "interval day to second",
                        "type_json": '{"name":"d","type":"interval day to second","nullable":true,"metadata":{}}',
                        "type_name": "INTERVAL",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 3,
                        "parameter_type": "PARAM",
                    }
                ]
            ),
            [{"d": datetime.timedelta(days=1, seconds=1, microseconds=123456)}, {"d": None}],
        ),
        (
            generate_function_info(
                [
                    {
                        "name": "e",
                        "type_text": "timestamp",
                        "type_json": '{"name":"e","type":"timestamp","nullable":true,"metadata":{}}',
                        "type_name": "TIMESTAMP",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 4,
                        "parameter_type": "PARAM",
                    }
                ]
            ),
            [{"e": datetime.datetime(2024, 9, 11)}, {"e": "2024-09-11T00:00:00"}, {"e": None}],
        ),
        (
            generate_function_info(
                [
                    {
                        "name": "f",
                        "type_text": "timestamp_ntz",
                        "type_json": '{"name":"f","type":"timestamp_ntz","nullable":true,"metadata":{}}',
                        "type_name": "TIMESTAMP_NTZ",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 5,
                        "parameter_type": "PARAM",
                    }
                ]
            ),
            [{"f": datetime.datetime(2024, 9, 11)}, {"f": "2024-09-11T00:00:00"}, {"f": None}],
        ),
        (
            generate_function_info(
                [
                    {
                        "name": "g",
                        "type_text": "date",
                        "type_json": '{"name":"g","type":"date","nullable":true,"metadata":{}}',
                        "type_name": "DATE",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 6,
                        "parameter_type": "PARAM",
                    }
                ]
            ),
            [{"g": datetime.date(2024, 9, 11)}, {"g": "2024-09-11"}, {"g": None}],
        ),
        (
            generate_function_info(
                [
                    {
                        "name": "h",
                        "type_text": "map<string,array<int>>",
                        "type_json": '{"name":"h","type":{"type":"map","keyType":"string","valueType":{"type":"array","elementType":"integer","containsNull":true},"valueContainsNull":true},"nullable":true,"metadata":{}}',
                        "type_name": "MAP",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 7,
                        "parameter_type": "PARAM",
                    }
                ]
            ),
            [{"h": {"key": [1, 2, 3], "key2": None}}, {"h": {"key": None}}, {"h": None}],
        ),
        (
            generate_function_info(
                [
                    {
                        "name": "i",
                        "type_text": "decimal(10,2)",
                        "type_json": '{"name":"i","type":"decimal(10,2)","nullable":true,"metadata":{}}',
                        "type_name": "DECIMAL",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 8,
                        "parameter_type": "PARAM",
                    },
                    {
                        "name": "j",
                        "type_text": "double",
                        "type_json": '{"name":"j","type":"double","nullable":true,"metadata":{}}',
                        "type_name": "DOUBLE",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 9,
                        "parameter_type": "PARAM",
                    },
                    {
                        "name": "k",
                        "type_text": "float",
                        "type_json": '{"name":"k","type":"float","nullable":true,"metadata":{}}',
                        "type_name": "FLOAT",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 10,
                        "parameter_type": "PARAM",
                    },
                    {
                        "name": "l",
                        "type_text": "bigint",
                        "type_json": '{"name":"l","type":"long","nullable":true,"metadata":{}}',
                        "type_name": "LONG",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 11,
                        "parameter_type": "PARAM",
                    },
                    {
                        "name": "m",
                        "type_text": "boolean",
                        "type_json": '{"name":"m","type":"boolean","nullable":true,"metadata":{}}',
                        "type_name": "BOOLEAN",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 12,
                        "parameter_type": "PARAM",
                    },
                    {
                        "name": "o",
                        "type_text": "int",
                        "type_json": '{"name":"o","type":"integer","nullable":true,"metadata":{}}',
                        "type_name": "INT",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 14,
                        "parameter_type": "PARAM",
                    },
                    {
                        "name": "p",
                        "type_text": "smallint",
                        "type_json": '{"name":"p","type":"short","nullable":true,"metadata":{}}',
                        "type_name": "SHORT",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 15,
                        "parameter_type": "PARAM",
                    },
                    {
                        "name": "q",
                        "type_text": "array<array<string>>",
                        "type_json": '{"name":"q","type":{"type":"array","elementType":{"type":"array","elementType":"string","containsNull":true},"containsNull":true},"nullable":true,"metadata":{}}',
                        "type_name": "ARRAY",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 16,
                        "parameter_type": "PARAM",
                    },
                    {
                        "name": "r",
                        "type_text": "string",
                        "type_json": '{"name":"r","type":"string","nullable":true,"metadata":{"EXISTS_DEFAULT":"\\"123\\"","default":"\\"123\\"","CURRENT_DEFAULT":"\\"123\\""}}',
                        "type_name": "STRING",
                        "type_precision": 0,
                        "type_scale": 0,
                        "position": 17,
                        "parameter_type": "PARAM",
                        "parameter_default": '"123"',
                    },
                ]
            ),
            [
                {
                    "i": 1.234,
                    "j": 1.234,
                    "k": 1.234,
                    "l": 123,
                    "m": True,
                    "o": 123,
                    "p": 123,
                    "q": [["a", "b"], ["c"], ["d", None], None],
                    "r": "123",
                },
            ],
        ),
    ],
)
def test_generate_function_input_params_schema(function_info, valid_inputs):
    pydantic_model = generate_function_input_params_schema(function_info).pydantic_model
    for data in valid_inputs:
        pydantic_model(**data)


def test_generate_function_input_params_schema_with_non_ascii_chars():
    function_info = generate_function_info(
        [
            {
                "name": "x",
                "type_text": "smallint",
                "type_json": '{"name":"p","type":"short","nullable":true,"metadata":{}}',
                "type_name": "SHORT",
                "type_precision": 0,
                "type_scale": 0,
                "position": 15,
                "parameter_type": "PARAM",
            }
        ],
        catalog="カタログ",
        schema="スキーマ",
    )
    pydantic_model = generate_function_input_params_schema(function_info).pydantic_model
    pydantic_model(**{"x": 123})


def scalar_param(name: str, type_name: str) -> Dict:
    return {
        "name": name,
        "type_text": type_name.lower(),
        "type_json": json.dumps(
            {"name": name, "type": type_name.lower(), "nullable": False, "metadata": {}}
        ),
        "type_name": type_name,
        "position": 0,
        "parameter_type": "PARAM",
    }


@pytest.mark.parametrize(
    ("type_names", "strict", "expected_strict"),
    [
        (["DATE", "STRING"], True, False),
        (["STRING", "DATE"], True, False),
        (["STRING", "LONG"], True, True),
        ([], True, True),
        (["STRING"], False, False),
    ],
)
def test_generate_function_input_params_schema_strict(type_names, strict, expected_strict):
    function_info = generate_function_info(
        [scalar_param(f"p{i}", type_name) for i, type_name in enumerate(type_names)]
    )
    params_schema = generate_function_input_params_schema(function_info, strict=strict)
    assert params_schema.strict is expected_strict


def int_param(
    nullable: bool, parameter_default: Optional[str], name: str = "x", position: int = 0
) -> Dict:
    return {
        "name": name,
        "type_text": "int",
        "type_json": json.dumps(
            {"name": name, "type": "integer", "nullable": nullable, "metadata": {}}
        ),
        "type_name": "INT",
        "position": position,
        "parameter_type": "PARAM",
        "parameter_default": parameter_default,
    }


@pytest.mark.parametrize("nullable", [False, True])
def test_generate_function_input_params_schema_param_without_default_is_required(nullable):
    function_info = generate_function_info([int_param(nullable, parameter_default=None)])
    model = generate_function_input_params_schema(function_info).pydantic_model
    schema = model.model_json_schema()

    assert schema["required"] == ["x"]
    assert "default" not in schema["properties"]["x"]
    with pytest.raises(ValidationError) as exc_info:
        model()
    assert [(e["type"], e["loc"]) for e in exc_info.value.errors()] == [("missing", ("x",))]


@pytest.mark.parametrize(
    ("nullable", "parameter_default", "expected_default"),
    [
        (False, "7", 7),
        (True, "5", 5),
        (True, "NULL", None),
    ],
)
def test_generate_function_input_params_schema_param_with_default_is_optional(
    nullable, parameter_default, expected_default
):
    function_info = generate_function_info([int_param(nullable, parameter_default)])
    model = generate_function_input_params_schema(function_info).pydantic_model
    schema = model.model_json_schema()

    assert "required" not in schema
    assert schema["properties"]["x"]["default"] == expected_default
    assert model().x == expected_default


def test_generate_function_input_params_schema_mixes_required_and_default_params():
    function_info = generate_function_info(
        [
            int_param(False, parameter_default=None, name="a", position=0),
            int_param(True, parameter_default="5", name="b", position=1),
        ]
    )
    model = generate_function_input_params_schema(function_info).pydantic_model
    schema = model.model_json_schema()

    assert schema["required"] == ["a"]
    assert "default" not in schema["properties"]["a"]
    assert schema["properties"]["b"]["default"] == 5
    assert model(a=1).b == 5


def test_param_info_to_pydantic_type_with_sql_null():
    param_info = FunctionParameterInfo(
        name="nullable_param",
        type_name="STRING",
        type_text="string",
        position=0,
        parameter_default="NULL",
        type_json='{"name":"nullable_param","type":"string","nullable":true,"metadata":{}}',
    )

    result = param_info_to_pydantic_type(param_info)

    assert result.default is None
    assert "Default: NULL" in result.description


def test_param_info_to_pydantic_type_invalid_json():
    param_info = FunctionParameterInfo(
        name="non_json_param",
        type_name="STRING",
        type_text="string",
        position=0,
        parameter_default="not-json-value",
        type_json='{"name":"non_json_param","type":"string","nullable":true,"metadata":{}}',
    )

    result = param_info_to_pydantic_type(param_info)

    assert result.default == "not-json-value"
    assert "Default: not-json-value" in result.description


def test_process_function_parameter_defaults_with_null():
    func_info = FunctionInfo(
        catalog_name="catalog",
        schema_name="schema",
        name="test_func",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="null_param",
                    type_name="STRING",
                    type_text="string",
                    position=0,
                    parameter_default="NULL",
                ),
                FunctionParameterInfo(
                    name="str_param",
                    type_name="STRING",
                    type_text="string",
                    position=1,
                    parameter_default="'default'",
                ),
            ]
        ),
    )

    result = process_function_parameter_defaults(func_info, {})

    assert result["null_param"] is None
    assert result["str_param"] == "default"  # The quotes should be removed

    # Test with provided parameters (should override defaults)
    result = process_function_parameter_defaults(func_info, {"null_param": "override"})

    assert result["null_param"] == "override"
    assert result["str_param"] == "default"


@pytest.mark.parametrize(
    ("parameter_default", "expected"),
    [
        # Valid binary literals parse back to bytes, not stay strings
        ("X'0102'", b"\x01\x02"),
        ("X''", b""),
        # The prefix match is case-insensitive
        ("x'0102'", b"\x01\x02"),
        # Odd-length hex: Spark prepends a 0, so these parse as X'0123' / X'01'
        ("X'123'", b"\x01\x23"),
        ("X'1'", b"\x01"),
        # Malformed hex takes the ValueError fallback and stays a raw string
        ("X'zz'", "X'zz'"),
        # Odd-length malformed hex also falls back, after the prepend
        ("X'12z'", "X'12z'"),
        ("X'z'", "X'z'"),
        # Guard misses (too short, no closing quote) also stay raw strings
        ("X'", "X'"),
        ("X'01", "X'01"),
    ],
)
def test_process_function_parameter_defaults_with_binary_literal(parameter_default, expected):
    func_info = FunctionInfo(
        catalog_name="catalog",
        schema_name="schema",
        name="test_func",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="bytes_param",
                    type_name="BINARY",
                    type_text="binary",
                    position=0,
                    parameter_default=parameter_default,
                ),
            ]
        ),
    )

    result = process_function_parameter_defaults(func_info, {})

    assert result["bytes_param"] == expected
    assert isinstance(result["bytes_param"], type(expected))


@pytest.mark.parametrize("type_name", ["binary", "BINARY"])
def test_param_info_to_pydantic_type_decodes_base64_binary_in_any_case(type_name):
    param_info = FunctionParameterInfo(
        name="data",
        type_name="BINARY",
        type_text="binary",
        position=0,
        type_json=json.dumps(
            {"name": "data", "type": type_name, "nullable": False, "metadata": {}}
        ),
    )

    field_type = param_info_to_pydantic_type(param_info).pydantic_type

    assert TypeAdapter(field_type).validate_python("YWJjZA==") == b"abcd"


class PagedFunctionClient:
    def __init__(self, pages):
        self.pages = pages

    def list_functions(self, catalog, schema, max_results=None, page_token=None):
        return self.pages[page_token]


@pytest.mark.parametrize(
    ("inaccessible", "expected"),
    [
        (
            {"locked"},
            {
                "catalog.schema.first": "tool first",
                "catalog.schema.middle": "tool middle",
                "catalog.schema.last": "tool last",
            },
        ),
        ({"first", "locked", "middle", "last"}, {}),
    ],
)
def test_process_function_names_wildcard_skips_functions_without_a_tool(inaccessible, expected):
    client = PagedFunctionClient(
        {
            None: PagedList(
                [
                    FunctionInfo(full_name=f"catalog.schema.{name}")
                    for name in ["first", "locked", "middle"]
                ],
                "next",
            ),
            "next": PagedList([FunctionInfo(full_name="catalog.schema.last")], None),
        }
    )

    def to_tool(*, function_name, client):
        name = function_name.split(".")[-1]
        return None if name in inaccessible else f"tool {name}"

    tools_dict = process_function_names(
        function_names=["catalog.schema.*"],
        tools_dict={},
        client=client,
        uc_function_to_tool_func=to_tool,
    )

    assert tools_dict == expected


@pytest.mark.parametrize(
    "type_name",
    [
        "interval day",
        "interval hour",
        "interval day to hour",
        "interval hour to minute",
        "interval minute to second",
        "interval year",
        "interval month",
        "interval year to month",
        "char(1)",
        "varchar(255)",
    ],
)
def test_function_input_params_schema_accepts_interval_and_char_types(type_name):
    function_info = generate_function_info(
        [
            {
                "name": "a",
                "type_name": "STRING",
                "type_text": type_name,
                "type_json": json.dumps({"name": "a", "type": type_name, "nullable": False}),
                "position": 0,
            },
            {
                "name": "b",
                "type_name": "ARRAY",
                "type_text": f"array<{type_name}>",
                "type_json": json.dumps(
                    {
                        "name": "b",
                        "type": {"type": "array", "elementType": type_name, "containsNull": False},
                        "nullable": False,
                    }
                ),
                "position": 1,
            },
        ]
    )

    model = generate_function_input_params_schema(function_info).pydantic_model

    assert model(a="x", b=["y", "z"]).model_dump() == {"a": "x", "b": ["y", "z"]}
    with pytest.raises(ValidationError):
        model(a=1, b=["y"])


def test_process_function_names_wildcard_skips_functions_with_unsupported_types():
    client = PagedFunctionClient(
        {
            None: PagedList(
                [
                    generate_function_info(
                        [
                            {
                                "name": "a",
                                "type_name": "STRING",
                                "type_text": str(type_json),
                                "type_json": json.dumps(
                                    {"name": "a", "type": type_json, "nullable": False}
                                ),
                                "position": 0,
                            }
                        ],
                        name=name,
                    )
                    for name, type_json in [
                        ("first", "string"),
                        ("unknown", "some_new_type"),
                        (
                            "int_keys",
                            {
                                "type": "map",
                                "keyType": "integer",
                                "valueType": "string",
                                "valueContainsNull": False,
                            },
                        ),
                        ("last", "interval day"),
                    ]
                ],
                None,
            ),
        }
    )
    functions = {f.full_name: f for f in client.pages[None]}

    def to_tool(*, function_name, client):
        return generate_function_input_params_schema(functions[function_name]).pydantic_model

    tools_dict = process_function_names(
        function_names=["catalog.schema.*"],
        tools_dict={},
        client=client,
        uc_function_to_tool_func=to_tool,
    )

    assert set(tools_dict) == {"catalog.schema.first", "catalog.schema.last"}
    with pytest.raises(TypeError, match="some_new_type is not supported"):
        process_function_names(
            function_names=["catalog.schema.unknown"],
            tools_dict={},
            client=client,
            uc_function_to_tool_func=to_tool,
        )
