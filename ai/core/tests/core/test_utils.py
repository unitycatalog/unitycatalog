import copy
import datetime
import decimal
import json
import logging
import re
import sys
import types
import warnings
from typing import Dict, List, Optional, Tuple, Union

import pytest
from databricks.sdk.service.catalog import (
    FunctionInfo,
    FunctionParameterInfo,
    FunctionParameterInfos,
)
from pydantic import BaseModel, TypeAdapter, ValidationError
from pydantic.json_schema import PydanticJsonSchemaWarning

from unitycatalog.ai.core.base import FunctionExecutionResult
from unitycatalog.ai.core.paged_list import PagedList
from unitycatalog.ai.core.utils import function_processing_utils
from unitycatalog.ai.core.utils.function_processing_utils import (
    FullFunctionName,
    UnsupportedTypeError,
    _execute_uc_function_with_retriever_tracing,
    generate_function_input_params_schema,
    param_info_to_pydantic_type,
    process_function_names,
    process_function_parameter_defaults,
    to_tool_call_parameters,
    uc_type_json_to_pydantic_type,
)
from unitycatalog.ai.core.utils.json_argument_utils import convert_json_argument
from unitycatalog.ai.core.utils.type_utils import (
    UC_TYPE_JSON_MAPPING,
    column_type_to_python_type,
    convert_timedelta_to_interval_str,
    convert_to_json_value,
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
    ("value", "expected"),
    [
        (datetime.date(2024, 1, 2), "2024-01-02"),
        (datetime.datetime(2024, 1, 2, 3, 4, 5, 6), "2024-01-02T03:04:05.000006"),
        (decimal.Decimal("-0.10"), "-0.10"),
        (b"", ""),
        (bytearray(b"\x00\xff"), "AP8="),
        (datetime.timedelta(hours=-1), "INTERVAL '-0 1:0:0.000000' DAY TO SECOND"),
        (True, True),
        (1.5, 1.5),
        (0, 0),
        ("2024-01-02", "2024-01-02"),
        (None, None),
        ([], []),
        ((), []),
        ({}, {}),
        (
            {"a": [({"b": (datetime.date(2024, 1, 2), [b"hi"])},)], "c": False},
            {"a": [[{"b": ["2024-01-02", ["aGk="]]}]], "c": False},
        ),
        (
            {
                datetime.date(2024, 1, 2): 1,
                datetime.datetime(2024, 1, 2, 3, 4): 2,
                decimal.Decimal("1.5"): 3,
                b"hi": 4,
                datetime.timedelta(0): 5,
                (1, 2): 6,
                7: 8,
                None: 9,
            },
            {
                "2024-01-02": 1,
                "2024-01-02T03:04:00": 2,
                "1.5": 3,
                "aGk=": 4,
                "INTERVAL '0 0:0:0.000000' DAY TO SECOND": 5,
                (1, 2): 6,
                7: 8,
                None: 9,
            },
        ),
    ],
)
def test_convert_to_json_value(value, expected):
    original = copy.deepcopy(value)

    converted = convert_to_json_value(value)

    assert repr(converted) == repr(expected)
    assert repr(value) == repr(original)


def test_convert_to_json_value_converts_a_value_that_appears_twice():
    shared = [datetime.date(2024, 1, 2)]

    assert convert_to_json_value({"a": shared, "b": [shared]}) == {
        "a": ["2024-01-02"],
        "b": [["2024-01-02"]],
    }


@pytest.mark.parametrize(
    ("value", "first", "second", "converted"),
    [
        ({b"hi": "a", "aGk=": "b"}, "b'hi'", "'aGk='", "'aGk='"),
        (
            {"2024-01-02": 1, datetime.date(2024, 1, 2): 2},
            "'2024-01-02'",
            "datetime.date(2024, 1, 2)",
            "'2024-01-02'",
        ),
        ({decimal.Decimal("1.0"): 1, "1.0": 2}, "Decimal('1.0')", "'1.0'", "'1.0'"),
        ([{"x": [{b"": 1, "": 2}]}], "b''", "''", "''"),
        ({decimal.Decimal("0.1"): "x", 0.1: "y"}, "Decimal('0.1')", "0.1", "'0.1'"),
        ({1: "a", "1": "b"}, "1", "'1'", "'1'"),
        ({None: 1, "null": 2}, "None", "'null'", "'null'"),
        ({True: 1, "true": 2}, "True", "'true'", "'true'"),
    ],
)
def test_convert_to_json_value_rejects_colliding_dict_keys(value, first, second, converted):
    message = f"The dict keys {first} and {second} both convert to the key {converted}"

    with pytest.raises(ValueError, match=re.escape(message)):
        convert_to_json_value(value)


def test_convert_to_json_value_rejects_circular_references():
    looped_list = [1]
    looped_list.append([looped_list])
    looped_dict = {}
    looped_dict["self"] = (looped_dict,)

    for value in (looped_list, looped_dict):
        with pytest.raises(ValueError, match="Circular reference detected"):
            convert_to_json_value(value)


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
        (["STRING", "VARIANT"], True, False),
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


@pytest.mark.parametrize(
    "names",
    [
        ["_id"],
        ["__private"],
        ["model_config"],
        ["model_dump", "field_model_dump"],
        ["model_validate", "x"],
        ["_id", "__id"],
        ["model_dump", "_model_dump"],
    ],
)
def test_generate_function_input_params_schema_keeps_names_pydantic_reserves(names):
    struct_fields = [
        {"name": name, "type": "integer", "nullable": False, "metadata": {}} for name in names
    ]
    function_info = generate_function_info(
        [
            *(
                int_param(False, parameter_default=None, name=name, position=i)
                for i, name in enumerate(names)
            ),
            {
                "name": "doc",
                "type_text": "struct",
                "type_json": json.dumps(
                    {
                        "name": "doc",
                        "type": {"type": "struct", "fields": struct_fields},
                        "nullable": False,
                        "metadata": {},
                    }
                ),
                "type_name": "STRUCT",
                "position": len(names),
                "parameter_type": "PARAM",
            },
        ]
    )
    arguments = {name: i for i, name in enumerate(names)}
    arguments["doc"] = dict(arguments)

    model = generate_function_input_params_schema(function_info).pydantic_model
    schema = model.model_json_schema()
    validated = model.model_validate(arguments)

    assert list(schema["properties"]) == [*names, "doc"]
    assert schema["required"] == [*names, "doc"]
    assert list(next(iter(schema["$defs"].values()))["properties"]) == names
    assert validated.model_dump(by_alias=True) == arguments
    assert to_tool_call_parameters({"doc": validated.doc}) == {"doc": arguments["doc"]}


def test_generate_function_input_params_schema_reserved_names_in_errors_and_defaults():
    function_info = generate_function_info(
        [
            int_param(False, parameter_default=None, name="_id", position=0),
            int_param(False, parameter_default="7", name="_n", position=1),
            {
                "name": "doc",
                "type_text": "struct",
                "type_json": json.dumps(
                    {
                        "name": "doc",
                        "type": {
                            "type": "struct",
                            "fields": [
                                {"name": "_id", "type": "integer", "nullable": True, "metadata": {}}
                            ],
                        },
                        "nullable": False,
                        "metadata": {},
                    }
                ),
                "type_name": "STRUCT",
                "position": 2,
                "parameter_type": "PARAM",
            },
        ]
    )
    model = generate_function_input_params_schema(function_info).pydantic_model

    # The defaulted parameter and the nullable STRUCT field can be left out.
    validated = model.model_validate({"_id": 1, "doc": {}})
    assert validated.model_dump(by_alias=True, exclude_unset=True) == {"_id": 1, "doc": {}}
    assert validated.doc.model_dump(by_alias=True) == {"_id": None}

    # The internal field name is not an input, and errors name the Unity Catalog parameter.
    with pytest.raises(ValidationError) as exc_info:
        model.model_validate({"field_id": 1, "doc": {}})
    assert {(error["type"], error["loc"]) for error in exc_info.value.errors()} == {
        ("missing", ("_id",)),
        ("extra_forbidden", ("field_id",)),
    }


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


NULL_DEFAULT_TYPES = [
    ("STRING", "string", "string", "Ann"),
    ("INT", "int", "integer", 3),
    ("DATE", "date", "date", "2024-01-02"),
    (
        "ARRAY",
        "array<int>",
        {"type": "array", "elementType": "integer", "containsNull": True},
        [1, 2],
    ),
    (
        "STRUCT",
        "struct<a:int>",
        {
            "type": "struct",
            "fields": [{"name": "a", "type": "integer", "nullable": True, "metadata": {}}],
        },
        {"a": 1},
    ),
]


def typed_param(type_name, type_text, type_json, nullable, parameter_default):
    return {
        "name": "x",
        "type_text": type_text,
        "type_json": json.dumps(
            {"name": "x", "type": type_json, "nullable": nullable, "metadata": {}}
        ),
        "type_name": type_name,
        "position": 0,
        "parameter_type": "PARAM",
        "parameter_default": parameter_default,
    }


def schema_allows_null(property_schema):
    return {"type": "null"} in property_schema.get("anyOf", [property_schema])


@pytest.mark.parametrize("strict", [False, True])
@pytest.mark.parametrize("parameter_default", ["NULL", "null", " Null "])
@pytest.mark.parametrize(("type_name", "type_text", "type_json", "value"), NULL_DEFAULT_TYPES)
def test_generate_function_input_params_schema_null_default_accepts_null(
    type_name, type_text, type_json, value, parameter_default, strict
):
    function_info = generate_function_info(
        [typed_param(type_name, type_text, type_json, True, parameter_default)]
    )
    model = generate_function_input_params_schema(function_info, strict=strict).pydantic_model

    assert schema_allows_null(model.model_json_schema()["properties"]["x"])
    assert model(x=None).x is None
    assert model().x is None
    assert model(x=value).x is not None


@pytest.mark.parametrize(("type_name", "type_text", "type_json", "value"), NULL_DEFAULT_TYPES)
def test_generate_function_input_params_schema_non_null_default_rejects_null(
    type_name, type_text, type_json, value
):
    function_info = generate_function_info(
        [typed_param(type_name, type_text, type_json, True, json.dumps(value))]
    )
    model = generate_function_input_params_schema(function_info).pydantic_model

    assert not schema_allows_null(model.model_json_schema()["properties"]["x"])
    with pytest.raises(ValidationError, match="x"):
        model(x=None)


def test_param_info_to_pydantic_type_binary_null_default_accepts_null_and_base64():
    param_info = FunctionParameterInfo(**typed_param("BINARY", "binary", "binary", True, "NULL"))

    field_type = param_info_to_pydantic_type(param_info).pydantic_type

    assert TypeAdapter(field_type).validate_python(None) is None
    assert TypeAdapter(field_type).validate_python("YWJjZA==") == b"abcd"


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


def test_param_info_to_pydantic_type_with_binary_literal_default():
    param_info = FunctionParameterInfo(**typed_param("BINARY", "binary", "binary", True, "X'0102'"))

    result = param_info_to_pydantic_type(param_info)

    # The schema default must be the bytes value execution would use
    assert result.default == b"\x01\x02"
    assert isinstance(result.default, bytes)
    assert "Default: X'0102'" in result.description


def test_param_info_to_pydantic_type_with_quoted_string_default():
    param_info = FunctionParameterInfo(
        **typed_param("STRING", "string", "string", True, "'default'")
    )

    result = param_info_to_pydantic_type(param_info)

    # The schema default matches execution: the stored quotes are SQL
    # literal syntax, not part of the value
    assert result.default == "default"
    assert "Default: 'default'" in result.description


@pytest.mark.parametrize(
    ("type_name", "type_text", "type_json", "parameter_default", "expected", "schema_default"),
    [
        ("BOOLEAN", "boolean", "boolean", "FALSE", False, False),
        ("STRING", "string", "string", "''", "", ""),
        ("STRING", "string", "string", "'it''s'", "it's", "it's"),
        (
            "DECIMAL",
            "decimal(10,2)",
            "decimal(10,2)",
            "1.10",
            decimal.Decimal("1.10"),
            "1.10",
        ),
        (
            "INTERVAL",
            "interval day to second",
            "interval day to second",
            "INTERVAL '1 2:03:04' DAY TO SECOND",
            datetime.timedelta(days=1, seconds=7384),
            "P1DT2H3M4S",
        ),
    ],
)
def test_schema_default_matches_execution_default(
    type_name, type_text, type_json, parameter_default, expected, schema_default
):
    # The type-aware stored forms execution parses (DECIMAL, doubled-quote
    # STRING, INTERVAL) and falsy defaults mean the same in the tool
    # schema as at call time
    function_info = generate_function_info(
        [typed_param(type_name, type_text, type_json, True, parameter_default)]
    )
    model = generate_function_input_params_schema(function_info).pydantic_model

    assert process_function_parameter_defaults(function_info) == {"x": expected}
    assert model.model_fields["x"].default == expected
    assert model.model_json_schema()["properties"]["x"]["default"] == schema_default
    assert model().x == expected


def test_generate_function_input_params_schema_with_binary_literal_defaults():
    func_info = generate_function_info(
        [
            {
                **typed_param("BINARY", "binary", "binary", True, "X'0102'"),
                "name": "bytes_param",
            },
            {
                **typed_param("BINARY", "binary", "binary", True, "X'ff'"),
                "name": "non_utf8_param",
                "position": 1,
            },
        ]
    )

    model = generate_function_input_params_schema(func_info).pydantic_model

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        schema = model.model_json_schema()

    # Bytes defaults are serialized as standard-alphabet base64 in the
    # JSON schema; pydantic's own UTF-8 encoding corrupts them and
    # raises on defaults that are not valid UTF-8, such as b'\xff'
    assert schema["properties"]["bytes_param"]["default"] == "AQI="
    assert schema["properties"]["non_utf8_param"]["default"] == "/w=="
    assert not [w for w in caught if issubclass(w.category, PydanticJsonSchemaWarning)]

    # The advertised defaults are the values the model itself holds and
    # dumps, with no second encoding applied on top
    assert model().model_dump(mode="json") == {"bytes_param": "AQI=", "non_utf8_param": "/w=="}
    assert model().model_dump() == {"bytes_param": b"\x01\x02", "non_utf8_param": b"\xff"}


def test_binary_literal_defaults_round_trip_through_schema_and_execution():
    func_info = generate_function_info(
        [
            {**typed_param("BINARY", "binary", "binary", True, "X'ff'"), "name": "ff_param"},
            {
                **typed_param("BINARY", "binary", "binary", True, "X'fbff'"),
                "name": "fbff_param",
                "position": 1,
            },
        ]
    )

    model = generate_function_input_params_schema(func_info).pydantic_model
    schema = model.model_json_schema()

    # The advertised defaults use the standard base64 alphabet (the
    # URL-safe alphabet would give "_w==" and "-_8=")
    assert schema["properties"]["ff_param"]["default"] == "/w=="
    assert schema["properties"]["fbff_param"]["default"] == "+/8="

    # Execution decodes the advertised defaults back to the stored
    # bytes, and its own default path produces the same bytes
    assert convert_json_argument("ff_param", "/w==", "BINARY") == b"\xff"
    assert convert_json_argument("fbff_param", "+/8=", "BINARY") == b"\xfb\xff"
    assert process_function_parameter_defaults(func_info) == {
        "ff_param": b"\xff",
        "fbff_param": b"\xfb\xff",
    }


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


@pytest.mark.parametrize(
    ("parameter_default", "expected"),
    [
        # Valid DAY TO SECOND interval literals parse back to datetime.timedelta
        ("INTERVAL '0 0:0:0.000000' DAY TO SECOND", datetime.timedelta(0)),
        ("INTERVAL '0 1:0:0.000000' DAY TO SECOND", datetime.timedelta(hours=1)),
        ("INTERVAL '-0 1:0:0.000000' DAY TO SECOND", datetime.timedelta(hours=-1)),
        ("INTERVAL '+0 1:0:0.000000' DAY TO SECOND", datetime.timedelta(hours=1)),
        ("INTERVAL -'0 1:0:0.000000' DAY TO SECOND", datetime.timedelta(hours=-1)),
        ("INTERVAL +'0 1:0:0.000000' DAY TO SECOND", datetime.timedelta(hours=1)),
        (
            "INTERVAL '2 3:4:5.000678' DAY TO SECOND",
            datetime.timedelta(days=2, hours=3, minutes=4, seconds=5, microseconds=678),
        ),
        (
            "INTERVAL '-1 2:30:0.000000' DAY TO SECOND",
            -datetime.timedelta(days=1, hours=2, minutes=30),
        ),
        ("INTERVAL '-0 0:0:0.000001' DAY TO SECOND", datetime.timedelta(microseconds=-1)),
        # Optional fractional seconds and shorter fractions (1-6 digits)
        ("INTERVAL '1 3:00:00' DAY TO SECOND", datetime.timedelta(days=1, hours=3)),
        ("INTERVAL '0 0:0:1.5' DAY TO SECOND", datetime.timedelta(seconds=1, microseconds=500000)),
        ("INTERVAL '0 0:0:0.005' DAY TO SECOND", datetime.timedelta(milliseconds=5)),
        # Case-insensitive keywords and flexible whitespace
        (
            "interval '1 02:03:04.000005' day to second",
            datetime.timedelta(days=1, hours=2, minutes=3, seconds=4, microseconds=5),
        ),
        # Double sign is rejected and falls back to the raw string
        ("INTERVAL -'-0 1:0:0.000000' DAY TO SECOND", "INTERVAL -'-0 1:0:0.000000' DAY TO SECOND"),
        # Out-of-range time components fall back to the raw string
        ("INTERVAL '0 24:0:0' DAY TO SECOND", "INTERVAL '0 24:0:0' DAY TO SECOND"),
        ("INTERVAL '0 0:60:0' DAY TO SECOND", "INTERVAL '0 0:60:0' DAY TO SECOND"),
        ("INTERVAL '0 0:0:60' DAY TO SECOND", "INTERVAL '0 0:0:60' DAY TO SECOND"),
        # Sub-microsecond precision (>6 digits) and dangling decimal point fall back
        ("INTERVAL '0 0:0:1.1234567' DAY TO SECOND", "INTERVAL '0 0:0:1.1234567' DAY TO SECOND"),
        ("INTERVAL '0 0:0:1.' DAY TO SECOND", "INTERVAL '0 0:0:1.' DAY TO SECOND"),
        # Overflow beyond datetime.timedelta bounds falls back to the raw string
        ("INTERVAL '9999999999 0:0:0' DAY TO SECOND", "INTERVAL '9999999999 0:0:0' DAY TO SECOND"),
        (
            "INTERVAL '-999999999 23:59:59.999999' DAY TO SECOND",
            "INTERVAL '-999999999 23:59:59.999999' DAY TO SECOND",
        ),
        # Non-DAY-TO-SECOND qualifiers and malformed strings stay raw strings
        ("INTERVAL '1-2' YEAR TO MONTH", "INTERVAL '1-2' YEAR TO MONTH"),
        ("INTERVAL 'not an interval' DAY TO SECOND", "INTERVAL 'not an interval' DAY TO SECOND"),
        # A quoted string literal that looks like an interval still parses as str
        (
            "'INTERVAL \\'0 1:0:0.000000\\' DAY TO SECOND'",
            "INTERVAL '0 1:0:0.000000' DAY TO SECOND",
        ),
    ],
)
def test_process_function_parameter_defaults_with_interval_literal(parameter_default, expected):
    func_info = FunctionInfo(
        catalog_name="catalog",
        schema_name="schema",
        name="test_func",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="interval_param",
                    type_name="INTERVAL",
                    type_text="interval day to second",
                    position=0,
                    parameter_default=parameter_default,
                ),
            ]
        ),
    )

    result = process_function_parameter_defaults(func_info, {})

    assert result["interval_param"] == expected
    assert isinstance(result["interval_param"], type(expected))


def decimal_default_function_info(
    parameter_default: str, type_name: str = "DECIMAL", type_text: str = "decimal(10,2)"
) -> FunctionInfo:
    return FunctionInfo(
        catalog_name="catalog",
        schema_name="schema",
        name="test_func",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="amount",
                    type_name=type_name,
                    type_text=type_text,
                    position=0,
                    parameter_default=parameter_default,
                ),
            ]
        ),
    )


@pytest.mark.parametrize(
    ("type_name", "type_text", "parameter_default", "expected"),
    [
        (
            "DECIMAL",
            "decimal(38,2)",
            "12345678901234567.89",
            decimal.Decimal("12345678901234567.89"),
        ),
        ("DECIMAL", "decimal(38,18)", "1E-18", decimal.Decimal("1E-18")),
        ("DECIMAL", "decimal(38,18)", "-0.000000000000000001", decimal.Decimal("-1E-18")),
        ("decimal", "DECIMAL(10, 2)", "0.10", decimal.Decimal("0.10")),
        ("DOUBLE", "double", "12345678901234567.89", 12345678901234567.89),
        # The decision follows type_name, as the argument conversion does, not type_text.
        ("DOUBLE", "decimal(38,2)", "12345678901234567.89", 12345678901234567.89),
    ],
)
def test_process_function_parameter_defaults_keeps_decimal_exact(
    type_name, type_text, parameter_default, expected
):
    func_info = decimal_default_function_info(parameter_default, type_name, type_text)

    result = process_function_parameter_defaults(func_info, {})

    assert type(result["amount"]) is type(expected)
    assert str(result["amount"]) == str(expected)


@pytest.mark.parametrize("parameter_default", ["NaN", "-Infinity", "sNaN"])
def test_process_function_parameter_defaults_does_not_read_non_finite_decimal(
    parameter_default,
):
    result = process_function_parameter_defaults(decimal_default_function_info(parameter_default))

    assert not isinstance(result["amount"], decimal.Decimal)


@pytest.mark.parametrize(("parameter_default", "expected"), [("0.10", "0.10"), ("1 + 1", "1 + 1")])
def test_process_function_parameter_defaults_without_decimal_traps(parameter_default, expected):
    # Without the InvalidOperation trap, Decimal() returns NaN for text it cannot parse.
    with decimal.localcontext(decimal.ExtendedContext):
        result = process_function_parameter_defaults(
            decimal_default_function_info(parameter_default)
        )

    assert str(result["amount"]) == expected


def test_process_function_parameter_defaults_raises_for_unhashable_map_key():
    func_info = decimal_default_function_info("{[1]: 2}", "MAP", "map<string,int>")

    with pytest.raises(TypeError, match="unhashable"):
        process_function_parameter_defaults(func_info)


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


@pytest.mark.parametrize(
    ("uc_type_json", "value", "expected"),
    [
        ("binary", "YWJjZA==", b"abcd"),
        ("binary", b"YWJjZA==", b"YWJjZA=="),
        (
            {"type": "array", "elementType": "binary", "containsNull": True},
            ["YWJjZA==", None, b"\xff"],
            [b"abcd", None, b"\xff"],
        ),
        (
            {"type": "map", "keyType": "string", "valueType": "BINARY", "valueContainsNull": False},
            {"k": "/wA="},
            {"k": b"\xff\x00"},
        ),
    ],
)
def test_uc_type_json_to_pydantic_type_decodes_base64_binary_at_any_depth(
    uc_type_json, value, expected
):
    pydantic_type = uc_type_json_to_pydantic_type(uc_type_json).pydantic_type

    assert TypeAdapter(pydantic_type).validate_python(value) == expected


def test_uc_type_json_to_pydantic_type_decodes_base64_binary_in_struct_fields():
    struct_type = {
        "type": "struct",
        "fields": [{"name": "b", "type": "binary", "nullable": False, "metadata": {}}],
    }
    model = uc_type_json_to_pydantic_type(struct_type).pydantic_type

    assert model(b="YWJjZA==").b == b"abcd"
    assert model.model_json_schema()["properties"]["b"] == {
        "title": "B",
        **TypeAdapter(bytes).json_schema(),
    }
    assert model.model_json_schema(mode="serialization")["properties"]["b"] == {
        "title": "B",
        "type": "string",
    }


@pytest.mark.parametrize("value", [{"a": [1, None]}, [1, "x"], "text", 7, 2.5, True, None])
@pytest.mark.parametrize(
    ("uc_type_json", "wrap"),
    [
        ("variant", lambda value: value),
        ("VARIANT", lambda value: value),
        (
            {"type": "array", "elementType": "variant", "containsNull": False},
            lambda value: [value],
        ),
        (
            {
                "type": "map",
                "keyType": "string",
                "valueType": "variant",
                "valueContainsNull": False,
            },
            lambda value: {"k": value},
        ),
    ],
)
def test_uc_type_json_to_pydantic_type_accepts_any_json_value_for_variant(
    uc_type_json, wrap, value
):
    pydantic_type = uc_type_json_to_pydantic_type(uc_type_json).pydantic_type
    adapter = TypeAdapter(pydantic_type)

    assert json.dumps(adapter.validate_python(wrap(value))) == json.dumps(wrap(value))
    assert json.dumps(adapter.validate_json(json.dumps(wrap(value)))) == json.dumps(wrap(value))


def test_uc_type_json_to_pydantic_type_accepts_variant_struct_field():
    struct_type = {
        "type": "struct",
        "fields": [{"name": "v", "type": "variant", "nullable": False, "metadata": {}}],
    }
    model = uc_type_json_to_pydantic_type(struct_type).pydantic_type

    assert model(v={"a": [1]}).v == {"a": [1]}
    assert model.model_json_schema()["properties"]["v"] == {"title": "V"}


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ({1: "x"}, "VARIANT dictionary keys must be strings."),
        ({"a": {1, 2}}, "Unsupported type for VARIANT: <class 'set'>"),
        (b"raw", "Unsupported type for VARIANT: <class 'bytes'>"),
    ],
)
def test_uc_type_json_to_pydantic_type_rejects_values_variant_cannot_hold(value, message):
    adapter = TypeAdapter(uc_type_json_to_pydantic_type("variant").pydantic_type)

    with pytest.raises(ValidationError, match=re.escape(message)):
        adapter.validate_python(value)


def test_generate_function_input_params_schema_declares_variant_as_any_value():
    function_info = generate_function_info([scalar_param("payload", "VARIANT")])
    model = generate_function_input_params_schema(function_info).pydantic_model

    assert model.model_json_schema()["properties"]["payload"] == {
        "description": "",
        "title": "Payload",
    }
    assert model(payload={"a": 1}).payload == {"a": 1}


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
            {
                "name": "c",
                "type_name": "MAP",
                "type_text": f"map<string,{type_name}>",
                "type_json": json.dumps(
                    {
                        "name": "c",
                        "type": {
                            "type": "map",
                            "keyType": "string",
                            "valueType": type_name,
                            "valueContainsNull": False,
                        },
                        "nullable": False,
                    }
                ),
                "position": 2,
            },
            {
                "name": "d",
                "type_name": "STRUCT",
                "type_text": f"struct<f:{type_name}>",
                "type_json": json.dumps(
                    {
                        "name": "d",
                        "type": {
                            "type": "struct",
                            "fields": [
                                {"name": "f", "type": type_name, "nullable": False, "metadata": {}}
                            ],
                        },
                        "nullable": False,
                    }
                ),
                "position": 3,
            },
        ]
    )

    model = generate_function_input_params_schema(function_info).pydantic_model

    args = {"a": "x", "b": ["y", "z"], "c": {"k": "v"}, "d": {"f": "w"}}
    assert model(**args).model_dump() == args
    for name, value in [("a", 1), ("b", [1]), ("c", {"k": 1}), ("d", {"f": 1})]:
        with pytest.raises(ValidationError):
            model(**{**args, name: value})
    # a string parameter keeps OpenAI strict mode, on its own and as an array element
    for type_json in (
        type_name,
        {"type": "array", "elementType": type_name, "containsNull": False},
    ):
        assert uc_type_json_to_pydantic_type(type_json, strict=True).strict


def test_process_function_names_wildcard_skips_functions_with_unsupported_types(caplog):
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
                        ("udt", {"type": "udt", "class": "x", "sqlType": "string"}),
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

    with caplog.at_level(logging.WARNING, logger=function_processing_utils.__name__):
        tools_dict = process_function_names(
            function_names=["catalog.schema.*"],
            tools_dict={},
            client=client,
            uc_function_to_tool_func=to_tool,
        )

    assert set(tools_dict) == {"catalog.schema.first", "catalog.schema.last"}
    assert [r.getMessage() for r in caplog.records] == [
        "Skipping function catalog.schema.unknown: Type some_new_type is not supported. "
        f"Supported types are: {UC_TYPE_JSON_MAPPING.keys()}",
        "Skipping function catalog.schema.int_keys: Only support STRING key type for MAP but "
        "got integer.",
        "Skipping function catalog.schema.udt: Type udt is not supported.",
    ]
    with pytest.raises(UnsupportedTypeError, match="some_new_type is not supported"):
        process_function_names(
            function_names=["catalog.schema.unknown"],
            tools_dict={},
            client=client,
            uc_function_to_tool_func=to_tool,
        )
    with pytest.raises(UnsupportedTypeError, match="udt is not supported"):
        process_function_names(
            function_names=["catalog.schema.udt"],
            tools_dict={},
            client=client,
            uc_function_to_tool_func=to_tool,
        )


def test_process_function_names_wildcard_raises_other_type_errors():
    client = PagedFunctionClient({None: PagedList([generate_function_info([], name="f")], None)})

    def to_tool(*, function_name, client):
        raise TypeError("unrelated")

    with pytest.raises(TypeError, match="unrelated"):
        process_function_names(
            function_names=["catalog.schema.*"],
            tools_dict={},
            client=client,
            uc_function_to_tool_func=to_tool,
        )


def test_to_tool_call_parameters_encodes_nested_bytearray_and_rejects_cycles():
    assert to_tool_call_parameters(
        {"a": [bytearray(b"\xff\x00")], "b": {"k": bytearray(b"hi")}}
    ) == {"a": ["/wA="], "b": {"k": "aGk="}}

    circular = [b"hi"]
    circular.append(circular)
    with pytest.raises(ValueError, match="Circular reference detected"):
        to_tool_call_parameters({"x": circular})


@pytest.fixture
def traced_errors(monkeypatch):
    """Installs a stand-in for mlflow whose `trace` records and re-raises errors, as mlflow does."""
    errors = []

    def trace(**_):
        def decorator(fn):
            def traced(*args, **kwargs):
                try:
                    return fn(*args, **kwargs)
                except Exception as e:
                    errors.append(e)
                    raise

            return traced

        return decorator

    mlflow = types.SimpleNamespace(trace=trace, get_current_active_span=lambda: None)
    entities = types.SimpleNamespace(SpanType=types.SimpleNamespace(RETRIEVER="RETRIEVER"))
    monkeypatch.setitem(sys.modules, "mlflow", mlflow)
    monkeypatch.setitem(sys.modules, "mlflow.entities", entities)
    return errors


def test_retriever_tracing_raises_the_error_of_a_function_call_that_fails(traced_errors):
    error = PermissionError("PERMISSION_DENIED: User does not have EXECUTE on c.s.search")

    def execute(function_info, parameters, **kwargs):
        raise error

    function_info = FunctionInfo(full_name="c.s.search")
    with pytest.raises(PermissionError) as exc_info:
        _execute_uc_function_with_retriever_tracing(execute, function_info, {"query": "x"})

    assert exc_info.value is error
    assert traced_errors == [error]


@pytest.mark.parametrize(
    "result",
    [
        FunctionExecutionResult(error="function failed"),
        FunctionExecutionResult(format="SCALAR", value="not a list of documents"),
    ],
)
def test_retriever_tracing_returns_the_result_whose_tracing_fails(traced_errors, result):
    function_info = FunctionInfo(full_name="c.s.search")

    returned = _execute_uc_function_with_retriever_tracing(
        lambda *args, **kwargs: result, function_info, {"query": "x"}
    )

    assert returned is result
    assert len(traced_errors) == 1


def test_retriever_tracing_runs_the_function_untraced_when_mlflow_is_missing(monkeypatch):
    monkeypatch.setitem(sys.modules, "mlflow", None)  # makes `import mlflow` raise ImportError
    calls = []
    result = FunctionExecutionResult(format="SCALAR", value="[]")

    def execute(function_info, parameters, **kwargs):
        calls.append(parameters)
        return result

    returned = _execute_uc_function_with_retriever_tracing(
        execute, FunctionInfo(full_name="c.s.search"), {"query": "x"}
    )

    assert returned is result
    assert calls == [{"query": "x"}]


def test_retriever_tracing_raises_an_import_error_from_the_function_call(traced_errors):
    error = ImportError("No module named 'pandas'")
    calls = []

    def execute(function_info, parameters, **kwargs):
        calls.append(parameters)
        raise error

    with pytest.raises(ImportError) as exc_info:
        _execute_uc_function_with_retriever_tracing(
            execute, FunctionInfo(full_name="c.s.search"), {"query": "x"}
        )

    assert exc_info.value is error
    assert calls == [{"query": "x"}]
    assert traced_errors == [error]
