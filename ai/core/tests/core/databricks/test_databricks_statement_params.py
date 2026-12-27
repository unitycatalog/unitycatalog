import dataclasses

import pytest
from databricks.sdk.service.catalog import ColumnTypeName

from unitycatalog.ai.core.databricks import get_execute_function_sql_stmt
from unitycatalog.ai.test_utils.function_utils import generate_function_info_with_params

ARRAY_OF_STRING = (
    "array<string>",
    {"type": "array", "elementType": "string", "containsNull": True},
)
STRING_MAP = (
    "map<string,string>",
    {"type": "map", "keyType": "string", "valueType": "string", "valueContainsNull": True},
)
STRUCT_OF_STRING = (
    "struct<f:string>",
    {
        "type": "struct",
        "fields": [{"name": "f", "type": "string", "nullable": True, "metadata": {}}],
    },
)
STRING = ("string", "string")


@pytest.mark.parametrize(
    ("info", "arguments", "expected_statement", "expected_values"),
    [
        (
            generate_function_info_with_params({"items": ARRAY_OF_STRING, "items_type": STRING}),
            {"items": ["a"], "items_type": "t"},
            "SELECT IDENTIFIER(:function_name)(from_json(:items, :items_type_1),:items_type)",
            {
                "function_name": "catalog.schema.test",
                "items": '["a"]',
                "items_type_1": "array<string>",
                "items_type": "t",
            },
        ),
        (
            generate_function_info_with_params(
                {"x": STRING, "items": ARRAY_OF_STRING, "items_type": STRING}
            ),
            {"items": ["a"], "items_type": "t"},
            "SELECT IDENTIFIER(:function_name)(items => from_json(:items, :items_type_1),"
            "items_type => :items_type)",
            {
                "function_name": "catalog.schema.test",
                "items": '["a"]',
                "items_type_1": "array<string>",
                "items_type": "t",
            },
        ),
        (
            generate_function_info_with_params({"s": STRUCT_OF_STRING, "s_type": STRING}),
            {"s": {"f": "x"}, "s_type": "t"},
            "SELECT IDENTIFIER(:function_name)(from_json(:s, :s_type_1),:s_type)",
            {
                "function_name": "catalog.schema.test",
                "s": '{"f": "x"}',
                "s_type_1": "struct<f:string>",
                "s_type": "t",
            },
        ),
        # The marker for a later parameter skips the names already taken.
        (
            generate_function_info_with_params(
                {"items_type": STRING, "items_type_1": STRING, "items": ARRAY_OF_STRING}
            ),
            {"items_type": "t", "items_type_1": "u", "items": ["a"]},
            "SELECT IDENTIFIER(:function_name)(:items_type,:items_type_1,"
            "from_json(:items, :items_type_2))",
            {
                "function_name": "catalog.schema.test",
                "items_type": "t",
                "items_type_1": "u",
                "items": '["a"]',
                "items_type_2": "array<string>",
            },
        ),
        (
            generate_function_info_with_params({"function_name": STRING}),
            {"function_name": "f"},
            "SELECT IDENTIFIER(:function_name_1)(:function_name)",
            {"function_name_1": "catalog.schema.test", "function_name": "f"},
        ),
        (
            generate_function_info_with_params(
                {"a": ARRAY_OF_STRING, "b": STRING_MAP, "a_type": STRING}
            ),
            {"a": ["x"], "b": {"k": "v"}},
            "SELECT IDENTIFIER(:function_name)(from_json(:a, :a_type_1),from_json(:b, :b_type))",
            {
                "function_name": "catalog.schema.test",
                "a": '["x"]',
                "a_type_1": "array<string>",
                "b": '{"k": "v"}',
                "b_type": "map<string,string>",
            },
        ),
        (
            dataclasses.replace(
                generate_function_info_with_params({"function_name": STRING}),
                data_type=ColumnTypeName.TABLE_TYPE,
            ),
            {"function_name": "f"},
            "SELECT * FROM catalog.schema.test(:function_name)",
            {"function_name": "f"},
        ),
        # Without a collision the names are unchanged.
        (
            generate_function_info_with_params({"items": ARRAY_OF_STRING}),
            {"items": ["a"]},
            "SELECT IDENTIFIER(:function_name)(from_json(:items, :items_type))",
            {
                "function_name": "catalog.schema.test",
                "items": '["a"]',
                "items_type": "array<string>",
            },
        ),
    ],
    ids=[
        "schema-marker",
        "named-arguments-schema-marker",
        "struct-schema-marker",
        "schema-marker-skips-taken",
        "function-name",
        "omitted-name-with-array-and-map",
        "table-function",
        "no-collision",
    ],
)
def test_statement_parameter_names_do_not_collide_with_function_parameters(
    info, arguments, expected_statement, expected_values
):
    stmt = get_execute_function_sql_stmt(info, arguments)

    names = [p.name for p in stmt.parameters]
    assert len(names) == len(set(names))
    assert stmt.statement == expected_statement
    assert {p.name: p.value for p in stmt.parameters} == expected_values
