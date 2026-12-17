import pytest

from unitycatalog.ai.core.databricks import get_execute_function_sql_stmt
from unitycatalog.ai.test_utils.function_utils import generate_function_info_with_params

ARRAY_OF_STRING = (
    "array<string>",
    {"type": "array", "elementType": "string", "containsNull": True},
)
STRING = ("string", "string")


@pytest.mark.parametrize(
    ("params", "arguments", "expected_statement", "expected_values"),
    [
        (
            {"items": ARRAY_OF_STRING, "items_type": STRING},
            {"items": ["a"], "items_type": "t"},
            "SELECT IDENTIFIER(:function_name)(from_json(:items, :items_type_1),:items_type)",
            {
                "function_name": "catalog.schema.test",
                "items": '["a"]',
                "items_type_1": "array<string>",
                "items_type": "t",
            },
        ),
        # The marker for a later parameter skips the names already taken.
        (
            {"items_type": STRING, "items_type_1": STRING, "items": ARRAY_OF_STRING},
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
            {"function_name": STRING},
            {"function_name": "f"},
            "SELECT IDENTIFIER(:function_name_1)(:function_name)",
            {"function_name_1": "catalog.schema.test", "function_name": "f"},
        ),
        # Without a collision the names are unchanged.
        (
            {"items": ARRAY_OF_STRING},
            {"items": ["a"]},
            "SELECT IDENTIFIER(:function_name)(from_json(:items, :items_type))",
            {
                "function_name": "catalog.schema.test",
                "items": '["a"]',
                "items_type": "array<string>",
            },
        ),
    ],
    ids=["schema-marker", "schema-marker-skips-taken", "function-name", "no-collision"],
)
def test_statement_parameter_names_do_not_collide_with_function_parameters(
    params, arguments, expected_statement, expected_values
):
    stmt = get_execute_function_sql_stmt(generate_function_info_with_params(params), arguments)

    names = [p.name for p in stmt.parameters]
    assert len(names) == len(set(names))
    assert stmt.statement == expected_statement
    assert {p.name: p.value for p in stmt.parameters} == expected_values
