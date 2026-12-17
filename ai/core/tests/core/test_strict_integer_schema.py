import pytest

from unitycatalog.ai.core.utils.function_processing_utils import (
    generate_function_input_params_schema,
)
from unitycatalog.ai.test_utils.function_utils_oss import generate_function_info_with_params_oss


@pytest.mark.parametrize(
    ("type_text", "type_json"),
    [
        ("INT", "int"),
        ("INT", "integer"),
        ("LONG", "long"),
        ("LONG", "bigint"),
    ],
)
def test_strict_schema_preserves_integer_and_bigint_aliases(type_text, type_json):
    function_info = generate_function_info_with_params_oss({"x": (type_text, type_json)})

    result = generate_function_input_params_schema(function_info, strict=True)

    assert result.strict is True
    assert result.pydantic_model.model_json_schema()["properties"]["x"]["type"] == "integer"


@pytest.mark.parametrize(
    ("type_text", "type_json"),
    [
        ("INT", "integer"),
        ("LONG", "bigint"),
    ],
)
def test_strict_false_preserved_for_integer_aliases(type_text, type_json):
    function_info = generate_function_info_with_params_oss({"x": (type_text, type_json)})

    result = generate_function_input_params_schema(function_info, strict=False)

    assert result.strict is False
    assert result.pydantic_model.model_json_schema()["properties"]["x"]["type"] == "integer"


@pytest.mark.parametrize(
    ("type_text", "type_json"),
    [
        ("INT", "integer"),
        ("LONG", "bigint"),
    ],
)
def test_strict_schema_disabled_when_mixed_with_non_strict_type(type_text, type_json):
    function_info = generate_function_info_with_params_oss(
        {"x": (type_text, type_json), "day": ("DATE", "date")}
    )

    result = generate_function_input_params_schema(function_info, strict=True)

    assert result.strict is False
