import pytest
from pydantic import BaseModel, Field, ValidationError

from unitycatalog.ai.core.utils.pydantic_utils import convert_pydantic_exception_to_readable


def test_friendly_validation_error_null_json():
    class JsonModel(BaseModel):
        json_field: dict

    try:
        JsonModel(json_field="NULL")
    except ValidationError as validation_err:
        friendly_msg = convert_pydantic_exception_to_readable(validation_err)

        assert "json_field" in friendly_msg
        assert "Could not parse value" in friendly_msg
        assert "SQL NULL values should be handled as Python None" in friendly_msg


def test_friendly_validation_error_missing_field():
    class RequiredFieldModel(BaseModel):
        required_field: str

    try:
        RequiredFieldModel()  # Missing required field
    except ValidationError as validation_err:
        friendly_msg = convert_pydantic_exception_to_readable(validation_err)

        assert "Missing required field" in friendly_msg


def test_friendly_validation_error_type_error():
    class TypeModel(BaseModel):
        integer_field: int

    try:
        TypeModel(integer_field="not an integer")
    except ValidationError as validation_err:
        friendly_msg = convert_pydantic_exception_to_readable(validation_err)

        assert "Field 'integer_field' has incorrect type" in friendly_msg


def test_friendly_validation_error_general():
    class ConstrainedModel(BaseModel):
        positive_number: int = Field(gt=0)

    try:
        ConstrainedModel(positive_number=-5)
    except ValidationError as validation_err:
        friendly_msg = convert_pydantic_exception_to_readable(validation_err)

        assert "positive_number" in friendly_msg


def test_friendly_validation_error_sql_null_is_scoped_per_field():
    class Row(BaseModel):
        data: dict
        count: int
        label: str

    with pytest.raises(ValidationError) as exc_info:
        Row(data="NULL", count="bad")

    friendly_msg = convert_pydantic_exception_to_readable(exc_info.value)

    assert friendly_msg == (
        "Validation errors:\n"
        "- Could not parse value for 'data'. SQL NULL values should be handled as Python None.\n"
        "- Field 'count' has incorrect type. Input should be a valid integer, "
        "unable to parse string as an integer\n"
        "- Missing required field: 'label'"
    )


def test_friendly_validation_error_substring_null_not_treated_as_sql_null():
    class Row(BaseModel):
        data: dict
        count: int

    with pytest.raises(ValidationError) as exc_info:
        Row(data="nullable", count="nullable")

    friendly_msg = convert_pydantic_exception_to_readable(exc_info.value)

    assert friendly_msg == (
        "Validation errors:\n"
        "- Could not parse value for 'data'. Input should be a valid dictionary.\n"
        "- Field 'count' has incorrect type. Input should be a valid integer, "
        "unable to parse string as an integer"
    )
