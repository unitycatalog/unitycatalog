"""
Responses from a newer server can carry enum values this client does not list yet, such as a
privilege added to the server after the client was released. Reading them must not fail the
whole response, and the value must be kept.

The tests send no request, but the session fixture in conftest.py still starts a server. They
require generated models (run `sbt pythonClient/generate` first).
"""

import json

import pytest

from unitycatalog.client import ApiClient
from unitycatalog.client.delta.models.delta_table_type import DeltaTableType
from unitycatalog.client.models.create_function import CreateFunction
from unitycatalog.client.models.data_source_format import DataSourceFormat
from unitycatalog.client.models.permissions_change import PermissionsChange
from unitycatalog.client.models.privilege import Privilege
from unitycatalog.client.models.table_type import TableType


def _deserialize(body, response_type):
    return ApiClient().deserialize(json.dumps(body), response_type, "application/json")


def test_permissions_with_a_privilege_this_client_does_not_know():
    permissions = _deserialize(
        {
            "privilege_assignments": [
                {"principal": "alice@example.com", "privileges": ["CREATE CATALOG", "SOME NEW PRIVILEGE"]},
                {"principal": "bob@example.com", "privileges": ["USE CATALOG"]},
            ]
        },
        "PermissionsList",
    )

    alice, bob = permissions.privilege_assignments
    assert alice.privileges[0] is Privilege.CREATE_CATALOG
    assert isinstance(alice.privileges[1], Privilege)
    assert alice.privileges[1].value == "SOME NEW PRIVILEGE"
    assert alice.privileges[1] == "SOME NEW PRIVILEGE"
    assert bob.privileges == [Privilege.USE_CATALOG]
    # The value is sent back unchanged, for example to revoke it.
    change = PermissionsChange(principal="alice@example.com", add=[], remove=[alice.privileges[1]])
    assert ApiClient().sanitize_for_serialization(change) == {
        "principal": "alice@example.com",
        "add": [],
        "remove": ["SOME NEW PRIVILEGE"],
    }


def test_table_listing_with_a_table_type_and_format_this_client_does_not_know():
    tables = _deserialize(
        {
            "tables": [
                {
                    "name": "t1",
                    "catalog_name": "c",
                    "schema_name": "s",
                    "table_type": "MANAGED",
                    "data_source_format": "DELTA",
                },
                {
                    "name": "t2",
                    "catalog_name": "c",
                    "schema_name": "s",
                    "table_type": "SOME_NEW_TYPE",
                    "data_source_format": "SOME_NEW_FORMAT",
                },
            ]
        },
        "ListTablesResponse",
    )

    t1, t2 = tables.tables
    assert t1.table_type is TableType.MANAGED
    assert t1.data_source_format is DataSourceFormat.DELTA
    assert t2.table_type.value == "SOME_NEW_TYPE"
    assert t2.data_source_format.value == "SOME_NEW_FORMAT"
    assert t2.to_dict()["table_type"] == "SOME_NEW_TYPE"


def test_delta_enum_with_a_value_this_client_does_not_know():
    assert DeltaTableType("MANAGED") is DeltaTableType.MANAGED
    assert DeltaTableType("SOME_NEW_TYPE").value == "SOME_NEW_TYPE"


def test_unknown_value_of_the_wrong_type_is_still_rejected():
    try:
        TableType(5)
    except ValueError:
        pass
    else:
        raise AssertionError("TableType(5) should fail")


# The spec declares these enums inline on the function models, so they are plain strings in Python.
INLINE_FUNCTION_ENUMS = ["routine_body", "parameter_style", "sql_data_access", "security_type"]


def _function(**fields):
    return {
        "name": "f",
        "catalog_name": "c",
        "schema_name": "s",
        "input_params": {"parameters": []},
        "data_type": "INT",
        "full_data_type": "INT",
        "routine_body": "EXTERNAL",
        "routine_definition": "return 1",
        "parameter_style": "S",
        "is_deterministic": True,
        "sql_data_access": "NO_SQL",
        "is_null_call": False,
        "security_type": "DEFINER",
        "specific_name": "f",
        "properties": "{}",
        **fields,
    }


@pytest.mark.parametrize("field", INLINE_FUNCTION_ENUMS)
def test_function_listing_with_an_inline_enum_value_this_client_does_not_know(field):
    functions = _deserialize(
        {"functions": [_function(), _function(name="g", **{field: "SOME_NEW_VALUE"})]},
        "ListFunctionsResponse",
    )

    known, unknown = functions.functions
    assert getattr(known, field) == _function()[field]
    assert getattr(unknown, field) == "SOME_NEW_VALUE"
    assert unknown.to_dict()[field] == "SOME_NEW_VALUE"


@pytest.mark.parametrize("field", INLINE_FUNCTION_ENUMS)
def test_function_to_create_with_a_misspelled_inline_enum_value_is_still_rejected(field):
    CreateFunction(**_function())
    with pytest.raises(ValueError, match="must be one of enum values"):
        CreateFunction(**_function(**{field: "MISSPELLED"}))
