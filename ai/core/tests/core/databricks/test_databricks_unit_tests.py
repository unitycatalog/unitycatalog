import datetime
import inspect
import json
import logging
import os
import re
import time
from decimal import Decimal, ExtendedContext, localcontext
from typing import Dict, List, Union
from unittest.mock import MagicMock, patch

import pytest
from databricks.sdk.service.catalog import (
    ColumnTypeName,
    CreateFunctionParameterStyle,
    CreateFunctionRoutineBody,
    CreateFunctionSecurityType,
    CreateFunctionSqlDataAccess,
    DependencyList,
    FunctionInfo,
    FunctionInfoRoutineBody,
    FunctionParameterInfo,
    FunctionParameterInfos,
)
from pyspark.sql import Row
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from unitycatalog.ai.core.databricks import (
    DatabricksFunctionClient,
    dynamically_construct_python_function,
    extract_function_name,
)
from unitycatalog.ai.core.envs.databricks_env_vars import UCAI_DATABRICKS_SESSION_RETRY_MAX_ATTEMPTS
from unitycatalog.ai.core.types import Variant
from unitycatalog.ai.core.utils.callable_utils import ServiceCredential
from unitycatalog.ai.core.utils.execution_utils import load_function_from_string
from unitycatalog.ai.core.utils.function_processing_utils import (
    FunctionEnvironment,
    get_function_credentials,
    get_function_environment,
    get_function_secrets,
    process_function_parameter_defaults,
)
from unitycatalog.ai.core.utils.json_argument_utils import _parameter_type, convert_json_argument
from unitycatalog.ai.core.utils.retry_utils import (
    SESSION_CHANGED_MESSAGE,
    SESSION_EXPIRED_MESSAGE,
    SESSION_HANDLE_INVALID_MESSAGE,
    SessionExpirationException,
    retry_on_session_expiration,
)
from unitycatalog.ai.test_utils.client_utils import client  # noqa: F401
from unitycatalog.ai.test_utils.function_utils import (
    CATALOG,
    async_int_func,
    generate_function_info_with_params,
    random_func_name,
)

SCHEMA = os.environ.get("SCHEMA", "ucai_core_test")


def test_get_function_errors(client: DatabricksFunctionClient):
    with pytest.raises(ValueError, match=r"Invalid function name"):
        client.get_function("test")

    with pytest.raises(ValueError, match=r"function name cannot include *"):
        client.get_function("catalog.schema.*")

    with pytest.raises(ValueError, match=r"function name cannot include *"):
        client.get_function("catalog.schema.some_func*")


@pytest.mark.parametrize(
    ("sql_body", "function_name"),
    [
        (
            "CREATE OR REPLACE FUNCTION a.b.test(s STRING) RETURNS STRING LANGUAGE PYTHON AS $$ return s $$",
            "a.b.test",
        ),
        (
            "CREATE TEMPORARY FUNCTION a.b.test(s STRING) RETURNS STRING LANGUAGE PYTHON AS $$ return s $$",
            "a.b.test",
        ),
        ("CREATE FUNCTION IF NOT EXISTS a.b.test() RETURN 123", "a.b.test"),
        (
            "CREATE FUNCTION `some-catalog`.`some-schema`.`test_function`() RETURN 123",
            "some-catalog.some-schema.test_function",
        ),
        (
            "CREATE FUNCTION `奇怪的catalog`.`some-schema`.test_function() RETURN 123",
            "奇怪的catalog.some-schema.test_function",
        ),
        (
            "CREATE OR REPLACE FUNCTION a.b.dep(s STRING) RETURNS STRING LANGUAGE PYTHON ENVIRONMENT (dependencies = ['some-dependency']) AS $$ return s $$",
            "a.b.dep",
        ),
    ],
)
def test_extract_function_name(sql_body, function_name):
    assert extract_function_name(sql_body) == function_name


@pytest.mark.parametrize(
    ("sql_body"),
    [
        "CREATE OR REPLACE FUNCTION test(s STRING) RETURNS STRING LANGUAGE PYTHON AS $$ return s $$",
        "CREATE FUNCTION a.test(s STRING) RETURNS STRING LANGUAGE PYTHON AS $$ return s $$",
        "CREATE TEMPORARY FUNCTION IF NOT EXISTS test(s STRING) RETURNS STRING LANGUAGE PYTHON AS $$ return s $$",
    ],
)
def test_invalid_function_name(sql_body):
    with pytest.raises(ValueError, match=r"Could not extract function name from the sql body"):
        extract_function_name(sql_body)


@pytest.mark.parametrize(
    "sql_body",
    [
        "CREATE OR REPLACE FUNCTION (s STRING) RETURNS STRING LANGUAGE PYTHON AS $$ return s $$",
        "CREATE FUNCTION RETURNS STRING LANGUAGE PYTHON AS $$ return s $$",
        "CREATE FUNCTION a.b. RETURNS STRING LANGUAGE PYTHON AS $$ return s $$",
        "UPDATE FUNCTION a.b.test(s STRING) RETURNS STRING LANGUAGE PYTHON AS $$ return s $$",
    ],
)
def test_extract_function_name_error(sql_body):
    with pytest.raises(ValueError, match="Could not extract function name from the sql body."):
        extract_function_name(sql_body)


@pytest.mark.parametrize(
    ("param_value", "param_info"),
    [
        (
            [1, 2, 3],
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.ARRAY, type_text="array<int>", position=0
            ),
        ),
        (
            ("a", "b"),
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.ARRAY, type_text="array<string>", position=1
            ),
        ),
        (
            "SEVMTE8=",
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.BINARY, type_text="binary", position=2
            ),
        ),
        (
            True,
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.BOOLEAN, type_text="boolean", position=3
            ),
        ),
        (
            123456,
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.BYTE, type_text="byte", position=4
            ),
        ),
        (
            "some_char",
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.CHAR, type_text="char", position=5
            ),
        ),
        (
            datetime.date(2024, 8, 19),
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.DATE, type_text="date", position=6
            ),
        ),
        (
            "2024-08-19",
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.DATE, type_text="date", position=7
            ),
        ),
        (
            123.45,
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.DECIMAL, type_text="decimal", position=8
            ),
        ),
        (
            Decimal("123.45"),
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.DECIMAL, type_text="decimal", position=9
            ),
        ),
        (
            123.45,
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.DOUBLE, type_text="double", position=10
            ),
        ),
        (
            123.45,
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.FLOAT, type_text="float", position=11
            ),
        ),
        (
            123,
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.INT, type_text="int", position=12
            ),
        ),
        (
            datetime.timedelta(days=1, hours=3),
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.INTERVAL,
                type_text="interval day to second",
                position=13,
            ),
        ),
        (
            "INTERVAL '1 3:00:00' DAY TO SECOND",
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.INTERVAL,
                type_text="interval day to second",
                position=14,
            ),
        ),
        (
            123,
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.LONG, type_text="long", position=15
            ),
        ),
        (
            {"a": 1, "b": 2},
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.MAP, type_text="map<string, int>", position=16
            ),
        ),
        (
            {"a": [1, 2, 3], "b": [4, 5, 6]},
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.MAP,
                type_text="map<string, array<int>>",
                position=17,
            ),
        ),
        (
            123,
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.SHORT, type_text="short", position=18
            ),
        ),
        (
            "some_string",
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.STRING, type_text="string", position=19
            ),
        ),
        (
            {"spark": 123},
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.STRUCT, type_text="struct<spark:int>", position=20
            ),
        ),
        (
            datetime.datetime(2024, 8, 19, 11, 2, 3),
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.TIMESTAMP, type_text="timestamp", position=21
            ),
        ),
        (
            "2024-08-19T11:02:03",
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.TIMESTAMP, type_text="timestamp", position=22
            ),
        ),
        (
            datetime.datetime(2024, 8, 19, 11, 2, 3),
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.TIMESTAMP_NTZ,
                type_text="timestamp_ntz",
                position=23,
            ),
        ),
        (
            "2024-08-19T11:02:03",
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.TIMESTAMP_NTZ,
                type_text="timestamp_ntz",
                position=24,
            ),
        ),
        (
            {"key": "value", "list": [1, 2, 3]},
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.VARIANT,
                type_text="variant",
                position=25,
            ),
        ),
    ],
)
def test_validate_param_type(client: DatabricksFunctionClient, param_value, param_info):
    client._validate_param_type(param_value, param_info)


@pytest.mark.parametrize(
    ("type_name", "type_text"),
    [
        (ColumnTypeName.FLOAT, "float"),
        (ColumnTypeName.DOUBLE, "double"),
        (ColumnTypeName.DECIMAL, "decimal(10,2)"),
    ],
)
@pytest.mark.parametrize("param_value", [2, 0, -7])
def test_validate_param_type_accepts_int_for_floating_point_types(
    client: DatabricksFunctionClient, param_value, type_name, type_text
):
    client._validate_param_type(
        param_value,
        FunctionParameterInfo("radius", type_name=type_name, type_text=type_text, position=0),
    )


@pytest.mark.parametrize(
    ("type_name", "type_text"),
    [
        (ColumnTypeName.FLOAT, "float"),
        (ColumnTypeName.DOUBLE, "double"),
        (ColumnTypeName.DECIMAL, "decimal(10,2)"),
    ],
)
@pytest.mark.parametrize("param_value", [True, False])
def test_validate_param_type_rejects_bool_for_floating_point_types(
    client: DatabricksFunctionClient, param_value, type_name, type_text
):
    with pytest.raises(ValueError, match=rf"Parameter radius should be of type {type_name.value}"):
        client._validate_param_type(
            param_value,
            FunctionParameterInfo("radius", type_name=type_name, type_text=type_text, position=0),
        )


def test_validate_param_type_errors(client: DatabricksFunctionClient):
    with pytest.raises(ValueError, match=r"Parameter a should be of type STRING"):
        client._validate_param_type(
            123,
            FunctionParameterInfo(
                "a", type_name=ColumnTypeName.STRING, type_text="string", position=0
            ),
        )

    with pytest.raises(ValueError, match=r"Invalid datetime string"):
        client._validate_param_type(
            "2024/08/19",
            FunctionParameterInfo(
                "param", type_name=ColumnTypeName.DATE, type_text="date", position=0
            ),
        )

    with pytest.raises(
        ValueError, match=r"python timedelta can only be used for day-time interval"
    ):
        client._validate_param_type(
            datetime.timedelta(days=1),
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.INTERVAL,
                type_text="interval year to month",
                position=0,
            ),
        )

    with pytest.raises(ValueError, match=r"Invalid interval string"):
        client._validate_param_type(
            "INTERVAL '10-0' YEAR TO MONTH",
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.INTERVAL,
                type_text="interval day to second",
                position=0,
            ),
        )

    with pytest.raises(
        ValueError, match=r"The string input for column type BINARY must be base64 encoded"
    ):
        client._validate_param_type(
            "some_string",
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.BINARY,
                type_text="binary",
                position=0,
            ),
        )

    with pytest.raises(ValueError, match=r"VARIANT dictionary keys must be strings"):
        client._validate_param_type(
            {1: "a", 2: "b"},
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.VARIANT,
                type_text="variant",
                position=0,
            ),
        )

    with pytest.raises(ValueError, match=r"Unsupported type for VARIANT"):
        client._validate_param_type(
            tuple([1, 2, 3]),
            FunctionParameterInfo(
                "param",
                type_name=ColumnTypeName.VARIANT,
                type_text="variant",
                position=0,
            ),
        )


@pytest.mark.parametrize("parameter_default", ["NULL", "null", " Null "])
def test_validate_param_type_accepts_none_for_null_default(
    client: DatabricksFunctionClient, parameter_default
):
    client._validate_param_type(
        None,
        FunctionParameterInfo(
            "nick",
            type_name=ColumnTypeName.STRING,
            type_text="string",
            position=0,
            parameter_default=parameter_default,
        ),
    )


@pytest.mark.parametrize("parameter_default", [None, "'NULL'"])
def test_validate_param_type_rejects_none_without_null_default(
    client: DatabricksFunctionClient, parameter_default
):
    with pytest.raises(ValueError, match=r"Parameter nick should be of type STRING"):
        client._validate_param_type(
            None,
            FunctionParameterInfo(
                "nick",
                type_name=ColumnTypeName.STRING,
                type_text="string",
                position=0,
                parameter_default=parameter_default,
            ),
        )


@pytest.fixture
def good_function_info():
    func_name = random_func_name(schema=SCHEMA).split(".")[-1]
    return FunctionInfo(
        catalog_name=CATALOG,
        schema_name=SCHEMA,
        name=func_name,
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    "a", type_name=ColumnTypeName.INT, type_text="int", position=0
                ),
                FunctionParameterInfo(
                    "b", type_name=ColumnTypeName.STRING, type_text="string", position=1
                ),
            ]
        ),
        data_type=ColumnTypeName.STRING,
        external_language="Python",
        comment="test function",
        routine_body=CreateFunctionRoutineBody.EXTERNAL,
        routine_definition="return str(a) + b",
        full_data_type="STRING",
        return_params=FunctionParameterInfos(),
        routine_dependencies=DependencyList(),
        parameter_style=CreateFunctionParameterStyle.S,
        is_deterministic=False,
        sql_data_access=CreateFunctionSqlDataAccess.NO_SQL,
        is_null_call=False,
        security_type=CreateFunctionSecurityType.DEFINER,
        specific_name=func_name,
    )


def test_create_python_function_with_invalid_arguments(client: DatabricksFunctionClient):
    def invalid_func(self, x: int) -> str:
        """
        Function with 'self' in the argument.

        Args:
            x: An integer to convert to a string.
        """
        return str(x)

    with pytest.raises(
        ValueError, match="Parameter 'self' is not allowed in the function signature."
    ):
        client.create_python_function(func=invalid_func, catalog=CATALOG, schema=SCHEMA)

    def another_invalid_func(cls, x: int) -> str:
        """
        Function with 'cls' in the argument.

        Args:
            x: An integer to convert to a string.
        """
        return str(x)

    with pytest.raises(
        ValueError, match="Parameter 'cls' is not allowed in the function signature."
    ):
        client.create_python_function(func=another_invalid_func, catalog=CATALOG, schema=SCHEMA)


def test_create_python_function_missing_return_type(client: DatabricksFunctionClient):
    def missing_return_type_func(a: int, b: int):
        """A function that lacks a return type."""
        return a + b

    with pytest.raises(
        ValueError,
        match="Return type for function 'missing_return_type_func' is not defined. Please provide a return type.",
    ):
        client.create_python_function(func=missing_return_type_func, catalog=CATALOG, schema=SCHEMA)


def test_create_python_function_not_callable(client: DatabricksFunctionClient):
    scalar = 42

    with pytest.raises(ValueError, match="The provided function is not callable"):
        client.create_python_function(func=scalar, catalog=CATALOG, schema=SCHEMA)


def test_create_python_function_rejects_async_function(client: DatabricksFunctionClient):
    client.create_function = MagicMock()

    with pytest.raises(ValueError, match="is an async function"):
        client.create_python_function(func=async_int_func, catalog=CATALOG, schema=SCHEMA)

    client.create_function.assert_not_called()


def test_create_wrapped_function_rejects_async_function(client: DatabricksFunctionClient):
    client.create_function = MagicMock()

    with pytest.raises(ValueError, match="is an async function"):
        client.create_wrapped_function(
            primary_func=async_int_func, functions=[], catalog=CATALOG, schema=SCHEMA
        )

    client.create_function.assert_not_called()


def test_function_with_invalid_list_return_type(client: DatabricksFunctionClient):
    def func_with_invalid_list_return(a: int) -> List:
        """A function returning a list without specifying the element type."""
        return list(range(a))

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in return type for function 'func_with_invalid_list_return': typing.List. Please define the inner types, e.g., List[int], Tuple[str, ...], Dict[str, int]."
        ),
    ):
        client.create_python_function(
            func=func_with_invalid_list_return, catalog=CATALOG, schema=SCHEMA
        )


def test_function_with_invalid_dict_return_type(client: DatabricksFunctionClient):
    def func_with_invalid_dict_return(a: int) -> Dict:
        """A function returning a dict without specifying key and value types."""
        return {f"key_{i}": i for i in range(a)}

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in return type for function 'func_with_invalid_dict_return': typing.Dict. Please define the inner types, e.g., List[int], Tuple[str, ...], Dict[str, int]."
        ),
    ):
        client.create_python_function(
            func=func_with_invalid_dict_return, catalog=CATALOG, schema=SCHEMA
        )


def test_function_with_union_return_type(client: DatabricksFunctionClient):
    def func_with_union_return(a: int) -> Union[str, int]:
        """A function returning a union type."""
        return a if a % 2 == 0 else str(a)

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in return type for function 'func_with_union_return': typing.Union[str, int]. Union types are not supported in return types."
        ),
    ):
        client.create_python_function(func=func_with_union_return, catalog=CATALOG, schema=SCHEMA)


class MockClient:
    def __init__(self, error_message):
        self.call_count = 0
        self.refresh_count = 0
        self._is_default_client = True
        self.error_message = error_message

    @retry_on_session_expiration
    def mock_function(self):
        if self.call_count < 2:
            self.call_count += 1
            raise SessionExpirationException(self.error_message)
        return "Success"

    def refresh_client_and_session(self):
        self.refresh_count += 1


@pytest.mark.parametrize(
    "error_message",
    [
        SESSION_EXPIRED_MESSAGE,
        SESSION_CHANGED_MESSAGE,
        SESSION_HANDLE_INVALID_MESSAGE,
    ],
)
def test_retry_on_session_expiration_varied_messages(error_message, caplog):
    caplog.set_level(logging.INFO)
    client = MockClient(error_message=error_message)

    result = client.mock_function()

    assert result == "Success"
    assert client.call_count == 2
    assert client.refresh_count == 2
    assert "Successfully re-acquired connection to a serverless instance." in caplog.text


@patch("time.sleep", return_value=None)
@pytest.mark.parametrize(
    "error_message",
    [
        SESSION_EXPIRED_MESSAGE,
        SESSION_CHANGED_MESSAGE,
        SESSION_HANDLE_INVALID_MESSAGE,
    ],
)
def test_retry_on_session_expiration_exceeds_attempts(mock_sleep, error_message):
    client = MockClient(error_message=error_message)

    @retry_on_session_expiration
    def mock_function_always_fail(self):
        self.call_count += 1
        raise SessionExpirationException(self.error_message)

    client.mock_function = mock_function_always_fail.__get__(client)

    with pytest.raises(
        RuntimeError,
        match=f"Failed to execute mock_function_always_fail after {UCAI_DATABRICKS_SESSION_RETRY_MAX_ATTEMPTS.get()} attempts",
    ):
        client.mock_function()

    assert client.call_count == UCAI_DATABRICKS_SESSION_RETRY_MAX_ATTEMPTS.get()
    assert client.refresh_count == UCAI_DATABRICKS_SESSION_RETRY_MAX_ATTEMPTS.get() - 1


@pytest.fixture
def mock_function_info():
    mock_function_info = MagicMock()
    mock_function_info.full_name = "catalog.schema.function_name"
    mock_function_info.catalog_name = "catalog"
    mock_function_info.schema_name = "schema"
    mock_function_info.name = "function_name"
    mock_function_info.data_type = "SCALAR"
    mock_function_info.input_params.parameters = []
    return mock_function_info


@pytest.fixture
def mock_spark_session():
    with patch("databricks.connect.session.DatabricksSession") as mock_session:
        mock_spark_session = mock_session.builder.getOrCreate.return_value
        yield mock_spark_session


@pytest.fixture
def mock_workspace_client():
    with patch("databricks.sdk.WorkspaceClient") as mock_workspace_client:
        mock_client_instance = mock_workspace_client.return_value
        yield mock_client_instance


def test_execute_function_success(mock_workspace_client, mock_spark_session, mock_function_info):
    class MockResult:
        def collect(self):
            return [[42]]

    mock_spark_session.sql.return_value = MockResult()

    client = DatabricksFunctionClient(client=mock_workspace_client)

    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session

    client.get_function = MagicMock(return_value=mock_function_info)

    result = client.execute_function("catalog.schema.function_name")

    assert result.value == "42"
    assert result.format == "SCALAR"
    assert not result.truncated

    expected_sql = "SELECT `catalog`.`schema`.`function_name`()"
    mock_spark_session.sql.assert_called_with(sqlQuery=expected_sql, args=None)


def test_execute_function_with_retry(mock_workspace_client, mock_spark_session, mock_function_info):
    with patch("time.sleep", return_value=None):
        call_count = {"count": 0}

        def side_effect(*args, **kwargs):
            call_count["count"] += 1
            if call_count["count"] == 1:
                raise Exception("session_id is no longer usable")
            else:

                class MockResult:
                    def collect(self):
                        return [[42]]

                return MockResult()

        mock_spark_session.sql.side_effect = side_effect

        client = DatabricksFunctionClient(client=mock_workspace_client)
        client.set_spark_session = MagicMock()
        client.spark = mock_spark_session
        client._is_default_client = True

        client.get_function = MagicMock(return_value=mock_function_info)
        client.refresh_client_and_session = MagicMock()

        result = client.execute_function("catalog.schema.function_name")

        assert result.value == "42"
        assert result.format == "SCALAR"
        assert not result.truncated

        client.refresh_client_and_session.assert_called_once()
        expected_sql = "SELECT `catalog`.`schema`.`function_name`()"
        mock_spark_session.sql.assert_called_with(sqlQuery=expected_sql, args=None)
        assert mock_spark_session.sql.call_count == 2
        assert client.refresh_client_and_session.call_count == 1


def test_create_function_with_retry(mock_workspace_client, mock_spark_session):
    with patch("time.sleep", return_value=None) as mock_time_sleep:
        sql_function_body = f"""CREATE FUNCTION catalog.schema.test(s STRING)
RETURNS STRING
LANGUAGE PYTHON
AS $$
    return s
$$
"""

        mock_spark_session.sql.side_effect = [
            SessionExpirationException("session_id is no longer usable"),
            None,
        ]

        client = DatabricksFunctionClient(client=mock_workspace_client)
        client._is_default_client = True
        client.set_spark_session = MagicMock()
        client.spark = mock_spark_session

        mock_function_info = MagicMock()
        client.get_function = MagicMock(return_value=mock_function_info)
        client.refresh_client_and_session = MagicMock()

        result = client.create_function(sql_function_body=sql_function_body)

        assert result == mock_function_info

        client.refresh_client_and_session.assert_called_once()

        assert mock_spark_session.sql.call_count == 2
        mock_spark_session.sql.assert_called_with(sql_function_body)

        expected_function_name = extract_function_name(sql_function_body)
        client.get_function.assert_called_with(expected_function_name)

        assert mock_time_sleep.call_count == 1


def test_create_function_retry_exceeds_attempts(mock_workspace_client, mock_spark_session):
    with patch("time.sleep", return_value=None) as mock_time_sleep:
        sql_function_body = """CREATE FUNCTION `catalog`.`schema`.`function_name`()
RETURNS INT
AS $$ return 1 $$"""

        mock_spark_session.sql.side_effect = SessionExpirationException(
            "session_id is no longer usable"
        )

        client = DatabricksFunctionClient(client=mock_workspace_client)
        client._is_default_client = True
        client.set_spark_session = MagicMock()
        client.spark = mock_spark_session
        client.refresh_client_and_session = MagicMock()

        with pytest.raises(RuntimeError, match="Failed to execute create_function after"):
            client.create_function(sql_function_body=sql_function_body)

        max_attempts = UCAI_DATABRICKS_SESSION_RETRY_MAX_ATTEMPTS.get()
        assert client.refresh_client_and_session.call_count == max_attempts - 1
        assert mock_spark_session.sql.call_count == max_attempts
        assert mock_time_sleep.call_count == max_attempts - 1


def test_no_retry_with_custom_client(mock_workspace_client, mock_spark_session, mock_function_info):
    mock_spark_session.sql.side_effect = SessionExpirationException(
        "session_id is no longer usable"
    )

    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client._is_default_client = False

    client.get_function = MagicMock(return_value=mock_function_info)

    client.refresh_client_and_session = MagicMock()

    with pytest.raises(
        RuntimeError,
        match="Failed to execute _execute_uc_functions_with_serverless due to session expiration. "
        "Unable to automatically refresh session when using a custom client.",
    ):
        client.execute_function("catalog.schema.function_name")

    client.refresh_client_and_session.assert_not_called()

    assert mock_spark_session.sql.call_count == 1


def create_mock_function_info():
    return FunctionInfo(
        catalog_name="catalog",
        schema_name="schema",
        name="mock_function",
        data_type=ColumnTypeName.STRING,
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="a",
                    type_name=ColumnTypeName.INT,
                    type_text="int",
                    position=0,
                ),
                FunctionParameterInfo(
                    name="b",
                    type_name=ColumnTypeName.STRING,
                    type_text="string",
                    position=1,
                ),
            ]
        ),
    )


def test_execute_function_with_mock_string_input(
    mock_workspace_client, mock_spark_session, mock_function_info
):
    mock_function_info.input_params = FunctionParameterInfos(
        parameters=[
            FunctionParameterInfo(
                name="a",
                type_name=ColumnTypeName.INT,
                type_text="int",
                position=0,
            ),
            FunctionParameterInfo(
                name="b",
                type_name=ColumnTypeName.STRING,
                type_text="string",
                position=1,
            ),
        ]
    )
    mock_function_info.catalog_name = "catalog"
    mock_function_info.schema_name = "schema"
    mock_function_info.name = "mock_function"

    parameters = {
        "a": 1,
        "b": "def func():\n    print('Hello, world!')",
    }
    expected_sql = f"SELECT `catalog`.`schema`.`mock_function`(:a,:b)"

    client = DatabricksFunctionClient(client=mock_workspace_client)

    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client.get_function = MagicMock(return_value=mock_function_info)

    mock_result = MagicMock()
    mock_result.collect.return_value = [[f"1-{parameters['b']}"]]
    mock_spark_session.sql.return_value = mock_result

    result = client.execute_function("catalog.schema.mock_function", parameters=parameters)

    mock_spark_session.sql.assert_called_once_with(sqlQuery=expected_sql, args=parameters)

    expected_result = f"1-{parameters['b']}"
    assert result.value == expected_result


def test_execute_function_with_genai_code_input(
    mock_workspace_client, mock_spark_session, mock_function_info
):
    mock_function_info.input_params = FunctionParameterInfos(
        parameters=[
            FunctionParameterInfo(
                name="a",
                type_name=ColumnTypeName.INT,
                type_text="int",
                position=0,
            ),
            FunctionParameterInfo(
                name="b",
                type_name=ColumnTypeName.STRING,
                type_text="string",
                position=1,
            ),
        ]
    )
    mock_function_info.catalog_name = "catalog"
    mock_function_info.schema_name = "schema"
    mock_function_info.name = "mock_function"

    genai_code = """def greet(name):
    print(f"Hello, {name}!")

greet("World")"""

    parameters = {
        "a": 1,
        "b": genai_code,
    }
    expected_sql = f"SELECT `catalog`.`schema`.`mock_function`(:a,:b)"

    client = DatabricksFunctionClient(client=mock_workspace_client)

    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session

    client.get_function = MagicMock(return_value=mock_function_info)

    mock_result = MagicMock()
    mock_result.collect.return_value = [[f"1-{genai_code}"]]
    mock_spark_session.sql.return_value = mock_result

    result = client.execute_function("catalog.schema.mock_function", parameters=parameters)

    mock_spark_session.sql.assert_called_once_with(sqlQuery=expected_sql, args=parameters)

    assert result.value == f"1-{genai_code}"


def test_execute_function_with_variant_input(
    mock_workspace_client, mock_spark_session, mock_function_info
):
    mock_function_info.input_params = FunctionParameterInfos(
        parameters=[
            FunctionParameterInfo(
                name="a",
                type_name=ColumnTypeName.INT,
                type_text="int",
                position=0,
            ),
            FunctionParameterInfo(
                name="b",
                type_name=ColumnTypeName.VARIANT,
                type_text="variant",
                position=1,
            ),
        ]
    )
    mock_function_info.catalog_name = "catalog"
    mock_function_info.schema_name = "schema"
    mock_function_info.name = "mock_function"

    variant_value = {"key": "value", "list": [1, 2, 3]}
    parameters = {
        "a": 10,
        "b": variant_value,
    }
    expected_sql = 'SELECT `catalog`.`schema`.`mock_function`(:a,parse_json(\'{"key": "value", "list": [1, 2, 3]}\'))'
    expected_args = {"a": 10}

    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client.get_function = MagicMock(return_value=mock_function_info)

    result_str = f"10-{json.dumps(variant_value)}"
    mock_result = MagicMock()
    mock_result.collect.return_value = [[result_str]]
    mock_spark_session.sql.return_value = mock_result

    result = client.execute_function("catalog.schema.mock_function", parameters=parameters)

    mock_spark_session.sql.assert_called_once_with(sqlQuery=expected_sql, args=expected_args)
    assert result.value == result_str


def test_execute_function_warnings_missing_descriptions(mock_workspace_client, mock_spark_session):
    import warnings

    # Create a FunctionInfo object without parameter or function descriptions
    func_info = FunctionInfo(
        catalog_name="catalog",
        schema_name="schema",
        name="mock_function",
        data_type=ColumnTypeName.STRING,
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="a",
                    type_name=ColumnTypeName.INT,
                    type_text="int",
                    position=0,
                    comment=None,
                ),
                FunctionParameterInfo(
                    name="b",
                    type_name=ColumnTypeName.STRING,
                    type_text="string",
                    position=1,
                    comment="",
                ),
            ]
        ),
        comment=None,
    )

    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client.get_function = MagicMock(return_value=func_info)

    mock_result = MagicMock()
    mock_result.collect.return_value = [["test_result"]]
    mock_spark_session.sql.return_value = mock_result

    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")

        client.execute_function("catalog.schema.mock_function", parameters={"a": 1, "b": "test"})

        assert len(w) == 2

        messages = [str(warning.message) for warning in w]

        assert any(
            "The following parameters do not have descriptions: a, b" in msg for msg in messages
        ), "Warning about missing parameter descriptions was not issued."

        assert any(
            "The function mock_function does not have a description." in msg for msg in messages
        ), "Warning about missing function description was not issued."


def test_create_python_function_with_dependencies(client: DatabricksFunctionClient):
    def sample_func(a: int, b: str) -> str:
        """
        Sample function that concatenates an integer and a string.

        Args:
            a (int): An integer value.
            b (str): A string value.

        Returns:
            str: The concatenated result.
        """
        return f"{a}-{b}"

    dependencies = ["numpy", "pandas"]

    expected_sql_body = (
        "CREATE OR REPLACE FUNCTION catalog.schema.sample_func(a INT, b STRING) "
        "RETURNS STRING "
        "LANGUAGE PYTHON "
        "ENVIRONMENT (dependencies = ['numpy', 'pandas'], environment_version = 'None') "
        "AS $$\n"
        "import numpy\n"
        "import pandas\n"
        "def sample_func(a: int, b: str) -> str:\n"
        '    return f"{a}-{b}"\n'
        "$$;"
    )

    with patch(
        "unitycatalog.ai.core.databricks.generate_sql_function_body",
        return_value=expected_sql_body,
    ) as mock_generate_sql:
        mock_function_info = create_mock_function_info()
        client.create_function = MagicMock(return_value=mock_function_info)

        result = client.create_python_function(
            func=sample_func,
            catalog="catalog",
            schema="schema",
            dependencies=dependencies,
        )

        mock_generate_sql.assert_called_once_with(
            func=sample_func,
            catalog="catalog",
            schema="schema",
            replace=False,
            dependencies=dependencies,
            environment_version="None",
            credentials=None,
            secrets=None,
        )

        client.create_function.assert_called_once_with(sql_function_body=expected_sql_body)

        assert result == mock_function_info


def test_create_python_function_with_environment_version(client: DatabricksFunctionClient):
    def another_sample_func(x: float, y: float) -> float:
        """
        Function to add two floating-point numbers.

        Args:
            x (float): First number.
            y (float): Second number.

        Returns:
            float: The sum of x and y.
        """
        return x + y

    environment_version = "1"

    expected_sql_body = (
        "CREATE OR REPLACE FUNCTION catalog.schema.another_sample_func(x DOUBLE, y DOUBLE) "
        "RETURNS DOUBLE "
        "LANGUAGE PYTHON "
        "ENVIRONMENT (environment_version = '1') "
        "AS $$\n"
        "def another_sample_func(x: float, y: float) -> float:\n"
        "    return x + y\n"
        "$$;"
    )

    with patch(
        "unitycatalog.ai.core.databricks.generate_sql_function_body",
        return_value=expected_sql_body,
    ) as mock_generate_sql:
        mock_function_info = create_mock_function_info()
        client.create_function = MagicMock(return_value=mock_function_info)

        result = client.create_python_function(
            func=another_sample_func,
            catalog="catalog",
            schema="schema",
            environment_version=environment_version,
        )

        mock_generate_sql.assert_called_once_with(
            func=another_sample_func,
            catalog="catalog",
            schema="schema",
            replace=False,
            dependencies=None,
            environment_version=environment_version,
            credentials=None,
            secrets=None,
        )

        client.create_function.assert_called_once_with(sql_function_body=expected_sql_body)

        assert result == mock_function_info


def test_warehouse_id_is_stored(mock_workspace_client):
    """warehouse_id passed via **kwargs is stored on the client without a warning."""
    client = DatabricksFunctionClient(client=mock_workspace_client, warehouse_id="abc123")
    assert client.warehouse_id == "abc123"


def test_warehouse_id_skips_spark_session(mock_workspace_client):
    """When warehouse_id is set, no Spark session is initialised."""
    with patch.object(
        DatabricksFunctionClient,
        "set_spark_session",
        side_effect=AssertionError("should not be called"),
    ):
        client = DatabricksFunctionClient(client=mock_workspace_client, warehouse_id="abc123")
    assert client.spark is None


def test_warehouse_id_absent_by_default(mock_workspace_client, mock_spark_session):
    """Without warehouse_id the attribute is None and serverless is used."""
    client = DatabricksFunctionClient(client=mock_workspace_client)
    assert client.warehouse_id is None


def test_execute_function_with_warehouse_scalar(mock_workspace_client, mock_function_info):
    """Scalar function execution succeeds through a warehouse."""
    from databricks.sdk.service.sql import StatementState

    mock_response = MagicMock()
    mock_response.status.state = StatementState.SUCCEEDED
    mock_response.statement_id = "stmt-1"
    mock_response.manifest.truncated = False
    mock_response.manifest.schema.columns = [MagicMock(name="result")]
    mock_response.result.data_array = [["hello"]]

    mock_workspace_client.statement_execution.execute_statement.return_value = mock_response

    client = DatabricksFunctionClient(client=mock_workspace_client, warehouse_id="wh-1")
    client.get_function = MagicMock(return_value=mock_function_info)

    result = client.execute_function("catalog.schema.function_name")

    assert result.value == "hello"
    assert result.format == "SCALAR"
    mock_workspace_client.statement_execution.execute_statement.assert_called_once()
    call_kwargs = mock_workspace_client.statement_execution.execute_statement.call_args.kwargs
    assert call_kwargs["warehouse_id"] == "wh-1"


def test_execute_function_with_warehouse_polls_on_pending(
    mock_workspace_client, mock_function_info
):
    """Client polls until the statement finishes when the first response is PENDING."""
    from databricks.sdk.service.sql import StatementState

    pending_response = MagicMock()
    pending_response.status.state = StatementState.PENDING
    pending_response.statement_id = "stmt-2"

    succeeded_response = MagicMock()
    succeeded_response.status.state = StatementState.SUCCEEDED
    succeeded_response.manifest.truncated = False
    succeeded_response.result.data_array = [["42"]]

    mock_workspace_client.statement_execution.execute_statement.return_value = pending_response
    mock_workspace_client.statement_execution.get_statement.return_value = succeeded_response

    client = DatabricksFunctionClient(client=mock_workspace_client, warehouse_id="wh-2")
    client.get_function = MagicMock(return_value=mock_function_info)

    with patch("time.sleep"):
        result = client.execute_function("catalog.schema.function_name")

    assert result.value == "42"
    mock_workspace_client.statement_execution.get_statement.assert_called_once_with("stmt-2")


def test_execute_function_with_warehouse_failed_state(mock_workspace_client, mock_function_info):
    """An error result is returned when the statement reaches FAILED state."""
    from databricks.sdk.service.sql import StatementState

    mock_response = MagicMock()
    mock_response.status.state = StatementState.FAILED
    mock_response.status.error.error_code = "RUNTIME_ERROR"
    mock_response.status.error.message = "something went wrong"
    mock_response.statement_id = "stmt-3"

    mock_workspace_client.statement_execution.execute_statement.return_value = mock_response

    client = DatabricksFunctionClient(client=mock_workspace_client, warehouse_id="wh-3")
    client.get_function = MagicMock(return_value=mock_function_info)

    result = client.execute_function("catalog.schema.function_name")

    assert result.error is not None
    assert "RUNTIME_ERROR" in result.error


EXACT_DECIMALS = [
    ("decimal(38,2)", "12345678901234567.89"),
    ("decimal(38,18)", "1E-18"),
    ("decimal(38,18)", "-0.000000000000000001"),
]


def decimal_function_info(type_text: str, default: str | None = None) -> FunctionInfo:
    function_info = generate_function_info_with_params(
        {"amount": (type_text, type_text)}, routine_definition="return str(amount)"
    )
    function_info.input_params.parameters[0].parameter_default = default
    return function_info


@pytest.mark.parametrize(("type_text", "value"), EXACT_DECIMALS)
def test_execute_function_with_warehouse_sends_exact_decimal(
    mock_workspace_client, type_text, value
):
    from databricks.sdk.service.sql import StatementState

    mock_response = MagicMock()
    mock_response.status.state = StatementState.SUCCEEDED
    mock_response.result.data_array = [["ok"]]
    mock_workspace_client.statement_execution.execute_statement.return_value = mock_response
    client = DatabricksFunctionClient(client=mock_workspace_client, warehouse_id="wh-1")
    client.get_function = MagicMock(return_value=decimal_function_info(type_text))

    client.execute_function("catalog.schema.test", {"amount": Decimal(value)})

    parameters = mock_workspace_client.statement_execution.execute_statement.call_args.kwargs[
        "parameters"
    ]
    amount = next(p for p in parameters if p.name == "amount")
    assert (Decimal(amount.value), amount.type) == (Decimal(value), type_text)
    assert "E" not in amount.value.upper()


@pytest.mark.parametrize(
    ("type_text", "value"),
    [
        *EXACT_DECIMALS,
        # More digits than Spark's maximum precision of 38, though the value fits the parameter.
        ("decimal(10,2)", "1." + "0" * 38),
        ("decimal(10,2)", str(Decimal(0.1))),
    ],
)
def test_execute_function_with_serverless_sends_exact_decimal(
    mock_workspace_client, mock_spark_session, type_text, value
):
    mock_spark_session.sql.return_value.collect.return_value = [["ok"]]
    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client.get_function = MagicMock(return_value=decimal_function_info(type_text))

    client.execute_function("catalog.schema.test", {"amount": Decimal(value)})

    sql_query = mock_spark_session.sql.call_args.kwargs["sqlQuery"]
    sent = mock_spark_session.sql.call_args.kwargs["args"]["amount"]
    assert f"CAST(:amount AS {type_text})" in sql_query
    assert Decimal(sent) == Decimal(value)
    assert "E" not in sent.upper()


class VariantVal:
    """Stands in for pyspark's VariantVal, which pyspark versions before 4.0 don't have."""

    def toJson(self):
        return '{"a":[1.10]}'


class UnknownValue:
    """Stands in for a result value of a type that has no JSON form, such as a newer pyspark's."""

    def __str__(self):
        return "unknown"


@pytest.mark.parametrize(
    ("spark_value", "expected"),
    [
        ("Ann", "Ann"),
        ("", ""),
        (None, None),
        (42, "42"),
        (1.5, "1.5"),
        (True, "true"),
        (Row(name="Ann", age=3), '{"name": "Ann", "age": 3}'),
        ([Row(a=1, b=None)], '[{"a": 1, "b": null}]'),
        ({"k": Row(a=[1, 2])}, '{"k": {"a": [1, 2]}}'),
        ({Row(a=1): "v"}, '{"{\\"a\\": 1}": "v"}'),
        (bytearray(b"\xff\x00"), "/wA="),
        (datetime.date(2024, 1, 2), "2024-01-02"),
        (datetime.datetime(2024, 1, 2, 3, 4, 5), "2024-01-02T03:04:05"),
        (Decimal("1.50"), "1.50"),
        (datetime.timedelta(days=1, seconds=5), "INTERVAL '1 0:0:5.000000' DAY TO SECOND"),
        (VariantVal(), '{"a":[1.10]}'),
        ([VariantVal()], '[{"a":[1.10]}]'),
        (Row(v=VariantVal()), '{"v": {"a":[1.10]}}'),
        ({"k": VariantVal()}, '{"k": {"a":[1.10]}}'),
        (Row(d=datetime.date(2024, 1, 2)), '{"d": "2024-01-02"}'),
        ([float("nan"), float("inf"), float("-inf")], '["NaN", "Infinity", "-Infinity"]'),
        (Row(x=float("nan")), '{"x": "NaN"}'),
        ({1.5: float("inf")}, '{"1.5": "Infinity"}'),
        (float("nan"), "NaN"),
        (datetime.time(3, 4, 5), "03:04:05"),
        (UnknownValue(), "unknown"),
        ([datetime.time(3, 4, 5)], '["03:04:05"]'),
        (Row(u=UnknownValue()), '{"u": "unknown"}'),
        ({datetime.time(3, 4, 5): UnknownValue()}, '{"03:04:05": "unknown"}'),
    ],
)
def test_execute_function_with_serverless_returns_json_text(
    mock_workspace_client, mock_spark_session, spark_value, expected
):
    mock_spark_session.sql.return_value.collect.return_value = [[spark_value]]
    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client.get_function = MagicMock(
        return_value=generate_function_info_with_params({"x": ("string", "string")})
    )

    result = client.execute_function("catalog.schema.test", {"x": "a"})

    assert (result.format, result.value, result.error) == ("SCALAR", expected, None)


@pytest.mark.parametrize(
    "spark_value",
    [
        Row("x", "x")(1, 0),
        [Row("x", "x")(1, 0)],
        {"k": Row("x", "x")(1, 0)},
        {Row("x", "x")(1, 0): "a", Row("x", "x")(2, 0): "b"},
    ],
)
def test_execute_function_with_serverless_rejects_duplicate_struct_field_names(
    mock_workspace_client, mock_spark_session, spark_value
):
    mock_spark_session.sql.return_value.collect.return_value = [[spark_value]]
    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client.get_function = MagicMock(
        return_value=generate_function_info_with_params({"x": ("string", "string")})
    )

    result = client.execute_function("catalog.schema.test", {"x": "a"})

    assert result.value is None
    assert "STRUCT result has duplicate field names: ['x', 'x']" in result.error


class ConnectTableResult:
    """
    Stands in for the DataFrame that Databricks Connect returns for a table function call. It
    holds the rows as an Arrow table, as the server sends them, and turns them into rows and
    pandas data with pyspark's own Spark Connect conversions.
    """

    def __init__(self, schema, data):
        import pyarrow as pa
        from pyspark.sql.pandas.types import to_arrow_schema

        arrow_schema = to_arrow_schema(schema)
        self.schema = schema
        self.columns = schema.names
        self.table = pa.table(
            [pa.array(data[f.name], type=arrow_schema.field(f.name).type) for f in schema],
            schema=arrow_schema,
        )

    def count(self):
        return self.table.num_rows

    def limit(self, n):
        return self

    def collect(self):
        try:
            from pyspark.sql.connect.conversion import ArrowTableToRowsConversion
        except ImportError:
            from pyspark.sql.conversion import ArrowTableToRowsConversion

        return ArrowTableToRowsConversion.convert(self.table, self.schema)

    def toPandas(self):
        # The steps of SparkConnectClient.to_pandas for a session in UTC.
        import pandas as pd
        from pyspark.sql.pandas.types import _create_converter_to_pandas

        pdf = self.table.to_pandas(coerce_temporal_nanoseconds=True)
        pdf.columns = self.columns
        return pd.concat(
            [
                _create_converter_to_pandas(
                    field.dataType,
                    field.nullable,
                    timezone="UTC",
                    struct_in_pandas="dict",
                    error_on_duplicated_field_names=True,
                )(pser)
                for (_, pser), field in zip(pdf.items(), self.schema.fields, strict=False)
            ],
            axis="columns",
        )


def _execute_table_function_with_serverless(mock_workspace_client, mock_spark_session, result):
    mock_spark_session.sql.return_value = result
    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    function_info = generate_function_info_with_params({"x": ("string", "string")})
    function_info.data_type = ColumnTypeName.TABLE_TYPE
    client.get_function = MagicMock(return_value=function_info)
    return client.execute_function("catalog.schema.test", {"x": "a"})


def _csv_rows(text):
    import csv
    import io

    return list(csv.reader(io.StringIO(text)))


@pytest.mark.parametrize(
    ("data_type", "values", "expected"),
    [
        # A numpy array's text drops the middle of a long array: "[   0    1    2 ... 1199]".
        (ArrayType(LongType()), [list(range(1200))], [json.dumps(list(range(1200)))]),
        # A numpy array's text rounds doubles to 8 digits: "[1.12345679]".
        (ArrayType(DoubleType()), [[1.123456789012, 2.5]], ["[1.123456789012, 2.5]"]),
        (ArrayType(StringType()), [["a", "b,c"]], ['["a", "b,c"]']),
        # A BIGINT column with a NULL became doubles: "9007199254740992.0".
        (LongType(), [9007199254740993, None], ["9007199254740993", ""]),
        (IntegerType(), [7, None], ["7", ""]),
        (
            StructType().add("name", StringType()).add("vals", ArrayType(IntegerType())),
            [{"name": "Ann", "vals": [1, 2]}],
            ['{"name": "Ann", "vals": [1, 2]}'],
        ),
        (MapType(StringType(), IntegerType()), [[("k", 1)]], ['{"k": 1}']),
        (BooleanType(), [True, False], ["true", "false"]),
        (BinaryType(), [b"\xff\x00"], ["/wA="]),
        (DateType(), [datetime.date(2024, 1, 2)], ["2024-01-02"]),
        (DecimalType(38, 18), [Decimal("1.100000000000000000")], ["1.100000000000000000"]),
        (StringType(), ["", 'say "hi"'], ["", 'say "hi"']),
        # collect() widens a FLOAT to a double: "0.10000000149011612".
        (FloatType(), [0.1, None, 16777216.0], ["0.1", "", "16777216.0"]),
        (
            StructType()
            .add("f", FloatType())
            .add("fs", ArrayType(FloatType()))
            .add("m", MapType(FloatType(), FloatType())),
            [{"f": 0.1, "fs": [0.2, None], "m": [(0.3, 0.7)]}],
            ['{"f": 0.1, "fs": [0.2, null], "m": {"0.3": 0.7}}'],
        ),
        (
            TimestampNTZType(),
            [datetime.datetime(2024, 1, 2, 3, 4, 5, 678900), None],
            ["2024-01-02T03:04:05.678900", ""],
        ),
    ],
    ids=lambda v: v.simpleString() if hasattr(v, "simpleString") else None,
)
def test_execute_table_function_with_serverless_returns_exact_values(
    mock_workspace_client, mock_spark_session, data_type, values, expected
):
    schema = StructType().add("c", data_type)
    result = _execute_table_function_with_serverless(
        mock_workspace_client, mock_spark_session, ConnectTableResult(schema, {"c": values})
    )

    assert (result.format, result.error, result.truncated) == ("CSV", None, False)
    assert _csv_rows(result.value) == [["c"]] + [[v] for v in expected]


def test_execute_table_function_with_serverless_returns_timestamps_in_local_time(
    mock_workspace_client, mock_spark_session, monkeypatch
):
    if hasattr(time, "tzset"):
        monkeypatch.setenv("TZ", "Asia/Kolkata")
        time.tzset()
    try:
        instant = datetime.datetime(2024, 1, 2, 3, 4, 5, 678900, tzinfo=datetime.timezone.utc)
        schema = StructType().add("c", TimestampType())
        result = _execute_table_function_with_serverless(
            mock_workspace_client, mock_spark_session, ConnectTableResult(schema, {"c": [instant]})
        )
        expected = instant.astimezone().replace(tzinfo=None).isoformat()
    finally:
        monkeypatch.undo()
        if hasattr(time, "tzset"):
            time.tzset()

    if hasattr(time, "tzset"):
        assert expected == "2024-01-02T08:34:05.678900"
    assert (result.error, _csv_rows(result.value)) == (None, [["c"], [expected]])


def test_execute_table_function_with_serverless_keeps_columns_and_rows(
    mock_workspace_client, mock_spark_session
):
    schema = StructType().add("name", StringType()).add("ids", ArrayType(LongType()))
    data = {"name": ["a", "b", None], "ids": [[1, 2], [], None]}
    result = _execute_table_function_with_serverless(
        mock_workspace_client, mock_spark_session, ConnectTableResult(schema, data)
    )

    assert result.error is None
    assert _csv_rows(result.value) == [["name", "ids"], ["a", "[1, 2]"], ["b", "[]"], ["", ""]]

    empty = ConnectTableResult(schema, {"name": [], "ids": []})
    result = _execute_table_function_with_serverless(
        mock_workspace_client, mock_spark_session, empty
    )
    assert (result.error, _csv_rows(result.value)) == (None, [["name", "ids"]])


@pytest.mark.parametrize(("type_text", "value"), EXACT_DECIMALS)
def test_execute_function_with_local_uses_exact_decimal_default(type_text, value):
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    client.get_function = MagicMock(return_value=decimal_function_info(type_text, default=value))

    result = client.execute_function("catalog.schema.test", {})

    assert (result.error, result.value) == (None, str(Decimal(value)))


@pytest.mark.parametrize(
    ("routine_definition", "expected"),
    [
        ("return amount", Decimal("12345678901234567.89")),
        ("return {'total': [amount]}", {"total": [Decimal("12345678901234567.89")]}),
    ],
)
def test_execute_function_with_local_returns_decimal_default(routine_definition, expected):
    function_info = decimal_function_info("decimal(38,2)", default="12345678901234567.89")
    function_info.routine_definition = routine_definition
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    client.get_function = MagicMock(return_value=function_info)

    result = client.execute_function("catalog.schema.test", {})

    assert (result.error, result.value) == (None, expected)
    assert str(result.value) == str(expected)


@pytest.mark.parametrize(
    "returned",
    [
        {"__unitycatalog_decimal__": "1.5"},
        {"__unitycatalog_decimal__": "abc"},
        {"__unitycatalog_decimal__": None},
        {"__unitycatalog_decimal__": 1},
        {"__unitycatalog_decimal__": "1", "other": 2},
    ],
)
def test_execute_function_with_local_returns_dict_shaped_like_a_decimal_marker_unchanged(returned):
    function_info = decimal_function_info("decimal(38,2)", default="1")
    function_info.routine_definition = f"return {returned!r}"
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    client.get_function = MagicMock(return_value=function_info)

    # The result is pickled, so a dict that looks like the JSON Decimal encoding that the runner
    # used before stays a dict, whether or not its text is a number. Under ExtendedContext, a
    # decoder without the InvalidOperation trap would have turned "abc" into NaN.
    with localcontext(ExtendedContext):
        result = client.execute_function("catalog.schema.test", {})

    assert (result.error, result.value) == (None, returned)


def test_to_dict_includes_warehouse_id(mock_workspace_client, mock_spark_session):
    """to_dict round-trips warehouse_id so from_dict can restore it."""
    client = DatabricksFunctionClient(client=mock_workspace_client, warehouse_id="wh-rt")
    d = client.to_dict()
    assert d["warehouse_id"] == "wh-rt"


def dummy_primary(a: int, b: str) -> str:
    """
    Dummy primary function.

    Args:
        a: int
        b: str

    Returns:
        A string.
    """
    return a + b


def dummy_func1(a):
    """Dummy wrapped function 1."""
    return a + 10


def dummy_func2(b):
    """Dummy wrapped function 2."""
    return f"{b}!"


def test_create_wrapped_function_databricks(mock_workspace_client, mock_spark_session):
    dummy_sql_body = (
        "CREATE FUNCTION cat.sch.dummy_primary() RETURNS STRING LANGUAGE PYTHON AS $$ dummy SQL $$;"
    )

    with patch(
        "unitycatalog.ai.core.databricks.generate_wrapped_sql_function_body",
        return_value=dummy_sql_body,
    ) as mock_gen_sql:
        with patch.object(
            DatabricksFunctionClient, "create_function", return_value="dummy_func_info"
        ) as mock_create_func:
            client = DatabricksFunctionClient(client=mock_workspace_client)
            client.set_spark_session = MagicMock()
            client.spark = mock_spark_session

            result = client.create_wrapped_function(
                primary_func=dummy_primary,
                functions=[dummy_func1, dummy_func2],
                catalog="cat",
                schema="sch",
                replace=True,
            )

            mock_gen_sql.assert_called_once_with(
                primary_func=dummy_primary,
                functions=[dummy_func1, dummy_func2],
                catalog="cat",
                schema="sch",
                replace=True,
                dependencies=None,
                environment_version="None",
                credentials=None,
                secrets=None,
            )
            mock_create_func.assert_called_once_with(sql_function_body=dummy_sql_body)
            assert result == "dummy_func_info"


def test_create_wrapped_function_with_dependencies(mock_workspace_client, mock_spark_session):
    dummy_sql_body = "CREATE FUNCTION cat.sch.dummy_primary() RETURNS STRING LANGUAGE PYTHON ENVIRONMENT (dependencies = '[\"scipy==1.15.0\"]', environment_version = '1')AS $$ dummy SQL $$;"

    with patch(
        "unitycatalog.ai.core.databricks.generate_wrapped_sql_function_body",
        return_value=dummy_sql_body,
    ) as mock_gen_sql:
        with patch.object(
            DatabricksFunctionClient, "create_function", return_value="dummy_func_info"
        ) as mock_create_func:
            client = DatabricksFunctionClient(client=mock_workspace_client)
            client.set_spark_session = MagicMock()
            client.spark = mock_spark_session

            result = client.create_wrapped_function(
                primary_func=dummy_primary,
                functions=[dummy_func1, dummy_func2],
                catalog="cat",
                schema="sch",
                replace=True,
                dependencies=["scipy==1.15.0"],
                environment_version="1",
            )

            mock_gen_sql.assert_called_once_with(
                primary_func=dummy_primary,
                functions=[dummy_func1, dummy_func2],
                catalog="cat",
                schema="sch",
                replace=True,
                dependencies=["scipy==1.15.0"],
                environment_version="1",
                credentials=None,
                secrets=None,
            )
            mock_create_func.assert_called_once_with(sql_function_body=dummy_sql_body)
            assert result == "dummy_func_info"


def test_create_wrapped_function_invalid_primary_databricks(client: DatabricksFunctionClient):
    with pytest.raises(ValueError, match="The provided primary function is not callable."):
        client.create_wrapped_function(
            primary_func="not_callable",
            functions=[dummy_func1, dummy_func2],
            catalog="cat",
            schema="sch",
            replace=False,
        )


def test_execute_function_with_default_params_databricks(mock_workspace_client, mock_spark_session):
    dummy_func_info = FunctionInfo(
        catalog_name=CATALOG,
        schema_name=SCHEMA,
        name="func_with_defaults",
        data_type=ColumnTypeName.STRING,
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="a",
                    type_name=ColumnTypeName.INT,
                    type_text="int",
                    position=0,
                    parameter_default=None,
                ),
                FunctionParameterInfo(
                    name="b",
                    type_name=ColumnTypeName.STRING,
                    type_text="string",
                    position=1,
                    parameter_default="'default'",
                ),
            ]
        ),
        external_language="PYTHON",
        comment="Test function with defaults",
        routine_body=CreateFunctionRoutineBody.EXTERNAL,
        routine_definition="return str(a) + ' ' + b",
        full_data_type="STRING",
        return_params=FunctionParameterInfos(parameters=[]),
        routine_dependencies=DependencyList(),
        parameter_style=CreateFunctionParameterStyle.S,
        is_deterministic=True,
        sql_data_access=CreateFunctionSqlDataAccess.NO_SQL,
        is_null_call=False,
        security_type=CreateFunctionSecurityType.DEFINER,
        specific_name="func_with_defaults",
    )

    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client.get_function = MagicMock(return_value=dummy_func_info)

    mock_result = MagicMock()
    mock_result.collect.return_value = [["10 default"]]
    mock_spark_session.sql.return_value = mock_result

    result = client.execute_function(f"{CATALOG}.{SCHEMA}.func_with_defaults", parameters={"a": 10})
    assert result.value == "10 default"

    mock_result.collect.return_value = [["20 test"]]
    result = client.execute_function(
        f"{CATALOG}.{SCHEMA}.func_with_defaults", parameters={"a": 20, "b": "test"}
    )
    assert result.value == "20 test"


def test_execute_function_with_all_defaults_databricks(mock_workspace_client, mock_spark_session):
    dummy_func_info = FunctionInfo(
        catalog_name=CATALOG,
        schema_name=SCHEMA,
        name="func_with_all_defaults",
        data_type=ColumnTypeName.STRING,
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="a",
                    type_name=ColumnTypeName.INT,
                    type_text="int",
                    position=0,
                    parameter_default="1",
                ),
                FunctionParameterInfo(
                    name="b",
                    type_name=ColumnTypeName.STRING,
                    type_text="string",
                    position=1,
                    parameter_default="'default'",
                ),
                FunctionParameterInfo(
                    name="c",
                    type_name=ColumnTypeName.DOUBLE,
                    type_text="double",
                    position=2,
                    parameter_default="3.14",
                ),
                FunctionParameterInfo(
                    name="d",
                    type_name=ColumnTypeName.BOOLEAN,
                    type_text="boolean",
                    position=3,
                    parameter_default="True",
                ),
            ]
        ),
        external_language="PYTHON",
        comment="Test function with all defaults",
        routine_body=CreateFunctionRoutineBody.EXTERNAL,
        routine_definition="return str(a) + ' ' + b + ' ' + str(c) + ' ' + str(d)",
        full_data_type="STRING",
        return_params=FunctionParameterInfos(parameters=[]),
        routine_dependencies=DependencyList(),
        parameter_style=CreateFunctionParameterStyle.S,
        is_deterministic=True,
        sql_data_access=CreateFunctionSqlDataAccess.NO_SQL,
        is_null_call=False,
        security_type=CreateFunctionSecurityType.DEFINER,
        specific_name="func_with_all_defaults",
    )

    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client.get_function = MagicMock(return_value=dummy_func_info)

    mock_result = MagicMock()
    mock_result.collect.return_value = [["1 default 3.14 True"]]
    mock_spark_session.sql.return_value = mock_result

    result = client.execute_function(f"{CATALOG}.{SCHEMA}.func_with_all_defaults", parameters={})
    assert result.value == "1 default 3.14 True"

    mock_result.collect.return_value = [["10 test 2.71 False"]]
    result = client.execute_function(
        f"{CATALOG}.{SCHEMA}.func_with_all_defaults",
        parameters={"a": 10, "b": "test", "c": 2.71, "d": False},
    )
    assert result.value == "10 test 2.71 False"


def test_execute_function_no_params_databricks(mock_workspace_client, mock_spark_session):
    dummy_func_info = FunctionInfo(
        catalog_name=CATALOG,
        schema_name=SCHEMA,
        name="func_no_params",
        data_type=ColumnTypeName.STRING,
        input_params=FunctionParameterInfos(parameters=[]),
        external_language="PYTHON",
        comment="Test function with no parameters",
        routine_body=CreateFunctionRoutineBody.EXTERNAL,
        routine_definition="return 'No parameters here!'",
        full_data_type="STRING",
        return_params=FunctionParameterInfos(parameters=[]),
        routine_dependencies=DependencyList(),
        parameter_style=CreateFunctionParameterStyle.S,
        is_deterministic=True,
        sql_data_access=CreateFunctionSqlDataAccess.NO_SQL,
        is_null_call=False,
        security_type=CreateFunctionSecurityType.DEFINER,
        specific_name="func_no_params",
    )

    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client.get_function = MagicMock(return_value=dummy_func_info)

    mock_result = MagicMock()
    mock_result.collect.return_value = [["No parameters here!"]]
    mock_spark_session.sql.return_value = mock_result

    result = client.execute_function(f"{CATALOG}.{SCHEMA}.func_no_params", parameters={})
    assert result.value == "No parameters here!"

    with pytest.raises(ValueError, match="Function does not have input parameters, but parameters"):
        client.execute_function(
            f"{CATALOG}.{SCHEMA}.func_no_params", parameters={"unexpected": "value"}
        )


def test_execute_function_with_none_default_databricks(mock_workspace_client, mock_spark_session):
    dummy_func_info = FunctionInfo(
        catalog_name=CATALOG,
        schema_name=SCHEMA,
        name="null_func",
        data_type=ColumnTypeName.STRING,
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="a",
                    type_name=ColumnTypeName.STRING,
                    type_text="string",
                    position=0,
                    parameter_default="NULL",
                )
            ]
        ),
        external_language="PYTHON",
        comment="Test function with None default",
        routine_body=CreateFunctionRoutineBody.EXTERNAL,
        routine_definition="return str(a)",
        full_data_type="STRING",
        return_params=FunctionParameterInfos(parameters=[]),
        routine_dependencies=DependencyList(),
        parameter_style=CreateFunctionParameterStyle.S,
        is_deterministic=True,
        sql_data_access=CreateFunctionSqlDataAccess.NO_SQL,
        is_null_call=False,
        security_type=CreateFunctionSecurityType.DEFINER,
        specific_name="null_func",
    )

    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    client.get_function = MagicMock(return_value=dummy_func_info)

    mock_result = MagicMock()
    mock_result.collect.return_value = [["None"]]
    mock_spark_session.sql.return_value = mock_result

    result = client.execute_function(f"{CATALOG}.{SCHEMA}.null_func", parameters={})
    assert result.error is None, f"Execution error: {result.error}"
    assert result.value == "None"


EXPRESSION_DEFAULTS = [
    (ColumnTypeName.TIMESTAMP, "timestamp", "current_timestamp() - INTERVAL 1 DAY"),
    (ColumnTypeName.DATE, "date", "current_date()"),
    (ColumnTypeName.DATE, "date", "DATE'2024-01-01'"),
    (ColumnTypeName.STRING, "string", "concat('a', 'b')"),
    (ColumnTypeName.STRING, "string", "current_user()"),
    (ColumnTypeName.INT, "int", "1 + 1"),
]

LITERAL_DEFAULTS = [
    (ColumnTypeName.STRING, "string", "'lit'"),
    (ColumnTypeName.STRING, "string", "NULL"),
    (ColumnTypeName.INT, "int", "42"),
    (ColumnTypeName.BOOLEAN, "boolean", "TRUE"),
]


def _function_with_default(type_name, type_text, default, routine_definition="return q"):
    return FunctionInfo(
        catalog_name=CATALOG,
        schema_name=SCHEMA,
        name="search",
        full_name=f"{CATALOG}.{SCHEMA}.search",
        data_type=ColumnTypeName.STRING,
        routine_body=CreateFunctionRoutineBody.EXTERNAL,
        routine_definition=routine_definition,
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="q", type_name=ColumnTypeName.STRING, type_text="string", position=0
                ),
                FunctionParameterInfo(
                    name="x",
                    type_name=type_name,
                    type_text=type_text,
                    position=1,
                    parameter_default=default,
                ),
                FunctionParameterInfo(
                    name="n",
                    type_name=ColumnTypeName.INT,
                    type_text="int",
                    position=2,
                    parameter_default="7",
                ),
            ]
        ),
    )


@pytest.mark.parametrize(
    ("type_name", "type_text", "default"), EXPRESSION_DEFAULTS + LITERAL_DEFAULTS
)
@pytest.mark.parametrize(
    ("parameters", "expected_query", "expected_args"),
    [
        ({"q": "hello"}, "(:q)", {"q": "hello"}),
        ({"q": "hello", "n": 3}, "(:q,n => :n)", {"q": "hello", "n": 3}),
    ],
)
def test_serverless_execution_leaves_omitted_defaults_to_spark(
    mock_workspace_client,
    mock_spark_session,
    type_name,
    type_text,
    default,
    parameters,
    expected_query,
    expected_args,
):
    client = DatabricksFunctionClient(client=mock_workspace_client)
    client.set_spark_session = MagicMock()
    client.spark = mock_spark_session
    mock_spark_session.sql.return_value.collect.return_value = [["ok"]]

    result = client._execute_uc_functions_with_serverless(
        _function_with_default(type_name, type_text, default), parameters
    )

    assert result.error is None
    mock_spark_session.sql.assert_called_once_with(
        sqlQuery=f"SELECT `{CATALOG}`.`{SCHEMA}`.`search`{expected_query}", args=expected_args
    )


@pytest.mark.parametrize(("type_name", "type_text", "default"), EXPRESSION_DEFAULTS)
def test_local_execution_rejects_omitted_expression_default(type_name, type_text, default):
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")

    with pytest.raises(ValueError, match=rf"'x'.*{re.escape(default)}"):
        client._execute_uc_functions_with_local(
            _function_with_default(type_name, type_text, default), {"q": "hello"}
        )


def test_local_execution_runs_with_given_value_for_expression_default():
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    info = _function_with_default(
        ColumnTypeName.STRING, "string", "concat('a', 'b')", "return f'{q} {x} {n}'"
    )

    result = client._execute_uc_functions_with_local(info, {"q": "hello", "x": "given"})

    assert (result.value, result.error) == ("hello given 7", None)


def test_local_execution_fills_omitted_literal_defaults():
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    info = _function_with_default(ColumnTypeName.STRING, "string", "'lit'", "return f'{q} {x} {n}'")

    result = client._execute_uc_functions_with_local(info, {"q": "hello"})

    assert (result.value, result.error) == ("hello lit 7", None)


def test_local_execution_fills_omitted_interval_default():
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    info = _function_with_default(
        ColumnTypeName.INTERVAL,
        "interval day to second",
        "INTERVAL '-0 1:0:0.000000' DAY TO SECOND",
        "return f'{q} {type(x).__name__} {x.total_seconds()}'",
    )

    result = client._execute_uc_functions_with_local(info, {"q": "hello"})

    assert (result.value, result.error) == ("hello timedelta -3600.0", None)


class DummyParameter:
    def __init__(self, name: str, type_text: str, comment: str):
        self.name = name
        self.type_text = type_text
        self.comment = comment
        self.parameter_default = None


class DummyInputParams:
    def __init__(self, parameters):
        self.parameters = parameters


class DummyType:
    def __init__(self, value: str, name: str):
        self.value = value
        self.__name__ = name


class DummyFunctionInfo:
    pass


def test_get_python_callable_valid(client: DatabricksFunctionClient):
    fake_function_info = MagicMock()
    fake_function_info.name = "my_func"
    fake_function_info.routine_body = DummyType("EXTERNAL", "EXTERNAL")
    fake_function_info.routine_definition = "return x * 2"
    fake_function_info.comment = "A function that doubles the input"

    fake_param = MagicMock()
    fake_param.name = "x"
    fake_param.type_text = "int"
    fake_param.type_json = (
        '{"name": "x", "type": "int", "nullable": true, "metadata": {"comment": "an int"}}'
    )
    fake_param.comment = "an int"
    fake_param.parameter_default = None
    fake_function_info.input_params = DummyInputParams([fake_param])
    fake_function_info.full_data_type = "STRING"

    client.get_function = MagicMock(return_value=fake_function_info)

    result = client.get_function_source("my_func")
    assert "def my_func(x: int) -> str:" in result
    assert '"""' in result
    assert "A function that doubles the input" in result
    assert "Args:" in result
    assert "x: an int" in result
    assert "return x * 2" in result


def test_get_python_callable_non_external(client: DatabricksFunctionClient):
    fake_function_info = MagicMock()
    fake_function_info.name = "non_external_func"
    fake_function_info.routine_body = MagicMock(value="SQL")
    fake_function_info.routine_definition = "SELECT 1"
    fake_function_info.input_params = MagicMock(parameters=[])
    fake_function_info.data_type = MagicMock(value="STRING")

    client.get_function = MagicMock(return_value=fake_function_info)

    with pytest.raises(ValueError, match="is not an EXTERNAL Python function"):
        client.get_function_source("non_external_func")


def test_get_python_callable_multiline(client: DatabricksFunctionClient):
    fake_function_info = MagicMock()
    fake_function_info.name = "multi_line_func"
    fake_function_info.routine_body = DummyType("EXTERNAL", "EXTERNAL")
    fake_function_info.routine_definition = "line1\nline2\nline3"
    fake_function_info.input_params = DummyInputParams([])  # No parameters.
    fake_function_info.full_data_type = "STRING"
    fake_function_info.comment = ""

    client.get_function = MagicMock(return_value=fake_function_info)

    result = client.get_function_source("multi_line_func")
    assert "def multi_line_func() -> str:" in result
    assert "line1" in result
    assert "line2" in result
    assert "line3" in result


@pytest.fixture
def complex_function_info():
    # Build parameters for a complex function.
    a = DummyParameter(
        "a",
        "LONG",
        "an int",
    )
    b = DummyParameter(
        "b",
        "DOUBLE",
        "a float",
    )
    c = DummyParameter(
        "c",
        "STRING",
        "a string",
    )
    d = DummyParameter(
        "d",
        "BOOLEAN",
        "some bool",
    )
    e = DummyParameter(
        "e",
        "ARRAY<STRING>",
        "a list of str",
    )
    f = DummyParameter(
        "f",
        "MAP<STRING, LONG>",
        "a dict of str to int",
    )
    g = DummyParameter(
        "g",
        "VARIANT",
        "a variant",
    )
    h = DummyParameter(
        "h",
        "MAP<STRING, ARRAY<LONG>>",
        "a complex type",
    )
    i = DummyParameter(
        "i",
        "MAP<STRING, ARRAY<MAP<STRING, ARRAY<LONG>>>>",
        "a very complex type",
    )

    dummy_params = DummyInputParams([a, b, c, d, e, f, g, h, i])

    func_info = DummyFunctionInfo()
    func_info.name = "test_func"
    func_info.input_params = dummy_params
    func_info.routine_body = DummyType("EXTERNAL", "EXTERNAL")
    func_info.routine_definition = (
        "    def _internal(g: float) -> int:\n"
        "        return g + c\n\n"
        "    return str(a+b+_internal(4.5)) + c + str(d) + str(e) + str(f) + str(g)"
    )
    func_info.full_data_type = "MAP<STRING, ARRAY<STRING>>"
    func_info.comment = "Just doing some testing here"
    return func_info


def test_reconstruct_callable_complex_function(complex_function_info):
    reconstructed = dynamically_construct_python_function(complex_function_info)

    expected_header = (
        "test_func(a: int, b: float, c: str, d: bool, e: list[str], f: dict[str, int], "
        "g: Variant, h: dict[str, list[int]], i: dict[str, list[dict[str, list[int]]]]) -> dict[str, list[str]]"
    )
    assert expected_header in reconstructed

    assert "Just doing some testing here" in reconstructed
    assert "a: an int" in reconstructed
    assert "b: a float" in reconstructed
    assert "c: a string" in reconstructed
    assert "d: some bool" in reconstructed
    assert "e: a list of str" in reconstructed
    assert "f: a dict of str to int" in reconstructed
    assert "g: a variant" in reconstructed
    assert "h: a complex type" in reconstructed
    assert "i: a very complex type" in reconstructed

    assert "def _internal(g: float) -> int:" in reconstructed
    assert "return str(a+b+_internal(4.5))" in reconstructed
    assert reconstructed.startswith("from unitycatalog.ai.core.types import Variant\n\n\ndef ")
    loaded = load_function_from_string(reconstructed, register_function=False)
    assert loaded.__annotations__["g"] is Variant


@pytest.mark.parametrize(
    ("type_text", "routine_definition", "value", "annotation", "expected"),
    [
        ("date", "return x.strftime('%A')", datetime.date(2024, 1, 15), datetime.date, "Monday"),
        (
            "timestamp",
            "return x.isoformat()",
            datetime.datetime(2024, 1, 15, 10, 30, tzinfo=datetime.timezone.utc),
            datetime.datetime,
            "2024-01-15T10:30:00+00:00",
        ),
        (
            "timestamp_ntz",
            "return x.isoformat()",
            datetime.datetime(2024, 1, 15, 10, 30),
            datetime.datetime,
            "2024-01-15T10:30:00",
        ),
        ("decimal(10,2)", "return str(x * 2)", Decimal("1.25"), Decimal, "2.50"),
        (
            "interval day to second",
            "return str(x.total_seconds())",
            datetime.timedelta(minutes=2),
            datetime.timedelta,
            "120.0",
        ),
        (
            "array<decimal(10,2)>",
            "return str(sum(x))",
            [Decimal("1.10"), Decimal("2.25")],
            list[Decimal],
            "3.35",
        ),
        (
            "map<string,date>",
            "return max(x.values()).isoformat()",
            {"a": datetime.date(2024, 1, 15), "b": datetime.date(2023, 5, 1)},
            dict[str, datetime.date],
            "2024-01-15",
        ),
        ("variant", "return str(x['k'])", {"k": 1}, Variant, "1"),
    ],
)
def test_get_function_as_callable_typed_parameter(
    type_text, routine_definition, value, annotation, expected
):
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    client.get_function = MagicMock(
        return_value=generate_function_info_with_params(
            {"x": (type_text, type_text)}, routine_definition=routine_definition
        )
    )

    result = client.execute_function("catalog.schema.test", {"x": value})
    fetched = client.get_function_as_callable("catalog.schema.test", register_function=False)
    standalone = {}
    exec(compile(client.get_function_source("catalog.schema.test"), "<source>", "exec"), standalone)

    assert (result.error, result.value) == (None, expected)
    assert fetched(x=value) == standalone["test"](x=value) == expected
    assert fetched.__annotations__ == {"x": annotation, "return": str}


@pytest.mark.parametrize(
    ("type_text", "type_name", "routine_definition", "value", "annotation", "expected"),
    [
        ("smallint", ColumnTypeName.SHORT, "return str(x + 1)", 7, int, "8"),
        ("tinyint", ColumnTypeName.BYTE, "return str(x + 1)", 3, int, "4"),
        ("varchar(10)", ColumnTypeName.STRING, "return x.upper()", "abc", str, "ABC"),
        (
            "timestamp_ltz",
            ColumnTypeName.TIMESTAMP,
            "return x.isoformat()",
            datetime.datetime(2024, 1, 15, 10, 30, tzinfo=datetime.timezone.utc),
            datetime.datetime,
            "2024-01-15T10:30:00+00:00",
        ),
        (
            "interval year to month",
            ColumnTypeName.INTERVAL,
            "return x",
            "INTERVAL '1-2' YEAR TO MONTH",
            str,
            "INTERVAL '1-2' YEAR TO MONTH",
        ),
    ],
)
def test_get_function_as_callable_sql_alias_and_year_month_interval(
    type_text, type_name, routine_definition, value, annotation, expected
):
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    client.get_function = MagicMock(
        return_value=FunctionInfo(
            catalog_name="catalog",
            schema_name="schema",
            name="test",
            full_name="catalog.schema.test",
            comment="A test function.",
            routine_body=FunctionInfoRoutineBody.EXTERNAL,
            routine_definition=routine_definition,
            data_type=ColumnTypeName.STRING,
            full_data_type="string",
            input_params=FunctionParameterInfos(
                parameters=[
                    FunctionParameterInfo(
                        name="x",
                        type_text=type_text,
                        type_name=type_name,
                        type_json=json.dumps(
                            {"name": "x", "type": type_text, "nullable": False, "metadata": {}}
                        ),
                        position=0,
                    )
                ]
            ),
        )
    )

    fetched = client.get_function_as_callable("catalog.schema.test", register_function=False)
    standalone = {}
    exec(compile(client.get_function_source("catalog.schema.test"), "<source>", "exec"), standalone)

    assert fetched(x=value) == standalone["test"](x=value) == expected
    assert fetched.__annotations__ == {"x": annotation, "return": str}


EMPTY = inspect.Parameter.empty
_DECIMAL_AMT_FIELD = {"name": "amt", "type": "decimal(10,2)", "nullable": False, "metadata": {}}


@pytest.mark.parametrize(
    ("params", "expected_defaults"),
    [
        (
            [
                ("x", "int", ColumnTypeName.INT, None),
                ("amount", "decimal(10,2)", ColumnTypeName.DECIMAL, "1.10"),
                ("day", "date", ColumnTypeName.DATE, "'2024-01-15'"),
                ("at", "timestamp", ColumnTypeName.TIMESTAMP, "'2024-02-03T04:05:00+00:00'"),
                ("flag", "boolean", ColumnTypeName.BOOLEAN, "TRUE"),
                ("label", "string", ColumnTypeName.STRING, "'a\\'b'"),
            ],
            {
                "x": EMPTY,
                "amount": Decimal("1.10"),
                "day": datetime.date(2024, 1, 15),
                "at": datetime.datetime(2024, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
                "flag": True,
                "label": "a'b",
            },
        ),
        (
            [
                ("x", "int", ColumnTypeName.INT, None),
                ("n", "int", ColumnTypeName.INT, "2"),
                ("at", "timestamp", ColumnTypeName.TIMESTAMP, "current_timestamp()"),
            ],
            {"x": EMPTY, "n": EMPTY, "at": EMPTY},
        ),
        (
            [
                ("who", "string", ColumnTypeName.STRING, "current_user()"),
                ("n", "int", ColumnTypeName.INT, "2"),
            ],
            {"who": EMPTY, "n": 2},
        ),
        (
            [
                ("day", "date", ColumnTypeName.DATE, "'2024/01/15'"),
                ("s", "string", ColumnTypeName.STRING, "'x'"),
            ],
            {"day": EMPTY, "s": "x"},
        ),
        (
            [
                ("day", "date", ColumnTypeName.DATE, "DATE'2024-01-15'"),
                ("s", "string", ColumnTypeName.STRING, "'x'"),
            ],
            {"day": EMPTY, "s": "x"},
        ),
        (
            [
                ("x", "double", ColumnTypeName.DOUBLE, "Infinity"),
                ("y", "double", ColumnTypeName.DOUBLE, "NaN"),
            ],
            {"x": EMPTY, "y": EMPTY},
        ),
        ([("s", "string", ColumnTypeName.STRING, " null ")], {"s": None}),
        (
            [
                ("n", "int", ColumnTypeName.INT, "2"),
                ("xs", "array<double>", ColumnTypeName.ARRAY, "[NaN]"),
                ("ys", "array<double>", ColumnTypeName.ARRAY, "[1e309]"),
            ],
            {"n": EMPTY, "xs": EMPTY, "ys": EMPTY},
        ),
        (
            [
                ("r", "double", ColumnTypeName.DOUBLE, "1e309+1j"),
                ("k", "double", ColumnTypeName.DOUBLE, "1j"),
            ],
            {"r": EMPTY, "k": 1j},
        ),
        (
            [
                ("c", "double", ColumnTypeName.DOUBLE, "1e309j"),
                ("cs", "array<double>", ColumnTypeName.ARRAY, "[1e309j]"),
                ("k", "double", ColumnTypeName.DOUBLE, "1j"),
            ],
            {"c": EMPTY, "cs": EMPTY, "k": 1j},
        ),
        (
            [
                ("m", "map<string,int>", ColumnTypeName.MAP, "{[1]: 2}"),
                ("n", "int", ColumnTypeName.INT, "2"),
            ],
            {"m": EMPTY, "n": EMPTY},
        ),
        (
            [
                ("a", "array<decimal(22,2)>", ColumnTypeName.ARRAY, "[12345678901234567.89]"),
                ("m", "map<string,decimal(22,2)>", ColumnTypeName.MAP, "{'a': 1.10}"),
                ("d", "array<date>", ColumnTypeName.ARRAY, "['2024-01-15']"),
                ("e", "array<date>", ColumnTypeName.ARRAY, "[]"),
                ("n", "int", ColumnTypeName.INT, "2"),
            ],
            {"a": EMPTY, "m": EMPTY, "d": EMPTY, "e": [], "n": 2},
        ),
        (
            [
                ("day", "date", ColumnTypeName.DATE, "'20240115'"),
                ("at", "timestamp", ColumnTypeName.TIMESTAMP, "'20240115T103000'"),
                ("s", "string", ColumnTypeName.STRING, "'x'"),
            ],
            {"day": EMPTY, "at": EMPTY, "s": "x"},
        ),
        ([("s", "string", ColumnTypeName.STRING, "'it''s'")], {"s": "it's"}),
        # Known limitation: inside an ARRAY, MAP or STRUCT the doubled quote is still read as two strings.
        ([("ss", "array<string>", ColumnTypeName.ARRAY, "['it''s']")], {"ss": ["its"]}),
        (
            [("sm", "map<string,string>", ColumnTypeName.MAP, "{'k': 'it''s'}")],
            {"sm": {"k": "its"}},
        ),
        (
            [
                ("path", "string", ColumnTypeName.STRING, "'C:\\Users\\it''s'"),
                ("hex", "string", ColumnTypeName.STRING, "'\\x4''z'"),
                ("lines", "string", ColumnTypeName.STRING, "'a\nb''c'"),
                ("s", "string", ColumnTypeName.STRING, "'x'"),
            ],
            {"path": EMPTY, "hex": EMPTY, "lines": EMPTY, "s": "x"},
        ),
        ([("s", "string", ColumnTypeName.STRING, "'a\\'''b'")], {"s": "a''b"}),
        (
            [
                ("amount", "decimal(10,2)", ColumnTypeName.DECIMAL, "'1.10'"),
                ("blob", "binary", ColumnTypeName.BINARY, "'AQI='"),
            ],
            {"amount": Decimal("1.10"), "blob": b"\x01\x02"},
        ),
        (
            [
                (
                    "st",
                    "struct<day:date>",
                    ColumnTypeName.STRUCT,
                    "{'day': '2024-01-15'}",
                    {
                        "type": "struct",
                        "fields": [
                            {"name": "day", "type": "date", "nullable": False, "metadata": {}}
                        ],
                    },
                ),
                ("n", "int", ColumnTypeName.INT, "2"),
            ],
            {"st": EMPTY, "n": 2},
        ),
        (
            [
                ("at", "timestamp", ColumnTypeName.TIMESTAMP, "'2024-01-15T103000'"),
                ("s", "string", ColumnTypeName.STRING, "'x'"),
            ],
            {"at": EMPTY, "s": "x"},
        ),
        (
            [
                ("at", "timestamp", ColumnTypeName.TIMESTAMP, "'2024-01-15T10:30:00.5'"),
                ("s", "string", ColumnTypeName.STRING, "'x'"),
            ],
            {"at": EMPTY, "s": "x"},
        ),
        (
            [
                ("day", "timestamp", ColumnTypeName.TIMESTAMP, "'2024-01-15Z'"),
                ("at", "timestamp", ColumnTypeName.TIMESTAMP, "'2024-01-15T10:30:00.123'"),
            ],
            {"day": EMPTY, "at": datetime.datetime(2024, 1, 15, 10, 30, 0, 123000)},
        ),
        (
            [
                (
                    "st",
                    "struct<amt:decimal(10,2)>",
                    ColumnTypeName.STRUCT,
                    "{'amt': 1}",
                    {"type": "struct", "fields": [_DECIMAL_AMT_FIELD]},
                ),
                (
                    "sts",
                    "array<struct<amt:decimal(10,2)>>",
                    ColumnTypeName.ARRAY,
                    "[{'amt': 1.5}]",
                    {
                        "type": "array",
                        "elementType": {"type": "struct", "fields": [_DECIMAL_AMT_FIELD]},
                        "containsNull": True,
                    },
                ),
            ],
            {"st": {"amt": Decimal("1")}, "sts": [{"amt": Decimal("1.5")}]},
        ),
        ([("s", "string", ColumnTypeName.STRING, "'Variant'")], {"s": "Variant"}),
        (
            [
                ("xs", "array<int>", ColumnTypeName.ARRAY, "[" * 2000 + "]" * 2000),
                ("n", "int", ColumnTypeName.INT, "2"),
            ],
            {"xs": EMPTY, "n": EMPTY},
        ),
    ],
)
def test_get_function_as_callable_keeps_literal_parameter_defaults(params, expected_defaults):
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    client.get_function = MagicMock(
        return_value=FunctionInfo(
            catalog_name="catalog",
            schema_name="schema",
            name="test",
            full_name="catalog.schema.test",
            routine_body=FunctionInfoRoutineBody.EXTERNAL,
            routine_definition="return repr(locals())",
            data_type=ColumnTypeName.STRING,
            full_data_type="string",
            input_params=FunctionParameterInfos(
                parameters=[
                    FunctionParameterInfo(
                        name=name,
                        type_text=type_text,
                        type_name=type_name,
                        type_json=json.dumps({"name": name, "type": type_json[0]})
                        if type_json
                        else None,
                        parameter_default=parameter_default,
                        position=position,
                    )
                    for position, (name, type_text, type_name, parameter_default, *type_json) in (
                        enumerate(params)
                    )
                ]
            ),
        )
    )

    fetched = client.get_function_as_callable("catalog.schema.test", register_function=False)
    source = client.get_function_source("catalog.schema.test")
    # No parameter is a VARIANT, so the source loads where unitycatalog-ai is not installed.
    assert "unitycatalog" not in source
    standalone = {}
    exec(compile(source, "<source>", "exec"), standalone)
    required = {name: name for name, default in expected_defaults.items() if default is EMPTY}
    expected_locals = {
        name: required.get(name, default) for name, default in expected_defaults.items()
    }

    for func in (fetched, standalone["test"]):
        parameters = inspect.signature(func).parameters
        assert {name: p.default for name, p in parameters.items()} == expected_defaults
        assert func(**required) == repr(expected_locals)

    # Each default in the signature is the value that execution passes for an omitted argument.
    kept = {name: d for name, d in expected_defaults.items() if d is not EMPTY}
    if kept:
        function_info = client.get_function.return_value
        parsed = process_function_parameter_defaults(function_info)
        executed = {
            param.name: convert_json_argument(
                param.name, parsed[param.name], _parameter_type(param)
            )
            for param in function_info.input_params.parameters
            if param.name in kept
        }
        assert executed == kept


def test_local_execution_mode_warning(caplog):
    with (
        caplog.at_level(logging.WARNING),
        patch(
            "unitycatalog.ai.core.databricks.get_default_databricks_workspace_client",
            return_value=MagicMock(),
        ),
        patch(
            "unitycatalog.ai.core.databricks.DatabricksFunctionClient.set_spark_session",
            lambda self: None,
        ),
    ):
        DatabricksFunctionClient(execution_mode="local")
    assert "You are running in 'local' execution mode, which is intended" in caplog.text


@pytest.mark.parametrize(
    "execution_mode",
    ["LOCAL", "remote", "ServerLess", "invalid"],
)
def test_invalid_execution_mode(execution_mode):
    with (
        patch(
            "unitycatalog.ai.core.databricks.get_default_databricks_workspace_client",
            return_value=MagicMock(),
        ),
        patch(
            "unitycatalog.ai.core.databricks.DatabricksFunctionClient.set_spark_session",
            lambda self: None,
        ),
        pytest.raises(
            ValueError, match=f"Execution mode '{execution_mode}' is not valid. Allowed values"
        ),
    ):
        DatabricksFunctionClient(execution_mode=execution_mode)


def test_no_spark_session_created_for_local_execution_mode():
    with patch(
        "unitycatalog.ai.core.databricks.get_default_databricks_workspace_client",
        return_value=MagicMock(),
    ):
        client = DatabricksFunctionClient(execution_mode="local")
        assert client.spark is None


# The property payloads below were captured from a live `get_function` response for a scalar
# UDF created with dependencies, credentials, and secrets.
_LIVE_PROPERTIES = {
    "environment.dependencies": '["requests>=2.31"]',
    "environment.environment_version": "6",
    "featureTags.dependencies": "",
    "isolation.strict": "false",
    "routine_credential.credentials_mappings": '{"bedrock":"bedrock_sandbox"}',
    "routine_credential.default_credential": '"bedrock_sandbox"',
    "routine_secrets.secrets": (
        '{"secrets":[{"catalog":"magrund","schema":"ucai_probe","key":"probe_key"}]}'
    ),
    "sqlConfig.spark.databricks.ai.adaptiveBatch.initialSize": "4",
}


def _function_info_with_properties(properties):
    return FunctionInfo(
        catalog_name="catalog",
        schema_name="schema",
        name="fn",
        full_name="catalog.schema.fn",
        data_type=ColumnTypeName.STRING,
        properties=None if properties is None else json.dumps(properties),
    )


def test_get_function_environment_reads_live_payload():
    env = get_function_environment(_function_info_with_properties(_LIVE_PROPERTIES))

    assert env.dependencies == ["requests>=2.31"]
    assert env.environment_version == "6"


def test_get_function_credentials_reads_live_payload():
    credentials = get_function_credentials(_function_info_with_properties(_LIVE_PROPERTIES))

    assert credentials == [
        ServiceCredential(name="bedrock_sandbox", alias="bedrock", is_default=True)
    ]


def test_get_function_secrets_reads_live_payload():
    secrets = get_function_secrets(_function_info_with_properties(_LIVE_PROPERTIES))

    assert secrets == ["magrund.ucai_probe.probe_key"]


def test_get_function_credentials_without_alias():
    # An omitted alias is stored as an alias equal to the credential name, so it must not be
    # reported back as an explicit alias.
    info = _function_info_with_properties(
        {
            "routine_credential.credentials_mappings": '{"cred":"cred"}',
            "routine_credential.default_credential": "null",
        }
    )

    assert get_function_credentials(info) == [ServiceCredential(name="cred", alias=None)]


def test_get_function_credentials_multiple_are_sorted_and_only_one_is_default():
    info = _function_info_with_properties(
        {
            "routine_credential.credentials_mappings": '{"z":"z_cred","a":"a_cred"}',
            "routine_credential.default_credential": '"z_cred"',
        }
    )

    assert get_function_credentials(info) == [
        ServiceCredential(name="a_cred", alias="a", is_default=False),
        ServiceCredential(name="z_cred", alias="z", is_default=True),
    ]


def test_get_function_secrets_multiple():
    info = _function_info_with_properties(
        {
            "routine_secrets.secrets": (
                '{"secrets":[{"catalog":"c1","schema":"s1","key":"k1"},'
                '{"catalog":"c2","schema":"s2","key":"k2"}]}'
            )
        }
    )

    assert get_function_secrets(info) == ["c1.s1.k1", "c2.s2.k2"]


@pytest.mark.parametrize("properties", [None, {}, {"sqlConfig.spark.foo": "bar"}])
def test_readback_helpers_on_functions_without_declarations(properties):
    info = _function_info_with_properties(properties)

    assert get_function_environment(info) == FunctionEnvironment(
        dependencies=[], environment_version=None
    )
    assert get_function_credentials(info) == []
    assert get_function_secrets(info) == []


@pytest.mark.parametrize(
    "properties",
    [
        {"routine_credential.credentials_mappings": "not json"},
        {"routine_credential.credentials_mappings": '"a string"'},
        {"routine_secrets.secrets": "not json"},
        {"routine_secrets.secrets": '{"secrets":[{"catalog":"c"}]}'},
        {"environment.dependencies": "not json"},
    ],
)
def test_readback_helpers_tolerate_malformed_properties(properties):
    info = _function_info_with_properties(properties)

    assert get_function_environment(info).dependencies == []
    assert get_function_credentials(info) == []
    assert get_function_secrets(info) == []


def test_readback_helpers_tolerate_undecodable_properties():
    info = FunctionInfo(
        catalog_name="catalog", schema_name="schema", name="fn", properties="{not json"
    )

    assert get_function_credentials(info) == []


@pytest.mark.parametrize(
    ("properties", "expected_message"),
    [
        (
            {"routine_credential.credentials_mappings": '{"c":"c"}'},
            "declares service credentials",
        ),
        (
            {"routine_secrets.secrets": '{"secrets":[{"catalog":"c","schema":"s","key":"k"}]}'},
            "declares secrets",
        ),
        (_LIVE_PROPERTIES, "declares service credentials and secrets"),
    ],
)
def test_local_execution_rejects_declared_securables(properties, expected_message):
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    info = FunctionInfo(
        catalog_name="catalog",
        schema_name="schema",
        name="fn",
        full_name="catalog.schema.fn",
        data_type=ColumnTypeName.STRING,
        routine_body=CreateFunctionRoutineBody.EXTERNAL,
        routine_definition="return 'x'",
        input_params=FunctionParameterInfos(parameters=[]),
        properties=json.dumps(properties),
    )

    with pytest.raises(ValueError, match=expected_message):
        client._execute_uc_functions_with_local(info, {})


def test_local_execution_returns_result_of_function_that_prints():
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    info = FunctionInfo(
        catalog_name="catalog",
        schema_name="schema",
        name="fn",
        full_name="catalog.schema.fn",
        data_type=ColumnTypeName.INT,
        routine_body=CreateFunctionRoutineBody.EXTERNAL,
        routine_definition="print('debug')\nreturn a + b",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    "a", type_name=ColumnTypeName.INT, type_text="int", position=0
                ),
                FunctionParameterInfo(
                    "b", type_name=ColumnTypeName.INT, type_text="int", position=1
                ),
            ]
        ),
    )

    result = client._execute_uc_functions_with_local(info, {"a": 1, "b": 2})

    assert (result.value, result.error) == (3, None)


@pytest.mark.parametrize(
    ("data_type", "type_text", "routine_definition", "expected"),
    [
        (
            ColumnTypeName.DATE,
            "date",
            "import datetime\nreturn datetime.date(2024, 1, 15)",
            datetime.date(2024, 1, 15),
        ),
        (
            ColumnTypeName.TIMESTAMP,
            "timestamp",
            "import datetime\nreturn datetime.datetime(2024, 1, 15, 8, 30, tzinfo=datetime.timezone.utc)",
            datetime.datetime(2024, 1, 15, 8, 30, tzinfo=datetime.timezone.utc),
        ),
        (
            ColumnTypeName.TIMESTAMP_NTZ,
            "timestamp_ntz",
            "import datetime\nreturn datetime.datetime(2024, 1, 15, 8, 30)",
            datetime.datetime(2024, 1, 15, 8, 30),
        ),
        (
            ColumnTypeName.DECIMAL,
            "decimal(38,18)",
            "from decimal import Decimal\nreturn Decimal('12345678901234567890.123456789012345678')",
            Decimal("12345678901234567890.123456789012345678"),
        ),
        (ColumnTypeName.BINARY, "binary", "return b'\\x00\\xff'", b"\x00\xff"),
        (
            ColumnTypeName.INTERVAL,
            "interval day to second",
            "import datetime\nreturn datetime.timedelta(days=1, seconds=5)",
            datetime.timedelta(days=1, seconds=5),
        ),
        (
            ColumnTypeName.ARRAY,
            "array<date>",
            "import datetime\nreturn [datetime.date(2024, 1, 15)]",
            [datetime.date(2024, 1, 15)],
        ),
        (
            ColumnTypeName.MAP,
            "map<string,decimal(10,2)>",
            "from decimal import Decimal\nreturn {'a': Decimal('1.50')}",
            {"a": Decimal("1.50")},
        ),
        (ColumnTypeName.MAP, "map<int,string>", "return {1: 'a'}", {1: "a"}),
    ],
)
def test_local_execution_returns_typed_result(data_type, type_text, routine_definition, expected):
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    info = FunctionInfo(
        catalog_name="catalog",
        schema_name="schema",
        name="fn",
        full_name="catalog.schema.fn",
        data_type=data_type,
        full_data_type=type_text,
        routine_body=CreateFunctionRoutineBody.EXTERNAL,
        routine_definition=routine_definition,
        input_params=FunctionParameterInfos(parameters=[]),
    )

    result = client._execute_uc_functions_with_local(info, {})

    assert (repr(result.value), result.error) == (repr(expected), None)


def _local_execution_result(routine_definition: str):
    function_info = decimal_function_info("decimal(38,2)", default="1")
    function_info.routine_definition = routine_definition
    client = DatabricksFunctionClient(client=MagicMock(), execution_mode="local")
    client.get_function = MagicMock(return_value=function_info)
    return client.execute_function("catalog.schema.test", {})


@pytest.mark.parametrize(
    ("routine_definition", "expected_value"),
    [
        ("import datetime\nreturn datetime.date(2024, 1, 15)", "2024-01-15"),
        ("return {1: b'\\x00\\xff', None: True}", {"1": "AP8=", "null": True}),
        ("from decimal import Decimal\nreturn (Decimal('1.50'), [1.5])", ["1.50", [1.5]]),
        (
            "import datetime\nreturn {datetime.date(2024, 1, 15): datetime.timedelta(seconds=5)}",
            {"2024-01-15": "INTERVAL '0 0:0:5.000000' DAY TO SECOND"},
        ),
    ],
)
def test_local_execution_result_converts_to_json(routine_definition, expected_value):
    result = _local_execution_result(routine_definition)

    assert result.error is None
    assert json.loads(result.to_json()) == {"format": "SCALAR", "value": expected_value}


@pytest.mark.parametrize(
    "routine_definition",
    [
        "return {1}",
        "return [frozenset({1})]",
        "import datetime\nreturn datetime.time(8, 30)",
        "import datetime\nreturn datetime.timezone.utc",
        "import datetime\nreturn datetime.date",
        "return {(1, 2): 'a'}",
        "return {1: 'a', '1': 'b'}",
    ],
)
def test_local_execution_result_without_json_form_is_an_error_that_to_json_sends(
    routine_definition,
):
    result = _local_execution_result(routine_definition)

    assert result.value is None
    assert result.error.startswith("The function's result can't be sent as JSON: ")
    assert json.loads(result.to_json()) == {"error": result.error}


def test_get_function_secrets_ignores_non_dict_entries():
    info = _function_info_with_properties(
        {"routine_secrets.secrets": '{"secrets":["oops",{"catalog":"c","schema":"s","key":"k"}]}'}
    )

    assert get_function_secrets(info) == ["c.s.k"]
