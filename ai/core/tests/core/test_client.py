import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional
from unittest.mock import patch

import pytest
from typing_extensions import override

from unitycatalog.ai.core.base import (
    BaseFunctionClient,
    InvalidFunctionCallError,
    get_uc_function_client,
    set_uc_function_client,
)


@dataclass
class MockParamInfo:
    name: str
    type_name: str
    parameter_default: Optional[Any] = None


@dataclass
class MockInputParams:
    parameters: List[MockParamInfo]


class MockClient(BaseFunctionClient):
    def __init__(self, client=None, id=None):  # noqa: ARG002
        self.id = id
        super().__init__()

    @override
    def create_function(self, function_info: Any) -> Any:
        return function_info

    @override
    def create_python_function(
        self, func: Callable, func_comment: str, catalog: str, schema: str
    ) -> Any:
        return ""

    @override
    def get_function(self, function_name: str, **kwargs: Any) -> Any:
        return {}

    @override
    def create_wrapped_function(
        self, primary_func: Callable, functions: List[Callable], **kwargs: Any
    ) -> Any:
        return ""

    @override
    def list_functions(self, catalog: str, schema: str) -> Any:
        """List functions in a catalog and schema"""
        return [{}]

    @override
    def _validate_param_type(self, value: Any, param_info: MockParamInfo) -> None:
        if type(value).__name__ != param_info.type_name:
            raise ValueError(
                f"Expected type {param_info.type_name}, but got {type(value).__name__}"
            )

    @override
    def _execute_uc_function(
        self, function_info: Any, parameters: Dict[str, Any], **kwargs: Any
    ) -> Any:
        pass

    @override
    def delete_function(self, function_name, **kwargs):
        return

    @override
    def to_dict(self):
        return {}

    @override
    def get_function_source(self):
        return ""

    @override
    def get_function_as_callable(
        self, function_name: str, register_function: bool, namepace: dict[str, Any]
    ):
        return


@pytest.fixture
def client():
    return MockClient()


def test_validate_input_params(client):
    input_params = MockInputParams(
        parameters=[
            MockParamInfo(name="param1", type_name="int"),
            MockParamInfo(name="param2", type_name="str", parameter_default="default"),
        ]
    )
    client.validate_input_params(input_params, {"param1": 1, "param2": "value"})

    with pytest.raises(ValueError, match="Parameter param1 is required but not provided."):
        client.validate_input_params(input_params, {"param2": "value"})

    with pytest.raises(
        ValueError,
        match="Invalid parameters provided: {'param1': 'Expected type int, but got str'}.",
    ):
        client.validate_input_params(input_params, {"param1": "value", "param2": "value"})

    with pytest.raises(
        ValueError,
        match="Extra parameters provided that are not defined in the function's input parameters: {'param3'}.",
    ):
        client.validate_input_params(
            input_params, {"param1": 1, "param2": "value", "param3": "value"}
        )

    with pytest.raises(
        ValueError,
        match="Function does not have input parameters, but parameters {'param1': 1, 'param2': 'value'} were provided.",
    ):
        client.validate_input_params(None, {"param1": 1, "param2": "value"})


def test_execute_function_rejects_function_that_does_not_exist(client):
    with patch.object(client, "get_function", return_value=None):
        with pytest.raises(
            InvalidFunctionCallError, match="^Function cat.sch.missing does not exist.$"
        ):
            client.execute_function("cat.sch.missing", {"param1": 1})


def test_set_function_info(client):
    set_uc_function_client(None)

    set_uc_function_client(client)
    assert get_uc_function_client() == client

    set_uc_function_client(None)

    with patch("unitycatalog.ai.core.databricks.DatabricksFunctionClient", return_value=None):
        with patch(
            "unitycatalog.ai.core.databricks.get_default_databricks_workspace_client",
            return_value=None,
        ):
            assert get_uc_function_client() is None

    def client_check(client):
        set_uc_function_client(client)
        assert get_uc_function_client() == client

    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(client_check, MockClient(id=i)) for i in range(5)]
        for future in as_completed(futures):
            future.result()


def test_get_uc_function_client_does_not_overwrite_concurrent_explicit_client():
    auto_client = MockClient(id="auto")
    explicit_client = MockClient(id="explicit")
    entered = threading.Event()
    release = threading.Event()
    result: list[Optional[BaseFunctionClient]] = []
    errors: list[BaseException] = []

    def slow_auto_client() -> MockClient:
        entered.set()
        assert release.wait(timeout=5)
        return auto_client

    def run_get_client() -> None:
        try:
            result.append(get_uc_function_client())
        except BaseException as exc:
            errors.append(exc)

    set_uc_function_client(None)
    thread = threading.Thread(target=run_get_client)
    with (
        patch("unitycatalog.ai.core.base._is_databricks_client_available", return_value=True),
        patch(
            "unitycatalog.ai.core.databricks.DatabricksFunctionClient",
            side_effect=slow_auto_client,
        ),
    ):
        try:
            thread.start()
            assert entered.wait(timeout=5)
            set_uc_function_client(explicit_client)
            release.set()
            thread.join(timeout=5)
            assert not thread.is_alive()
            assert not errors
            assert len(result) == 1
            assert result[0] is explicit_client
            assert get_uc_function_client() is explicit_client
        finally:
            release.set()
            if thread.is_alive():
                thread.join()
            set_uc_function_client(None)


def test_get_uc_function_client_installs_default_client_once():
    auto_client = MockClient(id="auto")
    set_uc_function_client(None)
    with (
        patch("unitycatalog.ai.core.base._is_databricks_client_available", return_value=True),
        patch(
            "unitycatalog.ai.core.databricks.DatabricksFunctionClient", return_value=auto_client
        ) as constructor,
    ):
        try:
            assert get_uc_function_client() is auto_client
            assert get_uc_function_client() is auto_client
            constructor.assert_called_once_with()
        finally:
            set_uc_function_client(None)
