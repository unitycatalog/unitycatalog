from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from unitycatalog.ai.core.utils import retry_utils


@pytest.mark.parametrize("max_attempts", ["0", "-1", "1"])
def test_retry_always_calls_method_once(monkeypatch, max_attempts):
    monkeypatch.setenv("UCAI_DATABRICKS_SESSION_RETRY_MAX_ATTEMPTS", max_attempts)
    expected = object()
    operation = Mock(return_value=expected)

    @retry_utils.retry_on_session_expiration
    def execute(self):
        return operation()

    result = execute(object())

    assert result is expected
    operation.assert_called_once_with()


@pytest.mark.parametrize("max_attempts", ["0", "-1"])
def test_expired_session_with_zero_attempts_does_not_refresh(monkeypatch, max_attempts):
    monkeypatch.setenv("UCAI_DATABRICKS_SESSION_RETRY_MAX_ATTEMPTS", max_attempts)
    client = SimpleNamespace(_is_default_client=True, refresh_client_and_session=Mock())
    operation = Mock(
        side_effect=retry_utils.SessionExpirationException(retry_utils.SESSION_EXPIRED_MESSAGE)
    )

    @retry_utils.retry_on_session_expiration
    def execute(self):
        return operation()

    with patch.object(retry_utils.time, "sleep") as sleep:
        with pytest.raises(RuntimeError, match="after 1 attempts"):
            execute(client)

    operation.assert_called_once_with()
    client.refresh_client_and_session.assert_not_called()
    sleep.assert_not_called()


def test_expired_session_retries_with_two_attempts(monkeypatch):
    monkeypatch.setenv("UCAI_DATABRICKS_SESSION_RETRY_MAX_ATTEMPTS", "2")
    client = SimpleNamespace(_is_default_client=True, refresh_client_and_session=Mock())
    expired = SimpleNamespace(error=retry_utils.SESSION_EXPIRED_MESSAGE)
    expected = object()
    operation = Mock(side_effect=[expired, expected])

    @retry_utils.retry_on_session_expiration
    def execute(self):
        return operation()

    with patch.object(retry_utils.time, "sleep") as sleep:
        assert execute(client) is expected

    assert operation.call_count == 2
    client.refresh_client_and_session.assert_called_once_with()
    sleep.assert_called_once_with(retry_utils.SESSION_RETRY_BASE_DELAY)
