import datetime
import inspect
import io
import json
import logging
import os
import pickle
import signal
import struct
import subprocess
import sys
import tempfile
import time
import tracemalloc
from decimal import Decimal
from pathlib import Path

import cloudpickle
import pytest

from unitycatalog.ai.core.base import FunctionExecutionResult
from unitycatalog.ai.core.executor import local_subprocess
from unitycatalog.ai.core.executor.common import (
    EXITED_WITHOUT_RESULT_MESSAGE_TEMPLATE,
    LOCAL_MEMORY_LIMIT_SCOPE,
    MB_CONVERSION,
    SANDBOX_MEMORY_LIMIT_SCOPE,
    TERMINATED_MESSAGE_TEMPLATE,
    UNREADABLE_RESULT_MESSAGE_TEMPLATE,
    no_result_error_message,
)
from unitycatalog.ai.core.executor.local_subprocess import (
    _function_file_source,
    _generate_runner_script,
    _read_result,
    _ResultLimitError,
    _scan_result,
    run_in_sandbox_subprocess,
)


def simple_function(x: int, y: int) -> int:
    """
    A simple function that adds two numbers.
    """
    return x + y


def computational_complex_function(x: int, y: int) -> int:
    """
    A function that performs a computationally complex operation.
    """
    return sum(range(x**y))


def sleep_function(seconds: int):
    """
    A function that sleeps for a specified number of seconds.
    """
    import time

    time.sleep(seconds)
    return "Slept for {} seconds".format(seconds)


def allowed_import_function():
    """
    A function that uses an allowed module.
    """
    import math

    return math.sqrt(16)


def none_returning_function():
    """
    A function that returns None.
    """
    return None


def no_op():
    pass


def printing_function(x: int, y: int) -> int:
    print("debug")  # noqa: T201
    return x + y


def coroutine_printing_function(x: int, y: int):
    async def add():
        print("debug")  # noqa: T201
        return x + y

    return add()


def shell_echo_function(x: int, y: int) -> int:
    import os

    os.system("echo hi")
    return x + y


def undecodable_stdout_function(x: int, y: int) -> int:
    import os

    os.write(1, b"\x81\xff\n")
    return x + y


def print_then_raise_function():
    print("debug")  # noqa: T201
    raise ValueError("bad input")


def exiting_function():
    import sys

    sys.exit(3)


def exiting_with_message_function():
    import sys

    sys.exit("bad config")


def exiting_with_long_stderr_function():
    import sys

    sys.stderr.write("x" * 5000 + "END")
    sys.exit(1)


def corrupt_result_function():
    import os
    import sys

    with open(sys.argv[2], "w") as f:
        f.write("{")
    sys.stderr.write("writer stopped")
    sys.stderr.flush()
    os._exit(0)


def deeply_nested_result_function():
    import os
    import sys

    with open(sys.argv[2], "w") as f:
        f.write('{"success": true, "result": ' + "[" * 100000 + "]" * 100000 + "}")
    os._exit(0)


def non_ascii_function(x: int, y: int) -> str:
    return "caf\u00e9 \u2713 \u65e5\u672c"


def non_object_result_function():
    import os
    import sys

    with open(sys.argv[2], "w") as f:
        f.write("3")
    os._exit(0)


def _pickled_result_writing_source(pickled: bytes) -> str:
    record = b'{"success": true}\n' + pickled
    return (
        "def f():\n"
        "    import os, sys\n"
        "    with open(sys.argv[2], 'wb') as f:\n"
        f"        f.write({record!r})\n"
        "    os._exit(0)\n"
    )


def deleted_result_function():
    import os
    import sys

    os.remove(sys.argv[2])
    os._exit(0)


def temporary_files_location_function(report_path: str, seconds: int) -> int:
    import json
    import os
    import sys
    import time

    with open(report_path, "w") as f:
        json.dump([os.path.dirname(sys.argv[0]), os.path.dirname(sys.argv[2])], f)
    time.sleep(seconds)
    return 3


def self_killing_function():
    import os
    import signal

    os.kill(os.getpid(), signal.SIGKILL)


def lock_returning_function():
    import threading

    return threading.Lock()


@pytest.mark.parametrize(
    "function",
    [
        simple_function,
        printing_function,
        coroutine_printing_function,
        shell_echo_function,
        undecodable_stdout_function,
    ],
)
def test_function_writing_to_stdout_returns_its_result(function):
    src = inspect.getsource(function)
    assert run_in_sandbox_subprocess(src, {"x": 1, "y": 2}) == (True, 3)


def _stdout_debug_messages(caplog, function):
    src = inspect.getsource(function)
    with caplog.at_level(logging.DEBUG, logger="unitycatalog.ai.core.executor.local_subprocess"):
        run_in_sandbox_subprocess(src, {"x": 1, "y": 2})
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.DEBUG and record.getMessage().startswith("Subprocess stdout: ")
    ]


def test_function_stdout_is_logged_at_debug_level(caplog):
    assert _stdout_debug_messages(caplog, printing_function) == ["Subprocess stdout: debug\n"]


def test_stdout_of_a_timed_out_run_is_not_logged(monkeypatch, caplog):
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "1")
    src = (
        "def f(a: int, b: int) -> int:\n"
        "    import time\n"
        "    print('before')\n"
        "    time.sleep(2)\n"
        "    return a + b\n"
    )
    with caplog.at_level(logging.DEBUG, logger="unitycatalog.ai.core.executor.local_subprocess"):
        succeeded, result = run_in_sandbox_subprocess(src, {"a": 1, "b": 2})
    assert not succeeded
    assert "The function execution has timed out and has been canceled" in result
    assert not [r for r in caplog.records if r.getMessage().startswith("Subprocess stdout")]


def test_undecodable_function_stdout_is_logged_at_debug_level(caplog):
    assert len(_stdout_debug_messages(caplog, undecodable_stdout_function)) == 1


def test_non_ascii_result_round_trips():
    src = inspect.getsource(non_ascii_function)
    assert run_in_sandbox_subprocess(src, {"x": 1, "y": 2}) == (
        True,
        "caf\u00e9 \u2713 \u65e5\u672c",
    )


@pytest.mark.parametrize(
    "name",
    [
        "f",
        "output",
        "result_path",
        "b64_params",
        "params",
        "result",
        "tb",
        "main",
        "open",
        "builtins",
        "sys",
        "base64",
        "cloudpickle",
        "json",
        "traceback",
        "asyncio",
        "resource",
        "os",
        "linecache",
        "limit_resources",
        "function_namespace",
        "FUNCTION_SOURCE",
        "FUNCTION_FILE",
        "_uc_result",
        "_uc_params",
        "_uc_main",
        "_uc_output",
    ],
)
def test_function_named_like_a_name_of_the_runner_returns_its_result(name):
    src = f"def {name}(x: int, y: int) -> int:\n    return x + y\n"
    assert run_in_sandbox_subprocess(src, {"x": 1, "y": 2}) == (True, 3)


def test_function_that_prints_then_raises_reports_the_traceback():
    src = inspect.getsource(print_then_raise_function)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert "ValueError: bad input" in result
    assert 'raise ValueError("bad input")' in result


@pytest.mark.parametrize(
    ("function", "exit_code", "expected_text"),
    [
        (exiting_function, 3, "could not send its result."),
        (
            exiting_with_message_function,
            1,
            "bad config",
        ),
        (
            exiting_with_long_stderr_function,
            1,
            "(at most the last 4096 characters):\n" + "x" * 4093 + "END",
        ),
    ],
)
def test_function_that_exits_reports_its_exit_code(function, exit_code, expected_text):
    src = inspect.getsource(function)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert result.startswith(
        f"The function execution process exited with code {exit_code} before it could report"
    )
    assert expected_text in result


@pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL is not available on Windows")
def test_function_killed_by_a_signal_reports_the_signal():
    src = inspect.getsource(self_killing_function)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert result.startswith("The function execution has been terminated with a signal 9. ")
    assert "EXECUTOR_MAX_CPU_TIME_LIMIT" in result
    assert "EXECUTOR_MAX_MEMORY_LIMIT" in result
    assert "of the whole function execution process, the Python interpreter" in result


@pytest.mark.parametrize(
    ("src", "error"),
    [
        (inspect.getsource(corrupt_result_function), "JSONDecodeError: "),
        (inspect.getsource(non_object_result_function), "expected a JSON object, got int"),
        (inspect.getsource(deleted_result_function), "FileNotFoundError: "),
        (_pickled_result_writing_source(b"junk"), "UnpicklingError: "),
        (_pickled_result_writing_source(b""), "UnpicklingError: "),
        # PROTO 5, EXT1, EXT2 or EXT4 with code 1, STOP.
        (
            _pickled_result_writing_source(b"\x80\x05\x82\x01."),
            "UnpicklingError: the result uses the EXT1 opcode",
        ),
        (
            _pickled_result_writing_source(b"\x80\x05\x83\x01\x00."),
            "UnpicklingError: the result uses the EXT2 opcode",
        ),
        (
            _pickled_result_writing_source(b"\x80\x05\x84\x01\x00\x00\x00."),
            "UnpicklingError: the result uses the EXT4 opcode",
        ),
        # PROTO 5, NONE, DUP, TUPLE2, STOP: a tuple that holds one value twice.
        (
            _pickled_result_writing_source(b"\x80\x05N2\x86."),
            "UnpicklingError: the result uses the DUP opcode",
        ),
        # A list that holds one list twice, in protocol 5 and in protocol 2.
        (
            _pickled_result_writing_source(
                b"\x80\x05\x95\x0c\x00\x00\x00\x00\x00\x00\x00]\x94(]\x94K\x01ah\x01e."
            ),
            "UnpicklingError: the result uses the MEMOIZE opcode",
        ),
        (
            _pickled_result_writing_source(b"\x80\x02]q\x00(]q\x01K\x01ah\x01e."),
            "UnpicklingError: the result uses the BINPUT opcode",
        ),
        # A list that contains itself.
        (
            _pickled_result_writing_source(
                b"\x80\x05\x95\t\x00\x00\x00\x00\x00\x00\x00]\x94(K\x01h\x00e."
            ),
            "UnpicklingError: the result uses the MEMOIZE opcode",
        ),
        # Opcodes that the runner's pickler never writes.
        (
            _pickled_result_writing_source(b"\x80\x02cos\nsystem\n."),
            "UnpicklingError: the result uses the GLOBAL opcode, which the runner never writes",
        ),
        (
            _pickled_result_writing_source(b"\x80\x05N0N."),
            "UnpicklingError: the result uses the POP opcode, which the runner never writes",
        ),
        (
            _pickled_result_writing_source(b"\x80\x05\x8c\x01xQ."),
            "UnpicklingError: the result uses the BINPERSID opcode, which the runner never writes",
        ),
        (
            _pickled_result_writing_source(b"\x80\x05\x97."),
            "UnpicklingError: the result uses the NEXT_BUFFER opcode, which the runner never "
            "writes",
        ),
        # The scan passes these, and loading them fails in find_class.
        (
            _pickled_result_writing_source(b"\x80\x05\x8c\x02os\x8c\x06system\x93."),
            "UnpicklingError: the result references os.system; a result may hold only str, ",
        ),
        (
            _pickled_result_writing_source(
                b"\x80\x05X\x2c\x01\x00\x00" + b"m" * 300 + b"\x8c\x01x\x93."
            ),
            "UnpicklingError: the result references " + "m" * 97 + "....x; a result",
        ),
    ],
)
def test_unreadable_result_is_reported_as_an_error(src, error):
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert result.startswith(
        "The function execution process exited with code 0, but its result could not be read: "
        + error
    )


def test_unreadable_result_includes_the_standard_error_output():
    src = inspect.getsource(corrupt_result_function)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert "Standard error output of the process (at most the last 4096 characters):\n" in result
    assert result.endswith("writer stopped")


def test_deeply_nested_result_is_reported_as_an_error(monkeypatch, tmp_path):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    src = inspect.getsource(deeply_nested_result_function)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert result.startswith(
        "The function execution process exited with code 0, but its result could not be read: "
        "RecursionError: "
    )
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("datetime.date(2024, 1, 15)", datetime.date(2024, 1, 15)),
        (
            "datetime.datetime(2024, 1, 15, 8, 30, 5, 123)",
            datetime.datetime(2024, 1, 15, 8, 30, 5, 123),
        ),
        (
            "datetime.datetime(2024, 1, 15, 8, 30, tzinfo=datetime.timezone.utc)",
            datetime.datetime(2024, 1, 15, 8, 30, tzinfo=datetime.timezone.utc),
        ),
        (
            "decimal.Decimal('12345678901234567890.123456789012345678')",
            Decimal("12345678901234567890.123456789012345678"),
        ),
        ("bytes([0, 255, 97])", bytes([0, 255, 97])),
        ("datetime.timedelta(days=1, seconds=5)", datetime.timedelta(days=1, seconds=5)),
        ("[datetime.date(2024, 1, 15), None]", [datetime.date(2024, 1, 15), None]),
        ("{'a': decimal.Decimal('1.50')}", {"a": Decimal("1.50")}),
        ("{1: 'a'}", {1: "a"}),
        ("{'s': (1, b'x')}", {"s": (1, b"x")}),
        ("bytearray(b'x')", bytearray(b"x")),
        (
            "{datetime.date(2024, 1, 15): None, None: 1.5}",
            {datetime.date(2024, 1, 15): None, None: 1.5},
        ),
        (
            "datetime.datetime(2024, 1, 15, tzinfo=datetime.timezone(datetime.timedelta(hours=5)))",
            datetime.datetime(2024, 1, 15, tzinfo=datetime.timezone(datetime.timedelta(hours=5))),
        ),
        ("'text'", "text"),
        pytest.param(
            "[" * 100 + "1" + "]" * 100, eval("[" * 100 + "1" + "]" * 100), id="100_deep_lists"
        ),
    ],
)
def test_result_keeps_its_python_type(expression, expected):
    src = f"def f():\n    import datetime, decimal\n    return {expression}\n"
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert (succeeded, repr(result)) == (True, repr(expected))
    assert FunctionExecutionResult(format="SCALAR", value=result).to_json()


@pytest.mark.parametrize(
    ("expression", "error"),
    [
        ("{1}", "the result holds a value of type set;"),
        ("[frozenset({1})]", "the result holds a value of type frozenset;"),
        ("datetime.time(8, 30)", "the result holds a value of type time;"),
        ("{'a': datetime.timezone.utc}", "the result holds a value of type timezone;"),
        ("datetime.date", "the result holds a value of type type;"),
        ("{(1, 2): 'a'}", "the result holds a dict key of type tuple;"),
        (
            "{1: 'a', '1': 'b'}",
            "The dict keys 1 and '1' both convert to the key '1', so the dict can't be converted "
            "to JSON",
        ),
        pytest.param(
            "10 ** 5000",
            "the result holds an int that JSON can't hold: Exceeds the limit",
            id="long_int",
        ),
        pytest.param(
            "{10 ** 5000: 1}",
            "the result holds an int that JSON can't hold: Exceeds the limit",
            id="long_int_key",
        ),
        pytest.param(
            "[" * 101 + "1" + "]" * 101,
            "the result is nested more than 100 lists, tuples or dicts deep",
            id="deep_lists",
        ),
        pytest.param(
            "{'k': " * 101 + "1" + "}" * 101,
            "the result is nested more than 100 lists, tuples or dicts deep",
            id="deep_dicts",
        ),
    ],
)
def test_result_without_a_json_form_is_reported_as_an_error(expression, error):
    src = f"def f():\n    import datetime, decimal\n    return {expression}\n"
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert result.startswith("The function's result can't be sent as JSON: " + error)


@pytest.mark.parametrize(
    "expression",
    ["'x' * (10 * 1024 * 1024)", "'\u00e9' * (5 * 1024 * 1024)", "b'x' * (10 * 1024 * 1024)"],
)
def test_large_result_fits_in_the_default_memory_limit(expression):
    # The runner writes the pickled value to the file as it goes, so under the 100 MiB default
    # limit it does not also hold the value as pickled and encoded copies.
    src = f"def f():\n    return {expression}\n"
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert succeeded, result
    assert result == eval(expression)


def test_result_larger_than_the_memory_limit_is_not_read(tmp_path):
    # Fast mode writes a value each time it occurs, so the file can be far larger than the value
    # was in the function's memory. The calling process reads at most the limit.
    result_path = tmp_path / "result"
    value = b"x" * (2 * 1024 * 1024)
    with open(result_path, "wb") as f:
        f.write(b'{"success": true}\n')
        pickler = pickle.Pickler(f, pickle.HIGHEST_PROTOCOL)
        pickler.fast = True
        pickler.dump(value)
    assert _read_result(str(result_path), 3) == ({"success": True, "result": value}, None)
    assert _read_result(str(result_path), 2) == (
        {
            "success": False,
            "error": "The function's result is larger than EXECUTOR_MAX_MEMORY_LIMIT (2 MB) "
            "when written to the result file; return a smaller value or raise "
            "EXECUTOR_MAX_MEMORY_LIMIT",
        },
        None,
    )


def test_result_file_stops_growing_at_the_memory_limit(tmp_path):
    # Fast mode writes a shared value each time it occurs, so a value that is small in the
    # function's memory can pickle to far more than the limit. The runner stops writing at the
    # limit instead of writing until the timeout.
    source = "def f():\n    return [b'x' * (1024 * 1024)] * 300\n"
    function_path = tmp_path / "function.py"
    function_path.write_text(_function_file_source(source), encoding="utf-8")
    script_path = tmp_path / "runner.py"
    script_path.write_text(
        _generate_runner_script(
            source, cpu_time_limit=10, memory_limit=100, function_path=str(function_path)
        ),
        encoding="utf-8",
    )
    params_path = tmp_path / "params.pkl"
    params_path.write_bytes(cloudpickle.dumps({}))
    result_path = tmp_path / "result"
    subprocess.run(
        [sys.executable, str(script_path), str(params_path), str(result_path)],
        check=True,
        timeout=60,
    )
    assert result_path.stat().st_size <= 100 * MB_CONVERSION
    assert _read_result(str(result_path), 100) == (
        {
            "success": False,
            "error": "The function's result is larger than EXECUTOR_MAX_MEMORY_LIMIT (100 MB) "
            "when written to the result file; return a smaller value or raise "
            "EXECUTOR_MAX_MEMORY_LIMIT",
        },
        None,
    )


def test_result_larger_than_the_memory_limit_is_reported_as_an_error(monkeypatch):
    monkeypatch.setenv("EXECUTOR_MAX_MEMORY_LIMIT", "100")
    src = "def f():\n    return [b'x' * (1024 * 1024)] * 300\n"
    assert run_in_sandbox_subprocess(src, {}) == (
        False,
        "The function's result is larger than EXECUTOR_MAX_MEMORY_LIMIT (100 MB) when written "
        "to the result file; return a smaller value or raise EXECUTOR_MAX_MEMORY_LIMIT",
    )


def _list_of_empty_lists(count: int) -> bytes:
    return b'{"success": true}\n\x80\x05](' + b"]" * count + b"e."


_TOO_MANY_CONTAINERS_ERROR = (
    "The function's result holds more lists, tuples, dicts and items in them than "
    "EXECUTOR_MAX_MEMORY_LIMIT ({} MB) allows, counting 64 bytes for each list, tuple, dict or "
    "set, 8 for each item and the tables that hold the keys of dicts; return a smaller value or "
    "raise EXECUTOR_MAX_MEMORY_LIMIT"
)


def test_result_with_more_containers_than_the_memory_limit_allows_is_not_loaded(tmp_path):
    # Each `]` in the file is one byte, but each list it builds takes at least 64 bytes in the
    # calling process, and its place in the outer list 8 more. With a 1 MB limit, the outer list
    # may hold 14562 empty lists: 14563 * 64 + 14562 * 8 = 1048528 bytes.
    result_path = tmp_path / "result"
    result_path.write_bytes(_list_of_empty_lists(14562))
    assert _read_result(str(result_path), 1) == (
        {"success": True, "result": [[] for _ in range(14562)]},
        None,
    )
    result_path.write_bytes(_list_of_empty_lists(14563))
    assert _read_result(str(result_path), 1) == (
        {"success": False, "error": _TOO_MANY_CONTAINERS_ERROR.format(1)},
        None,
    )


def test_result_with_more_items_than_the_memory_limit_allows_is_not_loaded(tmp_path):
    # Each None in the file is one byte, but its place in the list takes 8 bytes in the calling
    # process, so a file well under the limit can still load far more than it.
    result_path = tmp_path / "result"
    result_path.write_bytes(b'{"success": true}\n\x80\x05](' + b"N" * 200_000 + b"e.")
    assert result_path.stat().st_size < MB_CONVERSION
    assert _read_result(str(result_path), 1) == (
        {"success": False, "error": _TOO_MANY_CONTAINERS_ERROR.format(1)},
        None,
    )
    assert _read_result(str(result_path), 2) == (
        {"success": True, "result": [None] * 200_000},
        None,
    )


@pytest.mark.parametrize("memory_limit", [100, 200])
def test_shared_containers_are_limited_by_the_memory_limit(monkeypatch, memory_limit):
    # A list shared many times is pickled as many lists, which the calling process builds.
    monkeypatch.setenv("EXECUTOR_MAX_MEMORY_LIMIT", str(memory_limit))
    src = "def f():\n    return [[]] * 2_000_000\n"
    succeeded, result = run_in_sandbox_subprocess(src, {})
    if memory_limit == 200:
        assert (succeeded, result) == (True, [[] for _ in range(2_000_000)])
    else:
        assert (succeeded, result) == (False, _TOO_MANY_CONTAINERS_ERROR.format(100))


@pytest.mark.parametrize(
    "pickled_value",
    [
        b"]" * 100_000 + b"a" * 99_999,  # lists, each appended to the one before
        b")" + b"\x85" * 99_999,  # tuples, each the single item of the next
        b"}X\x01\x00\x00\x00k" * 99_999 + b"}" + b"s" * 99_999,  # dicts, each under key "k"
    ],
    ids=["lists", "tuples", "dicts"],
)
def test_result_file_nested_far_past_the_limit_is_an_error(tmp_path, pickled_value):
    # The function can write the result file itself, nested far deeper than pickling the value
    # would allow. The scan reports it before the load.
    result_path = tmp_path / "result"
    result_path.write_bytes(b'{"success": true}\n\x80\x05' + pickled_value + b".")
    assert _read_result(str(result_path), 100) == (
        {
            "success": False,
            "error": "The function's result can't be sent as JSON: the result is nested more "
            "than 100 lists, tuples or dicts deep",
        },
        None,
    )


@pytest.mark.parametrize(
    "pickled_value",
    [
        # A dict whose key is a tuple nested 100000 deep.
        b"})" + b"\x85" * 100_000 + b"Ns",
        # A set and a frozenset holding such a tuple.
        b"\x8f()" + b"\x85" * 100_000 + b"\x90",
        b"()" + b"\x85" * 100_000 + b"\x91",
    ],
    ids=["dict key", "set item", "frozenset item"],
)
def test_deeply_nested_hashed_tuple_is_an_error_without_being_loaded(tmp_path, pickled_value):
    # Hashing a tuple recurses without a limit, so loading this file would crash the process that
    # reads it. The read runs in a child process, so a crash fails this test instead of the run.
    result_path = tmp_path / "result"
    result_path.write_bytes(b'{"success": true}\n\x80\x05' + pickled_value + b".")
    reader = (
        "import sys\n"
        "from unitycatalog.ai.core.executor.local_subprocess import _read_result\n"
        "print(repr(_read_result(sys.argv[1], 100)))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", reader, str(result_path)],
        capture_output=True,
        text=True,
        timeout=60,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    expected = (
        {
            "success": False,
            "error": "The function's result can't be sent as JSON: the result is nested more "
            "than 100 lists, tuples or dicts deep",
        },
        None,
    )
    assert proc.stdout.strip() == repr(expected)


# The date 2000-01-01, built with OBJ from a MARK, the class and its arguments.
_OBJ_DATE = b"(\x8c\x08datetime\x8c\x04date\x93M\xd0\x07K\x01K\x01o"


@pytest.mark.parametrize(
    ("pickled_value", "opcode"),
    [
        # A dict whose key is a tuple nested 200000 deep. Every 99 levels, BUILD with a None
        # state leaves the tuple on the stack unchanged.
        (b"})" + (b"\x85" * 99 + b"Nb") * 2000 + b"Ns", "BUILD"),
        # A dict whose key is a tuple nested 199 deep. OBJ takes its class from above the MARK.
        (
            b"N})" + b"\x85" * 99 + _OBJ_DATE + b"\x86" + b"\x85" * 98 + b"Ns",
            "OBJ",
        ),
    ],
    ids=["BUILD", "OBJ"],
)
def test_result_with_an_opcode_the_runner_never_writes_is_not_loaded(
    tmp_path, pickled_value, opcode
):
    # The runner's pickler never writes these opcodes, so the scan refuses them instead of
    # following what they do to the stack. Loading this file could crash the process that reads
    # it, so the read runs in a child process.
    result_path = tmp_path / "result"
    result_path.write_bytes(b'{"success": true}\n\x80\x05' + pickled_value + b".")
    reader = (
        "import sys\n"
        "from unitycatalog.ai.core.executor.local_subprocess import _read_result\n"
        "print(repr(_read_result(sys.argv[1], 100)))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", reader, str(result_path)],
        capture_output=True,
        text=True,
        timeout=60,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    expected = (
        None,
        f"UnpicklingError: the result uses the {opcode} opcode, which the runner never writes",
    )
    assert proc.stdout.strip() == repr(expected)


@pytest.mark.parametrize(
    "pickled_value",
    [
        b"]" * 10_000 + b"N" * 60_000 + b"N",  # values left on the stack
        b"]" * 10_000 + b"(" * 60_000 + b"N",  # marks
    ],
    ids=["values", "marks"],
)
def test_result_with_more_stack_entries_than_the_memory_limit_allows_is_not_loaded(
    tmp_path, pickled_value
):
    # Each value or mark on the unpickler's stack takes 8 bytes in the calling process, also
    # before it is added to a list, tuple, dict or set. With a 1 MB limit, 10000 empty lists
    # take 640000 bytes, and 60000 more entries on the stack take 480000.
    result_path = tmp_path / "result"
    result_path.write_bytes(b'{"success": true}\n\x80\x05' + pickled_value + b".")
    assert result_path.stat().st_size < MB_CONVERSION
    assert _read_result(str(result_path), 1) == (
        {"success": False, "error": _TOO_MANY_CONTAINERS_ERROR.format(1)},
        None,
    )


def test_result_with_more_opcodes_than_the_memory_limit_allows_is_not_loaded(tmp_path):
    # PROTO changes nothing on the stack, but each one is a step of the scan. The scan allows
    # one opcode for each 8 bytes of the limit, 131072 for 1 MB, counting NONE and STOP.
    result_path = tmp_path / "result"
    result_path.write_bytes(b'{"success": true}\n' + b"\x80\x05" * 131_070 + b"N.")
    assert _read_result(str(result_path), 1) == ({"success": True, "result": None}, None)
    result_path.write_bytes(b'{"success": true}\n' + b"\x80\x05" * 131_071 + b"N.")
    assert _read_result(str(result_path), 1) == (
        {
            "success": False,
            "error": "The function's result file holds more pickle opcodes than "
            "EXECUTOR_MAX_MEMORY_LIMIT (1 MB) allows, counting 8 bytes for each; return a "
            "smaller value or raise EXECUTOR_MAX_MEMORY_LIMIT",
        },
        None,
    )


@pytest.mark.parametrize(
    ("contents", "error"),
    [
        # Only the exact line the runner writes is followed by a pickled value.
        (
            b'{"success": true, "x": 1}\n' + pickle.dumps(1, pickle.HIGHEST_PROTOCOL),
            "UnicodeDecodeError: ",
        ),
        (b'{"success": true}', 'expected {"success": false, "error": "<text>"}'),
        (b'{"success": false, "error": [1]}', 'expected {"success": false, "error": "<text>"}'),
        (b'{"success": false}', 'expected {"success": false, "error": "<text>"}'),
        (
            b'{"success": false, "error": "' + b"x" * (1024 * 1024) + b'"}',
            'the result file is 1048607 bytes and does not start with {"success": true}; an '
            "error record is at most 1048576 bytes",
        ),
    ],
    ids=["other header", "success without value", "list error", "no error", "large record"],
)
def test_error_record_must_be_small_with_a_text_error(tmp_path, contents, error):
    result_path = tmp_path / "result"
    result_path.write_bytes(contents)
    result_data, read_error = _read_result(str(result_path), 100)
    assert result_data is None
    assert read_error.startswith(error)


def test_error_record_with_a_text_error_is_returned(tmp_path):
    result_path = tmp_path / "result"
    result_path.write_bytes(b'{"success": false, "error": "boom"}')
    assert _read_result(str(result_path), 100) == ({"success": False, "error": "boom"}, None)


def test_long_error_keeps_its_end():
    src = "def f():\n    raise ValueError('x' * 200_000 + 'end')\n"
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert len(result) == 80_000
    assert result.startswith("...")
    assert result.endswith("xxxend\n")


def test_unpicklable_result_is_reported_as_an_error():
    src = inspect.getsource(lock_returning_function)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert "\nTypeError: " in result


@pytest.mark.parametrize(
    ("src", "class_name"),
    [
        ("class Point:\n    pass\n\ndef f(path):\n    return Point()\n", "__main__.Point"),
        (
            "def f(path):\n"
            "    with open(os.path.join(path, 'runtime_module.py'), 'w') as f:\n"
            "        f.write('class Thing:\\n    pass\\n')\n"
            "    sys.path.insert(0, path)\n"
            "    import runtime_module\n"
            "    return runtime_module.Thing()\n",
            "runtime_module.Thing",
        ),
        (
            "def f(path):\n    import collections\n    return collections.OrderedDict(a=1)\n",
            "collections.OrderedDict",
        ),
        # Unpickling this would raise SystemExit in the calling process.
        (
            "class Exiting:\n"
            "    def __reduce__(self):\n"
            "        return (sys.exit, ('exited',))\n"
            "\n"
            "def f(path):\n"
            "    return Exiting()\n",
            "sys.exit",
        ),
    ],
)
def test_result_of_another_class_is_reported_as_unreadable(src, class_name, tmp_path):
    succeeded, result = run_in_sandbox_subprocess(src, {"path": str(tmp_path)})
    assert not succeeded
    assert result.startswith(
        "The function execution process exited with code 0, but its result could not be read: "
        f"UnpicklingError: the result references {class_name};"
    )


def test_result_nested_deeper_than_pickle_allows_is_reported_as_an_error():
    src = "def f():\n    x = []\n    for _ in range(20000):\n        x = [x]\n    return x\n"
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert "\nRecursionError: " in result


@pytest.mark.skipif(sys.version_info < (3, 11), reason="exception notes are new in Python 3.11")
def test_long_traceback_keeps_the_exception_line_when_notes_follow_it():
    src = (
        "def f():\n"
        "    error = ValueError('the real cause')\n"
        "    for i in range(2000):\n"
        "        error.add_note(f'note {i}: ' + 'x' * 100)\n"
        "    raise error\n"
    )
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert len(result) <= 80_000
    assert result.startswith("...")
    assert "note 1999: " in result
    assert result.endswith("\nValueError: the real cause")


def test_cyclic_result_is_reported_as_an_error():
    src = "def f():\n    x = [1]\n    x.append(x)\n    return x\n"
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert "ValueError: fast mode: can't pickle cyclic objects" in result


@pytest.mark.parametrize("empty", ["()", "[]"])
def test_shared_result_is_expanded_by_the_subprocess(empty):
    src = (
        f"def f():\n    t = {empty}\n    for _ in range(4):\n        t = (t, [t])\n"
        "    return {'k': t}\n"
    )
    t = eval(empty)
    for _ in range(4):
        t = (t, [t])
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert (succeeded, result) == (True, {"k": t})
    # Equal values compare equal whether shared or not: check that each occurrence is a copy.
    shared = result["k"]
    assert shared[0] is not shared[1][0]
    assert shared[0][0] is not shared[1][0][0]


def _run_and_report_temporary_files(monkeypatch, tmp_path_factory, seconds, timeout):
    temp_dir = tmp_path_factory.mktemp("executor_temp")
    report_path = tmp_path_factory.mktemp("report") / "dirs.json"
    monkeypatch.setattr(tempfile, "tempdir", str(temp_dir))
    monkeypatch.setenv("EXECUTOR_TIMEOUT", timeout)
    src = inspect.getsource(temporary_files_location_function)
    succeeded, result = run_in_sandbox_subprocess(
        src, {"report_path": str(report_path), "seconds": seconds}
    )
    reported_dirs = [Path(d).resolve() for d in json.loads(report_path.read_text())]
    assert reported_dirs == [temp_dir.resolve()] * 2
    assert list(temp_dir.iterdir()) == []
    return succeeded, result


def test_temporary_files_are_removed_after_a_run(monkeypatch, tmp_path_factory):
    succeeded, result = _run_and_report_temporary_files(
        monkeypatch, tmp_path_factory, seconds=0, timeout="20"
    )
    assert succeeded
    assert result == 3


_real_named_temporary_file = tempfile.NamedTemporaryFile


def _fail_to_create_the_file(*args, **kwargs):
    raise OSError(28, "No space left on device")


def _fail_to_write_the_file(*args, **kwargs):
    # A disk that fills up after the file is created: the file exists, but writing to it fails.
    f = _real_named_temporary_file(*args, **kwargs)

    def write(data):
        raise OSError(28, "No space left on device")

    f.write = write
    return f


@pytest.mark.parametrize(
    "failing",
    [
        pytest.param(_fail_to_create_the_file, id="create"),
        pytest.param(_fail_to_write_the_file, id="write"),
    ],
)
def test_arguments_that_cannot_be_written_are_reported_as_an_error(monkeypatch, tmp_path, failing):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))

    # Only the arguments file fails; the runner scripts are written the same way.
    def named_temporary_file(*args, **kwargs):
        if kwargs.get("suffix") == ".pkl":
            return failing(*args, **kwargs)
        return _real_named_temporary_file(*args, **kwargs)

    monkeypatch.setattr(tempfile, "NamedTemporaryFile", named_temporary_file)
    succeeded, result = run_in_sandbox_subprocess(
        inspect.getsource(simple_function), {"x": 1, "y": 2}
    )
    assert not succeeded
    assert result.startswith(
        "Failed to write the function arguments to a temporary file: [Errno 28]"
    )
    assert list(tmp_path.iterdir()) == []


def test_arguments_that_cannot_be_pickled_are_not_reported_as_a_write_failure(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))

    class Unpicklable:
        def __reduce__(self):
            raise OSError("cannot pickle this value")

    with pytest.raises(OSError, match="cannot pickle this value"):
        run_in_sandbox_subprocess(inspect.getsource(simple_function), {"x": Unpicklable(), "y": 2})
    assert list(tmp_path.iterdir()) == []


def test_temporary_files_are_removed_after_a_timeout(monkeypatch, tmp_path_factory):
    succeeded, result = _run_and_report_temporary_files(
        monkeypatch, tmp_path_factory, seconds=30, timeout="5"
    )
    assert not succeeded
    assert result.startswith("The function execution has timed out and has been canceled")


def test_large_arguments_are_passed_to_the_function(monkeypatch, tmp_path):
    # Larger than the command line allows: 32767 characters on Windows, and 128 KiB for one
    # argument on Linux.
    text = "x" * 300_000
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    src = "def text_length(text: str) -> int:\n    return len(text)\n"

    assert run_in_sandbox_subprocess(src, {"text": text}) == (True, len(text))
    assert list(tmp_path.iterdir()) == []


def test_computational_complex_function():
    src = inspect.getsource(computational_complex_function)
    succeeded, result = run_in_sandbox_subprocess(src, {"x": 2, "y": 6})
    assert succeeded
    assert result == 2016


def test_guard_against_high_cpu_usage(monkeypatch):
    monkeypatch.setenv("EXECUTOR_MAX_CPU_TIME_LIMIT", "1")
    src = inspect.getsource(computational_complex_function)
    succeeded, result = run_in_sandbox_subprocess(src, {"x": 2, "y": 100})
    assert not succeeded
    assert "The function execution has been terminated with a signal" in result


def test_function_execution_timeout(monkeypatch):
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "1")
    src = inspect.getsource(sleep_function)
    succeeded, result = run_in_sandbox_subprocess(src, {"seconds": 2})
    assert not succeeded
    assert "The function execution has timed out and has been canceled" in result


def start_child_process(seconds: int, wait: bool, pid_path: str) -> int:
    import subprocess
    import sys

    child = subprocess.Popen([sys.executable, "-c", f"import time; time.sleep({seconds})"])
    with open(pid_path, "w") as f:
        f.write(str(child.pid))
    if wait:
        child.wait()
    return child.pid


def _stop_process(pid: int) -> None:
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        pass


def test_function_that_leaves_a_process_running_returns_its_result(monkeypatch, tmp_path):
    # The process that the function starts inherits the runner's stdout and stderr.
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "20")
    pid_path = tmp_path / "pid"
    src = inspect.getsource(start_child_process)
    start = time.monotonic()
    try:
        succeeded, result = run_in_sandbox_subprocess(
            src, {"seconds": 90, "wait": False, "pid_path": str(pid_path)}
        )
        elapsed = time.monotonic() - start
    finally:
        if pid_path.exists():
            _stop_process(int(pid_path.read_text()))
    assert (succeeded, result) == (True, int(pid_path.read_text()))
    assert elapsed < 30


def start_process_that_writes_later(report_path: str) -> str:
    import subprocess
    import sys

    code = (
        "import os, stat, sys, time\n"
        "time.sleep(4)\n"
        "sys.stdout.write('x' * 1_000_000)\n"
        "sys.stdout.flush()\n"
        "with open(sys.argv[1] + '.tmp', 'w') as f:\n"
        "    f.write(str(stat.S_ISFIFO(os.fstat(1).st_mode)))\n"
        "os.replace(sys.argv[1] + '.tmp', sys.argv[1])\n"
    )
    subprocess.Popen([sys.executable, "-c", code, report_path])
    print("printed by the function")  # noqa: T201
    return "returned"


def test_output_of_a_process_left_running_is_discarded(caplog, tmp_path):
    # Its later output is not part of the function's, does not block it, and is not kept in a file.
    report_path = tmp_path / "report"
    src = inspect.getsource(start_process_that_writes_later)
    with caplog.at_level(logging.DEBUG, logger="unitycatalog.ai.core.executor.local_subprocess"):
        result = run_in_sandbox_subprocess(src, {"report_path": str(report_path)})

    assert result == (True, "returned")
    assert [r.getMessage() for r in caplog.records if "Subprocess std" in r.getMessage()] == [
        "Subprocess stdout: printed by the function\n"
    ]
    deadline = time.monotonic() + 30
    while not report_path.exists() and time.monotonic() < deadline:
        time.sleep(0.1)
    assert report_path.read_text() == "True"


def _process_is_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    # A killed process that nothing has reaped yet is a zombie, which no longer runs.
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return True


def test_timeout_applies_to_a_function_that_waits_for_a_child_process(monkeypatch, tmp_path):
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "8")
    pid_path = tmp_path / "pid"
    src = inspect.getsource(start_child_process)
    start = time.monotonic()
    try:
        succeeded, result = run_in_sandbox_subprocess(
            src, {"seconds": 90, "wait": True, "pid_path": str(pid_path)}
        )
        elapsed = time.monotonic() - start
        child_pid = int(pid_path.read_text())
        if os.name == "posix":
            # The child process runs in the runner's session, which is killed with the runner.
            deadline = time.monotonic() + 10
            while _process_is_running(child_pid) and time.monotonic() < deadline:
                time.sleep(0.1)
            assert not _process_is_running(child_pid)
    finally:
        if pid_path.exists():
            _stop_process(int(pid_path.read_text()))
    assert not succeeded
    assert result.startswith("The function execution has timed out and has been canceled")
    assert elapsed < 30


def test_no_op_function():
    src = inspect.getsource(no_op)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert succeeded
    assert "The function execution has completed, but no output was produced" in result


def test_exception_in_function():
    def raise_exception():
        raise ValueError("This is a test exception")

    src = inspect.getsource(raise_exception)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert "ValueError: This is a test exception" in result


def test_allowed_import_function():
    src = inspect.getsource(allowed_import_function)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert succeeded
    assert result == 4.0


def test_none_returning_function():
    src = inspect.getsource(none_returning_function)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert succeeded
    assert "The function execution has completed, but no output was produced" in result


def test_whitespace_only_line_inside_string_is_kept():
    src = 'def padded():\n    return """a\n    \nb"""\n'
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert (succeeded, result) == (True, "a\n    \nb")


def test_source_that_does_not_tokenize_is_rejected_as_invalid():
    with pytest.raises(ValueError, match="Invalid Python source code"):
        run_in_sandbox_subprocess('def unterminated():\n    return """a\n', {})


def test_non_callable_function():
    # run_in_sandbox_subprocess now expects a string containing function source.
    with pytest.raises(TypeError):
        run_in_sandbox_subprocess(12345, {})


def test_runner_script_skips_limits_without_resource_module(monkeypatch, capsys, tmp_path):
    monkeypatch.setitem(sys.modules, "resource", None)
    source = inspect.getsource(simple_function)
    function_path = tmp_path / "function.py"
    function_path.write_text(_function_file_source(source), encoding="utf-8")
    script = _generate_runner_script(
        source, cpu_time_limit=1, memory_limit=1, function_path=str(function_path)
    )
    monkeypatch.setitem(sys.modules, "__main__", sys.modules["__main__"])
    namespace = {"__name__": "runner"}

    exec(script, namespace)
    namespace["limit_resources"]()

    assert capsys.readouterr().err == ""
    assert namespace["function_module"].simple_function(x=1, y=2) == 3


def test_function_can_pickle_what_it_defines():
    src = (
        "class Point:\n"
        "    def __init__(self, x):\n"
        "        self.x = x\n"
        "\n"
        "def f(a: int, b: int) -> int:\n"
        "    import pickle\n"
        "    return pickle.loads(pickle.dumps(Point(a))).x + b + len(pickle.dumps(f)) * 0\n"
    )
    assert run_in_sandbox_subprocess(src, {"a": 1, "b": 2}) == (True, 3)


def test_function_can_run_a_spawn_pool():
    src = (
        "def f(a: int, b: int) -> int:\n"
        "    import multiprocessing as mp\n"
        "    with mp.get_context('spawn').Pool(1) as pool:\n"
        "        return pool.apply(sq, (a,)) + b\n"
        "\n"
        "def sq(x):\n"
        "    return x * x\n"
    )
    assert run_in_sandbox_subprocess(src, {"a": 2, "b": 2}) == (True, 6)


def test_function_sees_its_main_name_and_file():
    src = "def f(a: int, b: int) -> str:\n    return __name__ + '|' + __file__\n"
    succeeded, result = run_in_sandbox_subprocess(src, {"a": 1, "b": 2})
    assert succeeded
    assert result.startswith("__main__|") and result.endswith(".py")


@pytest.mark.parametrize("name", ["limit_resources", "main", "json"])
def test_function_named_like_a_runner_name_works_in_a_spawn_pool(name):
    src = (
        "def f(a: int, b: int) -> int:\n"
        "    import multiprocessing as mp\n"
        "    with mp.get_context('spawn').Pool(1) as pool:\n"
        f"        return pool.apply({name}, (a,)) + b\n"
        "\n"
        f"def {name}(x: int) -> int:\n"
        "    return x * 2\n"
    )
    assert run_in_sandbox_subprocess(src, {"a": 2, "b": 2}) == (True, 6)


def test_inspect_reads_the_source_of_a_class_defined_in_the_function():
    src = (
        "def f(a: int, b: int) -> int:\n"
        "    import inspect\n"
        "    class C:\n"
        "        pass\n"
        "    return a + b if 'class C' in inspect.getsource(C) else -1\n"
    )
    assert run_in_sandbox_subprocess(src, {"a": 1, "b": 2}) == (True, 3)


def test_function_can_use_the_modules_the_runner_imported_without_importing_them():
    src = (
        "def f(x: int) -> str:\n"
        "    return json.dumps({'x': x, 'sep': os.sep == sys.modules['os'].sep})\n"
    )
    assert run_in_sandbox_subprocess(src, {"x": 1}) == (True, '{"x": 1, "sep": true}')


@pytest.mark.parametrize(
    ("exit_code", "read_error", "memory_limit_scope", "detail", "expected"),
    [
        (
            -9,
            "corrupt pickle",
            LOCAL_MEMORY_LIMIT_SCOPE,
            "\nStandard error output:\nboom\n",
            TERMINATED_MESSAGE_TEMPLATE.format(
                signal_num=9, memory_limit_scope=LOCAL_MEMORY_LIMIT_SCOPE
            ),
        ),
        (
            None,
            None,
            SANDBOX_MEMORY_LIMIT_SCOPE,
            "",
            EXITED_WITHOUT_RESULT_MESSAGE_TEMPLATE.format(exit_code=None),
        ),
        (
            None,
            "corrupt pickle",
            SANDBOX_MEMORY_LIMIT_SCOPE,
            "",
            UNREADABLE_RESULT_MESSAGE_TEMPLATE.format(exit_code=None, error="corrupt pickle"),
        ),
        (
            1,
            None,
            LOCAL_MEMORY_LIMIT_SCOPE,
            "\nStandard error output:\nboom\n",
            EXITED_WITHOUT_RESULT_MESSAGE_TEMPLATE.format(exit_code=1)
            + "\nStandard error output:\nboom\n",
        ),
        (
            0,
            "corrupt pickle",
            LOCAL_MEMORY_LIMIT_SCOPE,
            "\nStandard error output:\nboom\n",
            UNREADABLE_RESULT_MESSAGE_TEMPLATE.format(exit_code=0, error="corrupt pickle")
            + "\nStandard error output:\nboom\n",
        ),
    ],
    ids=[
        "signal-omits-detail-and-read-error",
        "none-exit-code-without-read-error",
        "none-exit-code-with-read-error",
        "nonzero-exit-code-appends-detail",
        "zero-exit-code-with-read-error-appends-detail",
    ],
)
def test_no_result_error_message(exit_code, read_error, memory_limit_scope, detail, expected):
    assert no_result_error_message(exit_code, read_error, memory_limit_scope, detail) == expected


def _pickled_long(value: int) -> bytes:
    data = value.to_bytes((value.bit_length() + 8) // 8, "little", signed=True)
    return b"\x8a" + bytes([len(data)]) + data


def _pickled_decimal(text: str) -> bytes:
    data = text.encode()
    return b"\x8c\x07decimal\x8c\x07Decimal\x93\x8c" + bytes([len(data)]) + data + b"\x85R"


# 200000 distinct ints, and 200000 distinct Decimals, that all have the hash 1: the multiples of
# `sys.hash_info.modulus` plus one. Inserting them into one dict or set compares each with all the
# keys before it, about 20 billion comparisons.
_EQUAL_HASH_INTS = [k * sys.hash_info.modulus + 1 for k in range(1, 200_001)]
_EQUAL_HASH_KEYS = {
    "int": b"".join(_pickled_long(n) for n in _EQUAL_HASH_INTS),
    "Decimal": b"".join(_pickled_decimal(str(n)) for n in _EQUAL_HASH_INTS),
}

# An int of 1 MB with the hash 1, which takes minutes to compare with, or convert to, a Decimal.
_LONG_INT = (1 << (8 * 1024 * 1024)) // sys.hash_info.modulus * sys.hash_info.modulus + 1
_LONG_INT_DATA = _LONG_INT.to_bytes(_LONG_INT.bit_length() // 8 + 1, "little", signed=True)
_PICKLED_LONG_INT = b"\x8b" + len(_LONG_INT_DATA).to_bytes(4, "little") + _LONG_INT_DATA


def _pickled_probe_chain(length: int, updates: int) -> bytes:
    """
    A dict of `length` small ints, each with a hash of its own, then `updates` updates of the key
    0. A dict of 2**20 slots looks for the key 0 in the slots 0, 1, 6, 31 and so on, 5 * i + 1
    after i, and the ints take these slots first, so each update passes all of them.
    """
    slot, chain = 0, [2**20]
    for _ in range(length - 1):
        slot = (slot * 5 + 1) % 2**20
        chain.append(slot)
    ints = b"".join(b"J" + n.to_bytes(4, "little") + b"N" for n in chain)
    return b"}(" + ints + b"K\x00N" * updates + b"u"


def _read_result_in_child_process(result_path: Path) -> str:
    """
    The repr of what `_read_result` returns with a CPU time limit of 1 second, read with a timeout
    so that a hang is an error.
    """
    reader = (
        "import sys\n"
        "from unitycatalog.ai.core.executor.local_subprocess import _read_result\n"
        "print(repr(_read_result(sys.argv[1], 100, 1)))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", reader, str(result_path)],
        capture_output=True,
        text=True,
        timeout=90,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    return proc.stdout.strip()


_NO_JSON_FORM_ERROR = (
    "The function's result can't be sent as JSON: the result holds a {} of type {}; a result may "
    "hold only "
    "str, bytes, bytearray, int, float, bool, None, datetime.date, datetime.datetime, "
    "datetime.timedelta and decimal.Decimal values, and lists, tuples and dicts of them, with "
    "dict keys of these types"
)
_SLOW_KEYS_ERROR = (
    "The function's result can't be loaded: inserting the keys of its dicts takes more CPU time "
    "than EXECUTOR_MAX_CPU_TIME_LIMIT ({} seconds) allows; return a smaller value or raise "
    "EXECUTOR_MAX_CPU_TIME_LIMIT"
)
_LONG_INT_AND_DECIMAL_KEYS_ERROR = (
    "The function's result can't be loaded: the result holds an int key of more than 4096 bits "
    "and a Decimal key in one dict"
)


@pytest.mark.parametrize(
    ("pickled_value", "error"),
    [
        (
            b"}(" + b"".join(_pickled_long(n) + b"N" for n in _EQUAL_HASH_INTS) + b"u",
            _SLOW_KEYS_ERROR.format(1),
        ),
        (
            b"}(" + _EQUAL_HASH_KEYS["Decimal"].replace(b"\x85R", b"\x85RN") + b"u",
            _SLOW_KEYS_ERROR.format(1),
        ),
        (_pickled_probe_chain(600_000, 2_000_000), _SLOW_KEYS_ERROR.format(1)),
        (
            b"\x8f(" + _EQUAL_HASH_KEYS["int"] + b"\x90",
            _NO_JSON_FORM_ERROR.format("value", "set"),
        ),
        (
            b"(" + _EQUAL_HASH_KEYS["int"] + b"\x91",
            _NO_JSON_FORM_ERROR.format("value", "frozenset"),
        ),
        (
            # Tuples (0, n) hash differently for each n, but a tuple is never a valid key.
            b"}("
            + b"".join(b"K\x00" + _pickled_long(n) + b"\x86N" for n in _EQUAL_HASH_INTS)
            + b"u",
            _NO_JSON_FORM_ERROR.format("dict key", "tuple"),
        ),
        (
            b"}(" + _pickled_decimal("1") + b"N" + _PICKLED_LONG_INT + b"Nu",
            _LONG_INT_AND_DECIMAL_KEYS_ERROR,
        ),
        (
            # The other order, added one at a time.
            b"}" + _PICKLED_LONG_INT + b"Ns" + _pickled_decimal("1") + b"Ns",
            _LONG_INT_AND_DECIMAL_KEYS_ERROR,
        ),
    ],
    ids=[
        "dict of ints",
        "dict of Decimals",
        "probe chain",
        "set",
        "frozenset",
        "dict of tuples",
        "Decimal and long int",
        "long int and Decimal",
    ],
)
def test_result_with_keys_that_are_slow_to_insert_is_an_error_without_being_loaded(
    tmp_path, pickled_value, error
):
    # The function can write the result file itself. Loading these values would take the calling
    # process minutes or hours, outside the execution timeout, so the scan refuses them first.
    result_path = tmp_path / "result"
    result_path.write_bytes(b'{"success": true}\n\x80\x05' + pickled_value + b".")
    expected = ({"success": False, "error": error}, None)
    assert _read_result_in_child_process(result_path) == repr(expected)


def test_decimal_built_from_an_int_is_an_error_without_being_built(tmp_path):
    result_path = tmp_path / "result"
    result_path.write_bytes(
        b'{"success": true}\n\x80\x05\x8c\x07decimal\x8c\x07Decimal\x93'
        + _PICKLED_LONG_INT
        + b"\x85R."
    )
    error = (
        "UnpicklingError: the result builds a Decimal from something other than one str, which "
        "the runner never writes"
    )
    assert _read_result_in_child_process(result_path) == repr((None, error))


def test_value_that_only_the_scan_fails_to_build_is_an_error(tmp_path, monkeypatch):
    # The scan can run out of memory where the load would not. The load must not go on to the
    # opcodes after that value, which the scan has not checked.
    built = []

    def date(data):
        built.append(data)
        if len(built) == 1:
            raise MemoryError()
        return datetime.date(data)

    monkeypatch.setitem(local_subprocess._RESULT_CLASSES, ("datetime", "date"), date)
    result_path = tmp_path / "result"
    with open(result_path, "wb") as f:
        f.write(b'{"success": true}\n')
        pickler = pickle.Pickler(f, pickle.HIGHEST_PROTOCOL)
        pickler.fast = True
        pickler.dump([datetime.date(2000, 1, 1), datetime.date(2000, 1, 2)])
    assert _read_result(str(result_path), 100) == (None, "UnpicklingError: MemoryError: ")
    assert len(built) == 1


@pytest.mark.parametrize(
    "value",
    [
        # Distinct keys that share a hash, as a real result might hold.
        {-1: "a", -2: "b", 0.5: "c", 2**60: "d"},
        {n: n for n in _EQUAL_HASH_INTS[:1000]},
        {Decimal(n): n for n in _EQUAL_HASH_INTS[:1000]},
        # Powers of two repeat their hashes every 61 exponents.
        {2**n: n for n in range(1100)},
        {2.0**n: n for n in range(-1000, 1000)},
        {1.5: 1, Decimal("2.5"): 2, datetime.timedelta(days=1): 3, 2**100: 4},
        # An int key with the hash of a Decimal key, and a longer one with a hash of its own.
        {Decimal(1): 1, 2**61: 2, 2**1000: 3},
        {
            datetime.datetime(2000, 1, 1, tzinfo=datetime.timezone.utc): 1,
            datetime.date(2000, 1, 1): 2,
            "k": [{n: None} for n in _EQUAL_HASH_INTS[:100]],
        },
    ],
    ids=[
        "small collisions",
        "1000 ints",
        "1000 Decimals",
        "int powers of two",
        "float powers of two",
        "numeric keys",
        "int and Decimal",
        "nested dicts",
    ],
)
def test_result_with_equal_hash_keys_is_loaded(tmp_path, value):
    result_path = tmp_path / "result"
    with open(result_path, "wb") as f:
        f.write(b'{"success": true}\n')
        # As the runner writes it.
        pickler = pickle.Pickler(f, pickle.HIGHEST_PROTOCOL)
        pickler.fast = True
        pickler.dump(value)
    assert _read_result(str(result_path), 100) == ({"success": True, "result": value}, None)


def test_result_with_many_decimal_nan_keys_is_loaded(tmp_path):
    # The hash of a NaN depends on its address, so NaNs share one when an address is used again.
    # The runner writes 1000 keys at a time, so the scan must keep the keys it has seen.
    result_path = tmp_path / "result"
    with open(result_path, "wb") as f:
        f.write(b'{"success": true}\n')
        pickler = pickle.Pickler(f, pickle.HIGHEST_PROTOCOL)
        pickler.fast = True
        pickler.dump({Decimal(f"NaN{n}"): n for n in range(1, 30_001)})
    record, error = _read_result(str(result_path), 100)
    assert error is None
    assert record["success"], record["error"]
    # A NaN is not equal to itself, so compare the text of the keys.
    assert {str(key): value for key, value in record["result"].items()} == {
        f"NaN{n}": n for n in range(1, 30_001)
    }


def test_scan_of_dict_keys_takes_no_more_memory_than_the_limit():
    # The keys arrive 1000 at a time, as the runner writes them. The memory of the dict that holds
    # them counts against the limit. While it grows, its old and new tables both exist, and the
    # keys themselves are not counted, as in the load.
    batches = [
        b"(" + b"".join(b"G" + struct.pack(">d", n + 0.5) + b"N" for n in batch) + b"u"
        for batch in (range(first, first + 1000) for first in range(0, 50_000, 1000))
    ]
    pickled_result = io.BytesIO(b"\x80\x05}" + b"".join(batches) + b".")
    tracemalloc.start()
    try:
        with pytest.raises(_ResultLimitError, match="EXECUTOR_MAX_MEMORY_LIMIT"):
            _scan_result(pickled_result, 1)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 3 * 1024 * 1024


def test_keys_of_finished_dicts_do_not_count_against_the_limit():
    # 8000 dicts of one key: 80 bytes each for the dict and its item, over 200 with its keys.
    rows = io.BytesIO()
    pickler = pickle.Pickler(rows, pickle.HIGHEST_PROTOCOL)
    pickler.fast = True
    pickler.dump([{"id": n} for n in range(8_000)])
    rows.seek(0)
    _scan_result(rows, 1)


def test_keys_of_dicts_in_an_unfinished_tuple_count_against_the_limit():
    # A tuple takes all its items at once, unlike a list, which takes 1000 at a time. Until then
    # each dict is on the stack, where a later opcode could still add keys to it.
    rows = io.BytesIO()
    pickler = pickle.Pickler(rows, pickle.HIGHEST_PROTOCOL)
    pickler.fast = True
    pickler.dump(tuple({"id": n} for n in range(8_000)))
    rows.seek(0)
    with pytest.raises(_ResultLimitError, match="the tables that hold the keys of dicts"):
        _scan_result(rows, 1)
    rows.seek(0)
    _scan_result(rows, 3)


@pytest.mark.parametrize(
    "pickled_values",
    [b"(" + b"N" * 300_000, b"(N" * 300_000],
    ids=["values after one mark", "a mark before each value"],
)
def test_scan_takes_no_more_memory_than_the_limit(pickled_values):
    # A file of marks and None values only, which the load would hold on its stack, a pointer
    # each. The scan keeps no more for each of them than the pointer it counts against the limit,
    # so it stays within the limit plus the spare room that a growing list keeps, as the load's
    # stack does.
    pickled_result = io.BytesIO(b"\x80\x05" + pickled_values + b".")
    tracemalloc.start()
    try:
        with pytest.raises(_ResultLimitError):
            _scan_result(pickled_result, 1)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 1.25 * 1024 * 1024


@pytest.mark.parametrize(("key_type", "pickled_key"), [("list", b"]"), ("dict", b"}")])
def test_list_or_dict_as_a_dict_key_is_an_error_without_being_loaded(
    tmp_path, key_type, pickled_key
):
    result_path = tmp_path / "result"
    result_path.write_bytes(b'{"success": true}\n\x80\x05}' + pickled_key + b"Ns.")
    error = _NO_JSON_FORM_ERROR.format("dict key", key_type)
    assert _read_result(str(result_path), 100) == ({"success": False, "error": error}, None)


def _scan_dicts_of_one_key(dicts: int, cpu_time_limit: int) -> None:
    pickled_result = io.BytesIO()
    pickler = pickle.Pickler(pickled_result, pickle.HIGHEST_PROTOCOL)
    pickler.fast = True
    pickler.dump([{n: None} for n in range(dicts)])
    pickled_result.seek(0)
    _scan_result(pickled_result, 100, cpu_time_limit)


@pytest.mark.parametrize(("cpu_time_limit", "seconds"), [(10, 10), (20, 20), (0, 1)])
def test_time_of_inserting_keys_counts_for_all_dicts_together(monkeypatch, cpu_time_limit, seconds):
    # Each read of the clock moves it one second, so inserting the key of each dict takes one.
    monkeypatch.setattr(local_subprocess.time, "thread_time", iter(range(1000)).__next__)
    _scan_dicts_of_one_key(seconds, cpu_time_limit)
    with pytest.raises(_ResultLimitError) as e:
        _scan_dicts_of_one_key(seconds + 1, cpu_time_limit)
    assert str(e.value) == _SLOW_KEYS_ERROR.format(cpu_time_limit)


def test_time_of_inserting_keys_is_not_limited_without_a_cpu_time_limit(monkeypatch):
    # -1 is `resource.RLIM_INFINITY`, no limit on the CPU time of the subprocess.
    monkeypatch.setattr(local_subprocess.time, "thread_time", iter(range(1000)).__next__)
    _scan_dicts_of_one_key(100, -1)


def test_cpu_time_limit_bounds_the_time_of_inserting_keys(monkeypatch):
    monkeypatch.setenv("EXECUTOR_MAX_CPU_TIME_LIMIT", "30")
    limits = []

    def read_result(result_path, memory_limit, cpu_time_limit):
        limits.append(cpu_time_limit)
        return {"success": True, "result": 1}, None

    monkeypatch.setattr(local_subprocess, "_read_result", read_result)
    assert run_in_sandbox_subprocess("def f():\n    return 1\n", {}) == (True, 1)
    assert limits == [30]
