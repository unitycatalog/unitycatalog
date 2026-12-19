import inspect
import json
import logging
import os
import sys
import tempfile
from pathlib import Path

import pytest

from unitycatalog.ai.core.executor.common import (
    EXITED_WITHOUT_RESULT_MESSAGE_TEMPLATE,
    LOCAL_MEMORY_LIMIT_SCOPE,
    SANDBOX_MEMORY_LIMIT_SCOPE,
    TERMINATED_MESSAGE_TEMPLATE,
    UNREADABLE_RESULT_MESSAGE_TEMPLATE,
    no_result_error_message,
)
from unitycatalog.ai.core.executor.local_subprocess import (
    _function_file_source,
    _generate_runner_script,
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


def set_returning_function():
    return {1}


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
    ("function", "error"),
    [
        (corrupt_result_function, "JSONDecodeError: "),
        (non_object_result_function, "expected a JSON object, got int"),
        (deleted_result_function, "FileNotFoundError: "),
    ],
)
def test_unreadable_result_is_reported_as_an_error(function, error):
    src = inspect.getsource(function)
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


def test_unserializable_result_is_reported_as_an_error():
    src = inspect.getsource(set_returning_function)
    succeeded, result = run_in_sandbox_subprocess(src, {})
    assert not succeeded
    assert "TypeError: Object of type set is not JSON serializable" in result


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


def _fail_to_create_the_file(*args, **kwargs):
    raise OSError(28, "No space left on device")


def _fail_to_open_the_file(fd, *args, **kwargs):
    os.close(fd)
    raise OSError(28, "No space left on device")


_real_fdopen = os.fdopen


def _fail_to_write_the_file(*args, **kwargs):
    # A real file object whose descriptor is closed underneath it, so writing the buffered
    # arguments out when the file is flushed and closed fails.
    f = _real_fdopen(*args, **kwargs)
    os.close(f.fileno())
    return f


@pytest.mark.parametrize(
    ("target", "failing", "error"),
    [
        pytest.param(tempfile, ("mkstemp", _fail_to_create_the_file), "[Errno 28]", id="mkstemp"),
        pytest.param(os, ("fdopen", _fail_to_open_the_file), "[Errno 28]", id="fdopen"),
        pytest.param(os, ("fdopen", _fail_to_write_the_file), "[Errno 9]", id="write"),
    ],
)
def test_arguments_that_cannot_be_written_are_reported_as_an_error(
    monkeypatch, tmp_path, target, failing, error
):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    real_mkstemp = tempfile.mkstemp
    name, replacement = failing
    if target is tempfile:
        # Only the arguments file fails; the result file is created before it.
        def mkstemp(*args, **kwargs):
            if kwargs.get("suffix") == ".pkl":
                return replacement(*args, **kwargs)
            return real_mkstemp(*args, **kwargs)

        monkeypatch.setattr(tempfile, "mkstemp", mkstemp)
    else:
        monkeypatch.setattr(os, name, replacement)
    succeeded, result = run_in_sandbox_subprocess(
        inspect.getsource(simple_function), {"x": 1, "y": 2}
    )
    assert not succeeded
    assert result.startswith(f"Failed to write the function arguments to a temporary file: {error}")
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
