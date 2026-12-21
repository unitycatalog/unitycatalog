import ast
import datetime
import decimal
import io
import json
import logging
import os
import pickle
import pickletools
import subprocess
import sys
import tempfile
from typing import Any, BinaryIO, Iterator

import cloudpickle

from unitycatalog.ai.core.envs.executor_env_vars import (
    EXECUTOR_MAX_CPU_TIME_LIMIT,
    EXECUTOR_MAX_MEMORY_LIMIT,
    EXECUTOR_TIMEOUT,
)
from unitycatalog.ai.core.executor.common import (
    LOCAL_MEMORY_LIMIT_SCOPE,
    MB_CONVERSION,
    NO_OUTPUT_MESSAGE,
    TIMEOUT_ERROR_MESSAGE,
    no_result_error_message,
)
from unitycatalog.ai.core.utils.code_layout import dedent_code
from unitycatalog.ai.core.utils.type_utils import raise_json_key_collision

_logger = logging.getLogger(__name__)

_MAX_STDERR_CHARS_IN_MESSAGE = 4096

# The only classes `_ResultUnpickler` loads. Built-in values such as str, int, list and dict need
# no class lookup. datetime.time and datetime.timezone values load, to be named in the error that
# `_raise_value_without_json_form` raises for them, and a timezone is the tzinfo of a datetime.
_RESULT_CLASSES = {
    ("datetime", "date"): datetime.date,
    ("datetime", "datetime"): datetime.datetime,
    ("datetime", "time"): datetime.time,
    ("datetime", "timedelta"): datetime.timedelta,
    ("datetime", "timezone"): datetime.timezone,
    ("decimal", "Decimal"): decimal.Decimal,
}

# The types a result may hold: those that `FunctionExecutionResult.to_json()` can send.
_RESULT_SCALAR_TYPES = {
    str,
    bytes,
    bytearray,
    int,
    float,
    bool,
    type(None),
    datetime.date,
    datetime.datetime,
    datetime.timedelta,
    decimal.Decimal,
}

_RESULT_TYPES_TEXT = (
    "str, bytes, bytearray, int, float, bool, None, datetime.date, datetime.datetime, "
    "datetime.timedelta and decimal.Decimal values, and lists, tuples and dicts of them, with "
    "dict keys of these types"
)

# Opcodes that load a value from the calling process's copyreg extension cache without calling
# `find_class`.
_EXTENSION_OPCODES = {"EXT1", "EXT2", "EXT4"}

# Opcodes that reuse a value already loaded. The runner's fast-mode pickler never writes them, and
# without them a result can't be cyclic or share values, which could make it far larger to traverse
# than to load.
_MEMO_OPCODES = {"DUP", "MEMOIZE", "GET", "BINGET", "LONG_BINGET", "PUT", "BINPUT", "LONG_BINPUT"}

# The deepest nesting of lists, tuples and dicts a result may have. `convert_to_json_value` and
# `json.dumps` recurse once or more per level, so `to_json()` must still have stack to spare when
# it is called from deep inside an agent framework. This stays far below the recursion limit.
_MAX_RESULT_DEPTH = 100

# The longest module or class name an error message repeats from the result.
_MAX_NAME_CHARS_IN_MESSAGE = 100

# Opcodes that build a list, tuple, dict, set or frozenset. The empty tuple is shared, so building
# it takes no memory.
_CONTAINER_OPCODES = {
    "EMPTY_LIST",
    "EMPTY_DICT",
    "EMPTY_SET",
    "LIST",
    "DICT",
    "TUPLE",
    "TUPLE1",
    "TUPLE2",
    "TUPLE3",
    "FROZENSET",
}

# The fewest bytes a list, tuple or dict takes in CPython, with its garbage collector header. The
# result file holds one in a single byte, so the number of them, not the size of the file, bounds
# the memory that loading them takes.
_MIN_CONTAINER_BYTES = 64


class _ResultLimitError(Exception):
    """Raised for a result that the calling process does not load, with the error to report."""


def _result_too_large_message(memory_limit: int) -> str:
    return (
        f"The function's result is larger than EXECUTOR_MAX_MEMORY_LIMIT ({memory_limit} MB) "
        "when written to the result file; return a smaller value or raise "
        "EXECUTOR_MAX_MEMORY_LIMIT"
    )


class _ResultUnpickler(pickle.Unpickler):
    """
    Unpickles the function's return value without running code from the function: the file is
    written by the subprocess, so a class it names could run anything in the calling process.
    """

    def find_class(self, module: str, name: str) -> Any:
        try:
            return _RESULT_CLASSES[(module, name)]
        except KeyError:
            raise pickle.UnpicklingError(
                f"the result references {_shortened(module)}.{_shortened(name)}; a result may "
                f"hold only {_RESULT_TYPES_TEXT}"
            ) from None


def _shortened(name: str) -> str:
    if len(name) <= _MAX_NAME_CHARS_IN_MESSAGE:
        return name
    return name[: _MAX_NAME_CHARS_IN_MESSAGE - 3] + "..."


def _reject_unchecked_opcodes(pickled_result: BinaryIO, memory_limit: int) -> None:
    """
    Raises for an opcode that the runner never writes and `_ResultUnpickler` can't check: one that
    loads a copyreg extension without `find_class`, or one that reuses a loaded value.

    Raises `_ResultLimitError` for a result with more lists, tuples, dicts and sets than a function
    could hold under `memory_limit` MB, since fast mode writes a value shared many times as many
    values, each of which the calling process would build.
    """
    max_containers = memory_limit * MB_CONVERSION // _MIN_CONTAINER_BYTES
    containers = 0
    try:
        for opcode, _, _ in pickletools.genops(pickled_result):
            if opcode.name in _CONTAINER_OPCODES:
                containers += 1
                if containers > max_containers:
                    raise _ResultLimitError(
                        f"The function's result holds more than {max_containers} lists, tuples "
                        f"and dicts, which is as many as EXECUTOR_MAX_MEMORY_LIMIT "
                        f"({memory_limit} MB) allows; return a smaller value or raise "
                        "EXECUTOR_MAX_MEMORY_LIMIT"
                    )
            if opcode.name in _EXTENSION_OPCODES:
                raise pickle.UnpicklingError(
                    f"the result uses the {opcode.name} opcode, which loads a copyreg extension"
                )
            if opcode.name in _MEMO_OPCODES:
                raise pickle.UnpicklingError(
                    f"the result uses the {opcode.name} opcode, which reuses a loaded value"
                )
    except ValueError as e:
        raise pickle.UnpicklingError(str(e)) from None


def _raise_value_without_json_form(result: Any) -> None:
    """
    Raises for a value that `FunctionExecutionResult.to_json()` can't send, such as a set, a
    `datetime.time`, a dict with a tuple key or a dict with keys `1` and `"1"`, an int with more
    digits than `sys.get_int_max_str_digits()` allows, or a result nested deeper than
    `_MAX_RESULT_DEPTH`, so that the caller gets an error instead of a result that fails later.
    The result holds no cycles or shared values, since `_reject_unchecked_opcodes` rejects the
    opcodes that build them.

    This walk decides what `convert_to_json_value` and `json.dumps` will accept: a change to what
    either sends needs the same change here.
    """
    # A stack of iterators instead of recursion, so a deeply nested result can't raise
    # RecursionError here, and the stack grows with the nesting, not with a container's width.
    pending: list[tuple[Iterator[Any], int]] = []
    _visit_result_value(result, 0, pending)
    while pending:
        items, depth = pending[-1]
        item = next(items, _NO_MORE_ITEMS)
        if item is _NO_MORE_ITEMS:
            pending.pop()
        else:
            _visit_result_value(item, depth, pending)


_NO_MORE_ITEMS = object()


def _visit_result_value(value: Any, depth: int, pending: list[tuple[Iterator[Any], int]]) -> None:
    """Checks a value at `depth` and pushes the items of a list, tuple or dict onto `pending`."""
    value_type = type(value)
    if value_type is list or value_type is tuple or value_type is dict:
        if depth == _MAX_RESULT_DEPTH:
            raise ValueError(
                f"the result is nested more than {_MAX_RESULT_DEPTH} lists, tuples or dicts deep"
            )
        if value_type is dict:
            for key in value:
                _raise_scalar_without_json_form(key, "dict key")
            raise_json_key_collision(value)
            value = value.values()
        pending.append((iter(value), depth + 1))
    else:
        _raise_scalar_without_json_form(value, "value")


def _raise_scalar_without_json_form(value: Any, kind: str) -> None:
    value_type = type(value)
    if value_type not in _RESULT_SCALAR_TYPES:
        raise TypeError(
            f"the result holds a {kind} of type {value_type.__name__}; "
            f"a result may hold only {_RESULT_TYPES_TEXT}"
        )
    if value_type is int:
        try:
            str(value)
        except ValueError as e:
            raise ValueError(f"the result holds an int that JSON can't hold: {e}") from None


def _extract_function_name(function_source: str) -> str:
    """
    Extracts the name of the first function defined in the provided source code
    using the ast module.
    """
    try:
        module_ast = ast.parse(function_source)
    except SyntaxError as e:
        raise ValueError("Invalid Python source code") from e

    for node in module_ast.body:
        if isinstance(node, ast.FunctionDef):
            return node.name
    raise ValueError("No function definition found in the provided source code.")


def _generate_runner_script(
    function_source: str, cpu_time_limit: int, memory_limit: int, function_path: str
) -> str:
    """
    Generates a Python runner script that sets resource limits and runs the function from the file
    at `function_path`, which holds the source written by `_function_file_source`.
    """
    function_source = dedent_code(function_source)
    function_name = _extract_function_name(function_source)
    script = f"""
import sys, cloudpickle, json, pickle, traceback, asyncio, os, types

try:
    import resource
except ImportError:
    resource = None

# The function runs as the `__main__` module of its own file. Its names can't replace the runner's,
# pickle and spawned workers find its functions and classes there, and inspect reads their source.
FUNCTION_FILE = {function_path!r}
function_module = types.ModuleType("__main__")
function_module.__file__ = FUNCTION_FILE
sys.modules["__main__"] = function_module
with open(FUNCTION_FILE, encoding="utf-8") as f:
    exec(compile(f.read(), FUNCTION_FILE, "exec"), function_module.__dict__)

def limit_resources():
    if resource is None:
        return
    try:
        resource.setrlimit(resource.RLIMIT_CPU, ({cpu_time_limit}, {cpu_time_limit}))
    except Exception as e:
        sys.stderr.write("Warning: unable to set RLIMIT_CPU: " + str(e) + "\\n")
    try:
        mem_bytes = {memory_limit} * {MB_CONVERSION}
        resource.setrlimit(resource.RLIMIT_AS, (mem_bytes, mem_bytes))
    except Exception as e:
        sys.stderr.write("Warning: unable to set RLIMIT_AS: " + str(e) + "\\n")

def write_error(result_path, error=None):
    # Called in an except block: unless given an error, the record holds the traceback of the
    # exception being handled.
    output = json.dumps({{"success": False, "error": error or traceback.format_exc()}})
    with open(result_path, "w", encoding="utf-8") as f:
        f.write(output)

class ResultTooLarge(Exception):
    pass

class LimitedFile:
    # Stops the result file at the size the calling process reads: fast mode writes a shared
    # value each time it occurs, so a value that is small in memory can pickle to far more.
    def __init__(self, f, max_bytes):
        self.f = f
        self.remaining = max_bytes

    def write(self, data):
        self.remaining -= memoryview(data).nbytes
        if self.remaining < 0:
            raise ResultTooLarge()
        return self.f.write(data)

def main():
    limit_resources()
    result_path = sys.argv[2]
    try:
        with open(sys.argv[1], "rb") as f:
            params = cloudpickle.loads(f.read())
        result = getattr(function_module, {function_name!r})(**params)
        if asyncio.iscoroutine(result):
            result = asyncio.run(result)
        if result is None:
            result = "{NO_OUTPUT_MESSAGE}"
    except Exception:
        write_error(result_path)
        return
    try:
        # The record is a JSON line, then the pickled value. The pickler writes to the file as it
        # goes, so under the memory limit the value is not held a second time as pickled bytes.
        # Fast mode writes a value each time it occurs, so a value shared many times is expanded
        # here, under the resource limits, rather than by the caller. It rejects a cyclic value.
        # The file stops at the size that the caller reads.
        with open(result_path, "wb") as f:
            limited_file = LimitedFile(f, {memory_limit} * {MB_CONVERSION})
            limited_file.write(b'{{"success": true}}\\n')
            pickler = pickle.Pickler(limited_file, pickle.HIGHEST_PROTOCOL)
            pickler.fast = True
            pickler.dump(result)
    except ResultTooLarge:
        write_error(result_path, {_result_too_large_message(memory_limit)!r})
    except Exception:
        write_error(result_path)

if __name__ == "__main__":
    main()
"""
    return script


def _read_result(result_path: str, memory_limit: int) -> tuple[dict[str, Any] | None, str | None]:
    """
    Reads the record that the runner script wrote to the result file.

    The record is a line of JSON. After `{"success": true}`, the file holds the function's return
    value pickled, which this unpickles with `_ResultUnpickler`.

    Returns the record with the return value as "result", or None with the reason it could not be
    read. Both are None when the runner wrote nothing. A return value that
    `FunctionExecutionResult.to_json()` can't send is returned as an error record.

    The file is read once, up to `memory_limit` MB: the calling process scans and loads that copy,
    so the function can't change the bytes between the scan and the load. The limit bounds the
    size of the file, and the scan bounds the number of lists, tuples and dicts it builds. Other
    values can take about ten times the bytes that write them: a 2-character string is written in
    4 bytes and takes 43. The unpickler and the freeing of lists, tuples and dicts don't recurse,
    so `_raise_value_without_json_form` checks the depth after the load. Hashing a tuple does
    recurse, so a result file that the function writes itself, with a dict key or set item of
    tuples nested about 100000 deep, can crash the calling process. That is not checked: the
    function runs as the same user, so it could also end the calling process directly.
    """
    max_bytes = memory_limit * MB_CONVERSION
    try:
        with open(result_path, "rb") as result_file:
            size = os.fstat(result_file.fileno()).st_size
            # Read no more than the file held, so a small result doesn't allocate `max_bytes`. A
            # file that grew since is read past `size` and checked against the limit below.
            contents = b"" if size > max_bytes else result_file.read(size + 1)
            if size < len(contents) <= max_bytes:
                contents += result_file.read(max_bytes + 1 - len(contents))
        if size > max_bytes or len(contents) > max_bytes:
            return {"success": False, "error": _result_too_large_message(memory_limit)}, None
        with io.BytesIO(contents) as f:
            header = f.readline()
            if not header:
                return None, None
            result_data = json.loads(header)
            if not isinstance(result_data, dict):
                return None, f"expected a JSON object, got {type(result_data).__name__}"
            if not result_data.get("success"):
                return result_data, None
            pickled_start = f.tell()
            _reject_unchecked_opcodes(f, memory_limit)
            f.seek(pickled_start)
            result = _ResultUnpickler(f).load()
    except _ResultLimitError as e:
        return {"success": False, "error": str(e)}, None
    except Exception as e:
        return None, f"{type(e).__name__}: {e}"
    try:
        _raise_value_without_json_form(result)
    except (TypeError, ValueError) as e:
        return {
            "success": False,
            "error": f"The function's result can't be sent as JSON: {e}",
        }, None
    return {"success": True, "result": result}, None


def _stderr_tail(stderr: str) -> str:
    if not stderr:
        return ""
    return (
        "Standard error output of the process "
        f"(at most the last {_MAX_STDERR_CHARS_IN_MESSAGE} characters):\n"
        f"{stderr[-_MAX_STDERR_CHARS_IN_MESSAGE:]}"
    )


_FUNCTION_FILE_IMPORTS = """\
import sys, base64, cloudpickle, json, traceback, asyncio, os
try:
    import resource
except ImportError:
    resource = None
"""


def _function_file_source(function_source: str) -> str:
    """
    Returns the source of the file that holds the function: the modules it may use without an
    import, then the function's source.
    """
    return _FUNCTION_FILE_IMPORTS + dedent_code(function_source)


def _write_temp_script(text: str, temp_paths: list[str]) -> str:
    """
    Writes `text` to a temporary `.py` file, adds it to `temp_paths` for removal, and returns its path.
    The file is closed before the subprocess reads it: the tempfile context manager holds a lock on
    the file, which prevents the subprocess from reading it.
    """
    with tempfile.NamedTemporaryFile("w", delete=False, suffix=".py", encoding="utf-8") as f:
        temp_paths.append(f.name)
        f.write(text)
    return f.name


def run_in_sandbox_subprocess(function_source: str, params: dict[str, Any]) -> tuple[bool, Any]:
    """
    Executes a Python source in a sandboxed subprocess.

    The parameters are serialized via cloudpickle to a temporary file that a temporary runner
    script reads; the runner applies resource limits and executes the function.
    The runner writes a JSON message indicating success or error to a temporary result file,
    so output that the function writes to stdout does not change the result. The return value
    follows that message pickled, so it keeps its Python type, such as `datetime.date`,
    `decimal.Decimal` or `bytes`. A value that `FunctionExecutionResult.to_json()` can't send,
    such as a set or a value of another class, is reported as an error.

    Args:
        function_source: The source code of the function to execute.
        params: The parameters to pass to the function.

    Returns:
        (success, result): If success is True, result is the function's return value (or a default message if None).
        Otherwise, result contains the error message.
    """
    timeout = EXECUTOR_TIMEOUT.get()

    cpu_time_limit = EXECUTOR_MAX_CPU_TIME_LIMIT.get()
    memory_limit = EXECUTOR_MAX_MEMORY_LIMIT.get()

    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(sys.path)

    result_fd, result_path = tempfile.mkstemp(suffix=".json")
    os.close(result_fd)
    temp_paths = [result_path]
    try:
        # The parameters go through a file, not the command line: Windows limits the whole
        # command line to 32767 characters and Linux limits one argument to 128 KiB, and other
        # local processes can read the command line in the process list. They are pickled before
        # the file is created, so a pickling error is not reported as a write failure.
        payload = cloudpickle.dumps(params)
        try:
            with tempfile.NamedTemporaryFile("wb", delete=False, suffix=".pkl") as f:
                params_path = f.name
                temp_paths.append(params_path)
                f.write(payload)
        except OSError as e:
            return False, f"Failed to write the function arguments to a temporary file: {e}"
        # The runner reads the arguments from the file, so don't keep a copy alive while it runs.
        del payload
        function_path = _write_temp_script(_function_file_source(function_source), temp_paths)
        script_path = _write_temp_script(
            _generate_runner_script(
                function_source=function_source,
                cpu_time_limit=cpu_time_limit,
                memory_limit=memory_limit,
                function_path=function_path,
            ),
            temp_paths,
        )
        proc = subprocess.run(
            [sys.executable, script_path, params_path, result_path],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=timeout,
            env=env,
        )
        result_data, read_error = _read_result(result_path, memory_limit)
    except subprocess.TimeoutExpired:
        return False, TIMEOUT_ERROR_MESSAGE
    finally:
        for path in temp_paths:
            try:
                os.remove(path)
            except Exception as e:
                _logger.warning("Failed to remove temporary file %s: %s", path, e)

    # NB: This is helpful for debugging
    if proc.stdout:
        _logger.debug("Subprocess stdout: %s", proc.stdout)
    if proc.stderr:
        _logger.error("Subprocess stderr: %s", proc.stderr)

    if result_data is not None:
        if result_data.get("success"):
            return True, result_data.get("result")
        return False, result_data.get("error")
    return False, no_result_error_message(
        proc.returncode, read_error, LOCAL_MEMORY_LIMIT_SCOPE, _stderr_tail(proc.stderr)
    )
