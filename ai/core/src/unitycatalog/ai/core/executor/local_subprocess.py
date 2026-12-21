import ast
import base64
import datetime
import decimal
import json
import logging
import os
import subprocess
import sys
import tempfile
import zoneinfo
from typing import Any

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

_logger = logging.getLogger(__name__)

_MAX_STDERR_CHARS_IN_MESSAGE = 4096

# Marks a Decimal in the result file, which the runner writes as JSON.
_DECIMAL_KEY = "__unitycatalog_decimal__"

# Marks a date, datetime, timedelta, bytes, or a dict that looks like such a mark, in the result
# file. The value is {"type": ..., "value": ...}; see `_RESULT_ENCODER_SOURCE`.
_VALUE_KEY = "__unitycatalog_value__"

# Runs in the runner. A dict whose only key is `_VALUE_KEY` is written as its item pairs, so a
# function's own dict can never be read back as a mark.
_RESULT_ENCODER_SOURCE = (
    "_VALUE_KEY = "
    + repr(_VALUE_KEY)
    + """

def _tag(type_, value):
    return {_VALUE_KEY: {"type": type_, "value": value}}

def _encode_tzinfo(tz):
    if tz is None:
        return None
    if isinstance(tz, datetime.timezone):
        offset = tz.utcoffset(None)
        name = None if tz.tzname(None) == datetime.timezone(offset).tzname(None) else tz.tzname(None)
        return {"kind": "offset", "seconds": offset.days * 86400 + offset.seconds,
                "microseconds": offset.microseconds, "name": name}
    if isinstance(tz, zoneinfo.ZoneInfo) and tz.key is not None and _is_keyed_zone(tz):
        return {"kind": "zone", "key": tz.key}
    raise TypeError(f"Cannot return a datetime with time zone {tz!r}; only datetime.timezone and "
                    "ZoneInfo(key) are supported")

def _is_keyed_zone(tz):
    # A zone built by from_file or no_cache can share a key with different rules.
    try:
        return zoneinfo.ZoneInfo(tz.key) is tz
    except zoneinfo.ZoneInfoNotFoundError:
        return False

def _prepare_scalar(value):
    if isinstance(value, datetime.datetime):
        wall_clock = value.replace(tzinfo=None, fold=0).isoformat()
        return _tag("datetime", {"iso": wall_clock, "fold": value.fold,
                                 "tz": _encode_tzinfo(value.tzinfo)})
    if isinstance(value, datetime.date):
        return _tag("date", value.isoformat())
    if isinstance(value, datetime.timedelta):
        return _tag("timedelta", [value.days, value.seconds, value.microseconds])
    if isinstance(value, bytes):
        return _tag("bytes", base64.b64encode(value).decode("ascii"))
    return value

def _finish(container, out, changed):
    # An unchanged container is passed through as is, so a plain result costs no extra copy.
    if isinstance(container, dict):
        if len(container) == 1 and _VALUE_KEY in container:
            return _tag("dict", [[k, v] for k, v in out.items()])
        return out if changed else container
    return out if changed or not isinstance(container, list) else container

def prepare_result(value):
    # Walks containers with an explicit stack: recursion would lower the nesting depth a result can have.
    if not isinstance(value, (dict, list, tuple)):
        return _prepare_scalar(value)
    active = {id(value)}
    # Each frame is [container, children iterator, prepared copy, whether a child changed].
    stack = [[value, iter(value.items() if isinstance(value, dict) else value),
              {} if isinstance(value, dict) else [], False]]
    keys = []
    while True:
        frame = stack[-1]
        container, children, out = frame[0], frame[1], frame[2]
        is_dict = isinstance(container, dict)
        for item in children:
            key, child = item if is_dict else (None, item)
            if isinstance(child, (dict, list, tuple)):
                if id(child) in active:
                    raise ValueError("Circular reference detected in the function result")
                active.add(id(child))
                stack.append([child, iter(child.items() if isinstance(child, dict) else child),
                              {} if isinstance(child, dict) else [], False])
                keys.append(key)
                break
            prepared = _prepare_scalar(child)
            frame[3] = frame[3] or prepared is not child
            if is_dict:
                out[key] = prepared
            else:
                out.append(prepared)
        else:
            stack.pop()
            active.discard(id(container))
            result = _finish(container, out, frame[3])
            if not stack:
                return result
            parent = stack[-1]
            parent[3] = parent[3] or result is not container
            if isinstance(parent[0], dict):
                parent[2][keys.pop()] = result
            else:
                keys.pop()
                parent[2].append(result)
"""
)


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
import sys, base64, cloudpickle, datetime, decimal, json, traceback, asyncio, os, types, zoneinfo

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

def encode_decimal(value):
    # JSON has no exact decimal type; the parent restores the text as a Decimal.
    if isinstance(value, decimal.Decimal):
        return {{{_DECIMAL_KEY!r}: str(value)}}
    raise TypeError(f"Object of type {{type(value).__name__}} is not JSON serializable")

{_RESULT_ENCODER_SOURCE}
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
        output = json.dumps({{"success": True, "result": prepare_result(result)}}, default=encode_decimal)
    except Exception:
        output = json.dumps({{"success": False, "error": traceback.format_exc()}})
    with open(result_path, "w", encoding="utf-8") as f:
        f.write(output)

if __name__ == "__main__":
    main()
"""
    return script


def _read_result(result_path: str) -> tuple[dict[str, Any] | None, str | None]:
    """
    Reads the record that the runner script wrote to the result file.

    Returns the record, or None with the reason it could not be read. Both are None
    when the runner wrote nothing.
    """
    try:
        with open(result_path, encoding="utf-8") as f:
            output = f.read()
        if not output:
            return None, None
        result_data = json.loads(output, object_hook=_decode_result_object)
    except (OSError, ValueError, RecursionError) as e:
        return None, f"{type(e).__name__}: {e}"
    if not isinstance(result_data, dict):
        return None, f"expected a JSON object, got {type(result_data).__name__}"
    return result_data, None


def _decode_tzinfo(tz: Any) -> datetime.tzinfo | None:
    if tz is None:
        return None
    if tz.get("kind") == "offset":
        offset = datetime.timedelta(seconds=tz["seconds"], microseconds=tz["microseconds"])
        return (
            datetime.timezone(offset)
            if tz["name"] is None
            else datetime.timezone(offset, tz["name"])
        )
    return zoneinfo.ZoneInfo(tz["key"])


def _decode_value(type_: str, value: Any) -> Any:
    """Rebuilds the value of a mark, or raises ValueError, TypeError, KeyError or AttributeError."""
    if type_ == "date" and isinstance(value, str):
        return datetime.date.fromisoformat(value)
    if type_ == "datetime":
        wall_clock = datetime.datetime.fromisoformat(value["iso"])
        # Python 3.11+ parses more than isoformat() writes (e.g. a 9-digit fraction is truncated).
        if wall_clock.isoformat() != value["iso"]:
            raise ValueError(f"Non-canonical datetime {value['iso']!r}")
        return wall_clock.replace(tzinfo=_decode_tzinfo(value["tz"]), fold=value["fold"])
    if type_ == "timedelta":
        days, seconds, microseconds = value
        return datetime.timedelta(days=days, seconds=seconds, microseconds=microseconds)
    if type_ == "bytes" and isinstance(value, str):
        return base64.b64decode(value.encode("ascii"), validate=True)
    if type_ == "dict" and isinstance(value, list):
        return {key: item for key, item in value}
    raise ValueError(type_)


def _decode_result_object(obj: dict[str, Any]) -> Any:
    mark = obj.get(_VALUE_KEY)
    if obj.keys() != {_VALUE_KEY} or not isinstance(mark, dict) or mark.keys() != {"type", "value"}:
        return _decode_decimal(obj)
    try:
        return _decode_value(mark["type"], mark["value"])
    except zoneinfo.ZoneInfoNotFoundError as e:
        raise ValueError(f"Time zone {mark['value']['tz']['key']!r} is not available here") from e
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError) as e:
        # The runner wrote every mark in the file, and it escapes a function's own dict that looks
        # like one, so a mark that does not decode is an error, not a result.
        raise ValueError(f"Malformed result value tag: {e}") from e


def _decode_decimal(obj: dict[str, Any]) -> Any:
    # A function can return a dict that only looks like an encoded Decimal; leave it as is.
    value = obj.get(_DECIMAL_KEY)
    if obj.keys() != {_DECIMAL_KEY} or not isinstance(value, str):
        return obj
    with decimal.localcontext() as context:
        # Without this trap, Decimal() returns NaN for text it cannot parse.
        context.traps[decimal.InvalidOperation] = True
        try:
            return decimal.Decimal(value)
        except decimal.InvalidOperation:
            return obj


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
    so output that the function writes to stdout does not change the result.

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
        result_data, read_error = _read_result(result_path)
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
