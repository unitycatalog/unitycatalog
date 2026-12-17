import ast
import base64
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

# The only classes a result may hold besides the built-in types that pickle writes without a class
# reference: str, bytes, bytearray, int, float, bool, None, list, tuple, dict, set and frozenset.
_RESULT_CLASSES = {
    ("datetime", "date"): datetime.date,
    ("datetime", "datetime"): datetime.datetime,
    ("datetime", "time"): datetime.time,
    ("datetime", "timedelta"): datetime.timedelta,
    ("datetime", "timezone"): datetime.timezone,
    ("decimal", "Decimal"): decimal.Decimal,
}

_BUILTIN_RESULT_TYPES = (
    "str, bytes, bytearray, int, float, bool, None, list, tuple, dict, set and frozenset values"
)

# Opcodes that load a value from the calling process's copyreg extension cache without calling
# `find_class`.
_EXTENSION_OPCODES = {"EXT1", "EXT2", "EXT4"}

# Opcodes that reuse a value already loaded. The runner's fast-mode pickler never writes them, and
# without them a result can't be cyclic or share values, which could make it far larger to traverse
# than to load.
_MEMO_OPCODES = {"DUP", "MEMOIZE", "GET", "BINGET", "LONG_BINGET", "PUT", "BINPUT", "LONG_BINPUT"}

# The longest module or class name an error message repeats from the result.
_MAX_NAME_CHARS_IN_MESSAGE = 100


class _ResultUnpickler(pickle.Unpickler):
    """
    Unpickles the function's return value without running code from the function: the file is
    written by the subprocess, so a class it names could run anything in the calling process.
    """

    def find_class(self, module: str, name: str) -> Any:
        try:
            return _RESULT_CLASSES[(module, name)]
        except KeyError:
            allowed = ", ".join(f"{m}.{n}" for m, n in _RESULT_CLASSES)
            raise pickle.UnpicklingError(
                f"the result references {_shortened(module)}.{_shortened(name)}; a result may "
                f"hold only {_BUILTIN_RESULT_TYPES}, and {allowed} values"
            ) from None


def _shortened(name: str) -> str:
    if len(name) <= _MAX_NAME_CHARS_IN_MESSAGE:
        return name
    return name[: _MAX_NAME_CHARS_IN_MESSAGE - 3] + "..."


def _reject_unchecked_opcodes(pickled_result: bytes) -> None:
    """
    Raises for an opcode that the runner never writes and `_ResultUnpickler` can't check: one that
    loads a copyreg extension without `find_class`, or one that reuses a loaded value.
    """
    try:
        for opcode, _, _ in pickletools.genops(pickled_result):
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
import sys, base64, cloudpickle, io, json, pickle, traceback, asyncio, os, types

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
        # Fast mode writes a value each time it occurs, so a value shared many times is expanded
        # here, under the resource limits, rather than by the caller. It rejects a cyclic value.
        buffer = io.BytesIO()
        pickler = pickle.Pickler(buffer, pickle.HIGHEST_PROTOCOL)
        pickler.fast = True
        pickler.dump(result)
        encoded_result = base64.b64encode(buffer.getvalue())
        output = json.dumps({{"success": True, "result": encoded_result.decode("ascii")}})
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

    Returns the record with the function's return value unpickled by `_ResultUnpickler`, or None
    with the reason it could not be read. Both are None when the runner wrote nothing.
    """
    try:
        with open(result_path, encoding="utf-8") as f:
            output = f.read()
        if not output:
            return None, None
        result_data = json.loads(output)
    except (OSError, ValueError, RecursionError) as e:
        return None, f"{type(e).__name__}: {e}"
    if not isinstance(result_data, dict):
        return None, f"expected a JSON object, got {type(result_data).__name__}"
    if result_data.get("success"):
        encoded_result = result_data.get("result")
        if not isinstance(encoded_result, str):
            return None, f"expected the result as a string, got {type(encoded_result).__name__}"
        try:
            pickled_result = base64.b64decode(encoded_result, validate=True)
            _reject_unchecked_opcodes(pickled_result)
            result = _ResultUnpickler(io.BytesIO(pickled_result)).load()
        except Exception as e:
            return None, f"{type(e).__name__}: {e}"
        return {"success": True, "result": result}, None
    return result_data, None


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
    travels in that message pickled, so it keeps its Python type, such as `datetime.date`,
    `decimal.Decimal` or `bytes`. A value of any other class is reported as an error.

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
        # The parameters go through a file: on the command line, a few tens of KB of arguments
        # exceed the length limit of Windows and Linux.
        params_fd, params_path = tempfile.mkstemp(suffix=".pkl")
        temp_paths.append(params_path)
        with os.fdopen(params_fd, "wb") as f:
            f.write(cloudpickle.dumps(params))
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
