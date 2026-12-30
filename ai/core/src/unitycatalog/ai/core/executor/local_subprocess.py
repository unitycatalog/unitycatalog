import array
import ast
import datetime
import decimal
import io
import json
import locale
import logging
import math
import os
import pickle
import pickletools
import signal
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, BinaryIO, Iterator, Optional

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

# Opcodes that push a str.
_STRING_OPCODES = {"SHORT_BINUNICODE", "BINUNICODE", "BINUNICODE8"}

# The only opcodes `_scan_result` allows: those that the runner's protocol 5 fast-mode pickler
# writes for the values a result may hold. The scan follows what each of them does to the
# unpickler's stack. Others, such as BUILD and OBJ, change the stack in ways that the opcode
# descriptions in `pickletools` do not match, so a result that uses them is refused.
_ALLOWED_OPCODES = {
    "PROTO",
    "FRAME",
    "STOP",
    "MARK",
    "NONE",
    "NEWTRUE",
    "NEWFALSE",
    "BININT",
    "BININT1",
    "BININT2",
    "LONG1",
    "LONG4",
    "BINFLOAT",
    "SHORT_BINUNICODE",
    "BINUNICODE",
    "BINUNICODE8",
    "SHORT_BINBYTES",
    "BINBYTES",
    "BINBYTES8",
    "BYTEARRAY8",
    "STACK_GLOBAL",
    "REDUCE",
    "EMPTY_TUPLE",
    "TUPLE1",
    "TUPLE2",
    "TUPLE3",
    "TUPLE",
    "EMPTY_LIST",
    "APPEND",
    "APPENDS",
    "EMPTY_DICT",
    "SETITEM",
    "SETITEMS",
    "EMPTY_SET",
    "ADDITEMS",
    "FROZENSET",
}

# The deepest nesting of lists, tuples and dicts a result may have. `convert_to_json_value` and
# `json.dumps` recurse once or more per level, so `to_json()` must still have stack to spare when
# it is called from deep inside an agent framework. This stays far below the recursion limit.
# Hashing a tuple recurses without that limit, so `_scan_result` checks the depth before a dict
# key or set item is hashed during the load.
_MAX_RESULT_DEPTH = 100

_RESULT_TOO_DEEP_MESSAGE = (
    f"the result is nested more than {_MAX_RESULT_DEPTH} lists, tuples or dicts deep"
)

# The line that starts a result file holding a pickled return value. Any other file holds only an
# error record: `{"success": false, "error": "<text>"}`.
_SUCCESS_HEADER = b'{"success": true}\n'

# The most characters of an error that the runner writes, and the largest error record the
# calling process parses. JSON writes a character in at most 12 bytes, so the record fits.
_MAX_ERROR_CHARS = 80_000
_MAX_ERROR_RECORD_BYTES = 1024 * 1024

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

# Opcodes that add the items above the topmost value to that list, dict or set.
_IN_PLACE_OPCODES = {"APPEND", "APPENDS", "SETITEM", "SETITEMS", "ADDITEMS"}

# The fewest bytes a list, tuple or dict takes in CPython, with its garbage collector header, and
# the bytes that each item in one takes, a pointer. The result file holds a list in a single byte
# and an item such as None in another, so the number of them, not the size of the file, bounds
# the memory that loading them takes. A value or mark on the unpickler's stack also takes a
# pointer until it is added to a list, tuple, dict or set.
_MIN_CONTAINER_BYTES = 64
_MIN_ITEM_BYTES = 8


# The number of keys inserted between two checks of the CPU time that inserting the keys of all
# dicts of a result takes, for a dict without a Decimal key. A key is compared with the keys that
# share its hash and passes the slots that other keys took, so the function, which can write the
# result file itself, can choose keys that each take time in proportion to the number of keys
# before them. Loading those would hang the calling process. Millions of other keys take a second
# or two.
_KEYS_PER_CHECK = 16

# The most bits of an int key in a dict that also has a Decimal key. Python converts the int to a
# Decimal to compare the two, which takes time that grows with the square of its size: about 16
# microseconds for 4096 bits, but 12 seconds for 256 KB, in a single step that can't be stopped.
_MAX_INT_BITS_NEXT_TO_DECIMAL = 4096

_LONG_INT_AND_DECIMAL_KEYS_MESSAGE = (
    f"the result holds an int key of more than {_MAX_INT_BITS_NEXT_TO_DECIMAL} bits and a "
    "Decimal key in one dict"
)

# The values that opcodes without an argument push, and the opcodes that push their argument.
_SCALAR_VALUES = {"NONE": None, "NEWTRUE": True, "NEWFALSE": False}
_NUMBER_OPCODES = {"BININT", "BININT1", "BININT2", "LONG1", "LONG4", "BINFLOAT"}
_BYTES_OPCODES = {"SHORT_BINBYTES", "BINBYTES", "BINBYTES8"}


class _Container:
    """
    A list, tuple, dict or set on the scan's stack. The scan does not build it, except for the
    keys of a dict.
    """

    __slots__ = ("type_name", "keys", "has_decimal_key", "has_long_int_key")

    def __init__(self, type_name: str):
        self.type_name = type_name
        # For a dict: its keys, until it is added to another list, tuple or dict.
        self.keys: dict[Any, None] | None = None
        self.has_decimal_key = False
        self.has_long_int_key = False


class _ResultLimitError(Exception):
    """Raised for a result that the calling process does not load, with the error to report."""


def _json_form_error(value_type_name: str, kind: str) -> _ResultLimitError:
    return _ResultLimitError(
        f"The function's result can't be sent as JSON: the result holds a {kind} of type "
        f"{value_type_name}; a result may hold only {_RESULT_TYPES_TEXT}"
    )


def _result_too_large_message(memory_limit: int) -> str:
    return (
        f"The function's result is larger than EXECUTOR_MAX_MEMORY_LIMIT ({memory_limit} MB) "
        "when written to the result file; return a smaller value or raise "
        "EXECUTOR_MAX_MEMORY_LIMIT"
    )


def _slow_keys_message(cpu_time_limit: int) -> str:
    return (
        "The function's result can't be loaded: inserting the keys of its dicts takes more CPU "
        f"time than EXECUTOR_MAX_CPU_TIME_LIMIT ({cpu_time_limit} seconds) allows; return a "
        "smaller value or raise EXECUTOR_MAX_CPU_TIME_LIMIT"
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
            raise _class_not_allowed_error(module, name) from None


def _class_not_allowed_error(module: str, name: str) -> pickle.UnpicklingError:
    return pickle.UnpicklingError(
        f"the result references {_shortened(module)}.{_shortened(name)}; a result may hold only "
        f"{_RESULT_TYPES_TEXT}"
    )


def _shortened(name: str) -> str:
    if len(name) <= _MAX_NAME_CHARS_IN_MESSAGE:
        return name
    return name[: _MAX_NAME_CHARS_IN_MESSAGE - 3] + "..."


def _scan_result(
    pickled_result: BinaryIO,
    memory_limit: int,
    cpu_time_limit: int = EXECUTOR_MAX_CPU_TIME_LIMIT.default_value,
) -> None:
    """
    Raises `pickle.UnpicklingError` for a class that `_ResultUnpickler` doesn't load, and for an
    opcode that the runner never writes: one that loads a copyreg extension without
    `find_class`, one that reuses a loaded value, or any other opcode not in `_ALLOWED_OPCODES`.
    The runner writes the module and the name of a class just before STACK_GLOBAL, so a class it
    can't load is named before the opcodes that build the value from it are refused.

    Raises `_ResultLimitError` for a result whose lists, tuples, dicts and sets, the items in
    them and the values and marks on the unpickler's stack take more than `memory_limit` MB to
    build, since fast mode writes a value shared many times as many values, each of which the
    calling process would build. Also raises it for a result of more than one opcode for each
    `_MIN_ITEM_BYTES` of the limit, so the scan takes a bounded number of steps, and for a
    result nested more than `_MAX_RESULT_DEPTH` deep, before the load hashes a deeply nested
    tuple as a dict key or set item, which recurses without a limit.

    Raises `_ResultLimitError` for keys that the load can't insert in bounded time, outside the
    execution timeout: it inserts the keys of each dict into a dict of its own, in the order that
    the load does, and stops when that has taken `cpu_time_limit` seconds of CPU time in all, the
    limit that the function had to build the same dicts. It refuses a
    long int key next to a Decimal key before it compares them, since that one comparison can take
    minutes. It also refuses a set or frozenset, and a list, tuple or dict as a dict key, none of
    which can be sent as JSON.

    It follows the unpickler's stack, holding each value: a scalar or a tuple of them, which it
    builds the way the load does to hash a dict key, or a `_Container`. It keeps the nesting depth
    only of the values that are lists, tuples, dicts or sets other than the empty tuple, in arrays
    next to the stack; any other value has depth 0, or 1 for the empty tuple. So for a value or a
    mark on the stack the scan keeps a pointer, as the load does and as it counts, plus no more
    than the `_MIN_CONTAINER_BYTES` it counts for a list, tuple, dict or set. The memory of the
    dicts that hold the keys counts too, until the scan drops them, when their dict is added to
    another value. It raises `pickle.UnpicklingError` for a value it fails to build, so the load
    never reads opcodes that the scan did not check.
    """
    max_bytes = memory_limit * MB_CONVERSION
    max_opcodes = max_bytes // _MIN_ITEM_BYTES
    used_bytes = 0
    # The memory of the dicts in `_Container.keys`, and the CPU time spent on filling them.
    key_bytes = 0
    key_seconds = 0.0
    # The same values as for RLIMIT_CPU in the subprocess: -1 is no limit, and 0 acts as 1.
    max_key_seconds = math.inf if cpu_time_limit < 0 else max(cpu_time_limit, 1)
    values: list[Any] = []
    # The positions in `values` of the values with a depth of their own, in increasing order, and
    # those depths.
    nested_at = array.array("q")
    nested_depths = bytearray()
    marks = array.array("q")
    # The strings written by the opcodes just before this one, for STACK_GLOBAL.
    strings: list[str] = []

    def push(depth: int, value: Any) -> None:
        if depth > _MAX_RESULT_DEPTH:
            raise _ResultLimitError(
                f"The function's result can't be sent as JSON: {_RESULT_TOO_DEEP_MESSAGE}"
            )
        if depth and not _is_empty_tuple(value):
            nested_at.append(len(values))
            nested_depths.append(depth)
        values.append(value)

    def take(start: int) -> tuple[int, list[Any]]:
        """Removes the values from position `start` up, and returns their greatest depth and them."""
        depth = 0
        while nested_at and nested_at[-1] >= start:
            nested_at.pop()
            depth = max(depth, nested_depths.pop())
        taken = values[start:]
        del values[start:]
        if not depth and any(_is_empty_tuple(value) for value in taken):
            depth = 1
        return depth, taken

    def add_keys(container: _Container, keys: list[Any]) -> None:
        nonlocal key_bytes, key_seconds
        for key in keys:
            _check_key(container, key)
        if container.keys is None:
            container.keys = {}
            key_bytes += sys.getsizeof(container.keys)
        inserted = container.keys
        size = sys.getsizeof(inserted)
        start = time.thread_time()
        # In small groups, so the checks cost little and one group can't take long. One Decimal
        # can take seconds, when it is compared with many ints that share its hash.
        group = 1 if container.has_decimal_key else _KEYS_PER_CHECK
        for first in range(0, len(keys), group):
            for key in keys[first : first + group]:
                inserted[key] = None
            now = time.thread_time()
            key_seconds += now - start
            start = now
            if key_seconds > max_key_seconds:
                raise _ResultLimitError(_slow_keys_message(cpu_time_limit))
            new_size = sys.getsizeof(inserted)
            if new_size != size:
                key_bytes += new_size - size
                size = new_size
                check_memory()

    def drop_keys(items: list[Any]) -> None:
        """Frees the keys of the dicts in `items`, which are complete and never compared again."""
        nonlocal key_bytes
        for item in items:
            if isinstance(item, _Container) and item.keys is not None:
                key_bytes -= sys.getsizeof(item.keys)
                item.keys = None

    def check_memory() -> None:
        stack_bytes = _MIN_ITEM_BYTES * (len(values) + len(marks))
        if used_bytes + key_bytes + stack_bytes > max_bytes:
            raise _ResultLimitError(
                "The function's result holds more lists, tuples, dicts and items in them "
                f"than EXECUTOR_MAX_MEMORY_LIMIT ({memory_limit} MB) allows, counting "
                f"{_MIN_CONTAINER_BYTES} bytes for each list, tuple, dict or set, "
                f"{_MIN_ITEM_BYTES} for each item and the tables that hold the keys of dicts; "
                "return a smaller value or raise "
                "EXECUTOR_MAX_MEMORY_LIMIT"
            )

    def pop() -> tuple[int, Any]:
        if len(values) <= (marks[-1] if marks else 0):
            raise pickle.UnpicklingError("unpickling stack underflow")
        depth, [value] = take(len(values) - 1)
        return depth, value

    try:
        for count, (opcode, arg, _) in enumerate(pickletools.genops(pickled_result), 1):
            if count > max_opcodes:
                raise _ResultLimitError(
                    "The function's result file holds more pickle opcodes than "
                    f"EXECUTOR_MAX_MEMORY_LIMIT ({memory_limit} MB) allows, counting "
                    f"{_MIN_ITEM_BYTES} bytes for each; return a smaller value or raise "
                    "EXECUTOR_MAX_MEMORY_LIMIT"
                )
            name = opcode.name
            if name in _EXTENSION_OPCODES:
                raise pickle.UnpicklingError(
                    f"the result uses the {name} opcode, which loads a copyreg extension"
                )
            if name in _MEMO_OPCODES:
                raise pickle.UnpicklingError(
                    f"the result uses the {name} opcode, which reuses a loaded value"
                )
            if name == "STACK_GLOBAL":
                if len(strings) != 2:
                    raise pickle.UnpicklingError(
                        "the result uses STACK_GLOBAL without a module and a name just before it"
                    )
                if tuple(strings) not in _RESULT_CLASSES:
                    raise _class_not_allowed_error(*strings)
                global_class = _RESULT_CLASSES[tuple(strings)]
            if name in _STRING_OPCODES:
                strings = [*strings[-1:], arg]
            elif name != "FRAME":
                strings = []
            if name not in _ALLOWED_OPCODES:
                raise pickle.UnpicklingError(
                    f"the result uses the {name} opcode, which the runner never writes"
                )
            before = opcode.stack_before
            # The values above the topmost mark, and their greatest depth, for an opcode that
            # takes them.
            marked_depth, marked_values = 0, []
            if before and before[-1] is pickletools.stackslice:
                if not marks:
                    raise pickle.UnpicklingError("could not find MARK")
                marked_depth, marked_values = take(marks.pop())
                before = before[:-2]
            popped = [pop() for _ in before][::-1]
            if name in _CONTAINER_OPCODES:
                item_values = _item_values(popped, marked_values)
                max_item_depth = max([marked_depth, *(depth for depth, _ in popped)])
                used_bytes += _MIN_CONTAINER_BYTES + _MIN_ITEM_BYTES * len(item_values)
                if name == "FROZENSET":
                    raise _json_form_error("frozenset", "value")
                if max_item_depth:
                    drop_keys(item_values)
                push(1 + max_item_depth, _container(name, item_values))
            elif name in _IN_PLACE_OPCODES:
                item_values = _item_values(popped[1:], marked_values)
                used_bytes += _MIN_ITEM_BYTES * len(item_values)
                depth, container = popped[0]
                if name == "ADDITEMS":
                    raise _json_form_error("set", "value")
                if (
                    name in ("SETITEM", "SETITEMS")
                    and isinstance(container, _Container)
                    and container.type_name == "dict"
                ):
                    add_keys(container, item_values[0::2])
                if item_values:
                    item_depth = max([marked_depth, *(d for d, _ in popped[1:])])
                    if item_depth:
                        drop_keys(item_values)
                    depth = max(depth, 1 + item_depth)
                push(depth, container)
            elif name == "EMPTY_TUPLE":
                # Shared, so it takes no memory, but it is one level of nesting.
                push(1, ())
            elif name == "REDUCE":
                (_, cls), (_, args) = popped
                if type(args) is not tuple:
                    raise pickle.UnpicklingError(
                        "the result builds a value from a list, dict or set, which the runner "
                        "never writes"
                    )
                if cls is decimal.Decimal and [type(arg) for arg in args] != [str]:
                    # Building a Decimal from a long int takes time that grows with the square of
                    # its size.
                    raise pickle.UnpicklingError(
                        "the result builds a Decimal from something other than one str, which "
                        "the runner never writes"
                    )
                try:
                    value = cls(*args)
                except Exception as e:
                    # The load may not fail here too, for example when the scan ran out of memory.
                    raise pickle.UnpicklingError(f"{type(e).__name__}: {e}") from None
                push(0, value)
            else:
                for pushed in opcode.stack_after:
                    if pushed is pickletools.markobject:
                        marks.append(len(values))
                    elif name == "STACK_GLOBAL":
                        push(0, global_class)
                    else:
                        push(0, _pushed_value(name, arg))
            check_memory()
    except ValueError as e:
        raise pickle.UnpicklingError(str(e)) from None


def _pushed_value(name: str, arg: Any) -> Any:
    """The value that an opcode other than a container's or REDUCE pushes."""
    if name in _SCALAR_VALUES:
        return _SCALAR_VALUES[name]
    if name in _NUMBER_OPCODES or name in _STRING_OPCODES:
        return arg
    if name in _BYTES_OPCODES:
        return arg
    if name == "BYTEARRAY8":
        return bytearray(arg)
    raise pickle.UnpicklingError(
        f"the result uses the {name} opcode, which the runner never writes"
    )


def _item_values(popped: list[tuple[int, Any]], marked_values: list[Any]) -> list[Any]:
    """
    The values an opcode adds to a list, tuple, dict or set. An opcode takes them either above a
    mark or one by one, so the marked values, which may be many, are not copied again.
    """
    if not popped:
        return marked_values
    return [value for _, value in popped] + marked_values


def _is_empty_tuple(value: Any) -> bool:
    return type(value) is tuple and not value


def _container(name: str, items: list[Any]) -> Any:
    """The value that a container opcode pushes: a tuple of scalars, or a `_Container`."""
    if name.startswith("TUPLE"):
        values = tuple(items)
        if not any(isinstance(value, _Container) for value in values):
            return values
        return _Container("tuple")
    return _Container({"EMPTY_LIST": "list", "EMPTY_DICT": "dict", "EMPTY_SET": "set"}[name])


def _check_key(container: _Container, key: Any) -> None:
    """Raises for a dict key that has no JSON form, or that is too slow to compare with another."""
    if isinstance(key, _Container):
        raise _json_form_error(key.type_name, "dict key")
    key_type = type(key)
    if key_type is tuple:
        raise _json_form_error("tuple", "dict key")
    if key_type is decimal.Decimal:
        container.has_decimal_key = True
    elif key_type is int and key.bit_length() > _MAX_INT_BITS_NEXT_TO_DECIMAL:
        container.has_long_int_key = True
    if container.has_decimal_key and container.has_long_int_key:
        raise _ResultLimitError(
            f"The function's result can't be loaded: {_LONG_INT_AND_DECIMAL_KEYS_MESSAGE}"
        )


def _raise_value_without_json_form(result: Any) -> None:
    """
    Raises for a value that `FunctionExecutionResult.to_json()` can't send, such as a set, a
    `datetime.time`, a dict with a tuple key or a dict with keys `1` and `"1"`, an int with more
    digits than `sys.get_int_max_str_digits()` allows, or a result nested deeper than
    `_MAX_RESULT_DEPTH`, so that the caller gets an error instead of a result that fails later.
    The result holds no cycles or shared values, since `_scan_result` rejects the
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
            raise ValueError(_RESULT_TOO_DEEP_MESSAGE)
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

def exception_line(error):
    # The line that names an exception, without the notes that `traceback` writes after it.
    name = type(error).__qualname__
    if type(error).__module__ not in ("builtins", "__main__"):
        name = type(error).__module__ + "." + name
    try:
        message = str(error)
    except Exception:
        message = "<exception str() failed>"
    return name + ": " + message if message else name

def write_error(result_path, error=None):
    # Called in an except block: unless given an error, the record holds the traceback of the
    # exception being handled. A long one keeps its end, which names the exception. Notes, such
    # as the ones pickle adds for each level of a deep result, follow that line and can fill the
    # end, so then the line is added after the end that is kept.
    if error is None:
        error = traceback.format_exc()
        handled = sys.exc_info()[1]
        if len(error) > {_MAX_ERROR_CHARS} and getattr(handled, "__notes__", None):
            line = exception_line(handled)[:{_MAX_ERROR_CHARS // 2}]
            tail = error.rstrip("\\n")[-({_MAX_ERROR_CHARS - 4} - len(line)):]
            error = "..." + tail + "\\n" + line
    if len(error) > {_MAX_ERROR_CHARS}:
        error = "..." + error[-{_MAX_ERROR_CHARS - 3}:]
    output = json.dumps({{"success": False, "error": error}})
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
            limited_file.write({_SUCCESS_HEADER!r})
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


def _read_result(
    result_path: str,
    memory_limit: int,
    cpu_time_limit: int = EXECUTOR_MAX_CPU_TIME_LIMIT.default_value,
) -> tuple[dict[str, Any] | None, str | None]:
    """
    Reads the record that the runner script wrote to the result file.

    A file that starts with the line `{"success": true}` then holds the function's return value
    pickled, which this unpickles with `_ResultUnpickler`. Any other file must be an error record,
    `{"success": false, "error": "<text>"}`, of at most `_MAX_ERROR_RECORD_BYTES`, so parsing it
    takes little memory and the caller always gets text as the error.

    Returns the record with the return value as "result", or None with the reason it could not be
    read. Both are None when the runner wrote nothing. A return value that
    `FunctionExecutionResult.to_json()` can't send is returned as an error record.

    The file is read once, up to `memory_limit` MB: the calling process scans and loads that copy,
    so the function can't change the bytes between the scan and the load. The limit bounds the
    size of the file, and the scan bounds the lists, tuples, dicts and sets it builds and the
    items in them. Other values can take about ten times the bytes that write them: a 2-character
    string is written in 4 bytes and takes 43. The scan also rejects nesting deeper than
    `_MAX_RESULT_DEPTH` before the load, since hashing a tuple as a dict key or set item recurses
    without a limit, and dicts whose keys take more than `cpu_time_limit` seconds to insert.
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
        if not contents:
            return None, None
        if not contents.startswith(_SUCCESS_HEADER):
            return _read_error_record(contents)
        with io.BytesIO(contents) as f:
            f.seek(len(_SUCCESS_HEADER))
            _scan_result(f, memory_limit, cpu_time_limit)
            f.seek(len(_SUCCESS_HEADER))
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


def _read_error_record(contents: bytes) -> tuple[dict[str, Any] | None, str | None]:
    """Parses an error record, or returns the reason it is not one."""
    if len(contents) > _MAX_ERROR_RECORD_BYTES:
        return None, (
            f"the result file is {len(contents)} bytes and does not start with "
            f"{_SUCCESS_HEADER.decode().strip()}; an error record is at most "
            f"{_MAX_ERROR_RECORD_BYTES} bytes"
        )
    record = json.loads(contents)
    if not isinstance(record, dict):
        return None, f"expected a JSON object, got {type(record).__name__}"
    if record.get("success") is not False or not isinstance(record.get("error"), str):
        return None, 'expected {"success": false, "error": "<text>"}'
    return record, None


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


# How long to wait for the end of the runner's output once the runner has exited.
_OUTPUT_END_TIMEOUT_SECONDS = 1


class _OutputReader:
    """
    Reads one output pipe of the runner on a thread of its own.

    A process that the function leaves running inherits the pipe and can keep it open for as long as
    it runs, so the output is taken with `take_text` once the runner has exited, not at the end of the
    pipe. After that the thread reads and discards what such a process still writes, so the process
    keeps running, and its output fills neither the pipe, nor a file, nor this process's memory.
    """

    def __init__(self, pipe: BinaryIO):
        self._pipe = pipe
        self._lock = threading.Lock()
        self._chunks: Optional[list[bytes]] = []
        self._thread = threading.Thread(target=self._read, name="unitycatalog-output", daemon=True)
        self._thread.start()

    def _read(self) -> None:
        with self._pipe:
            while chunk := self._pipe.read(65536):
                with self._lock:
                    if self._chunks is not None:
                        self._chunks.append(chunk)

    def wait_for_end(self, timeout: float) -> None:
        self._thread.join(timeout)

    def take_text(self) -> str:
        """Returns the output so far, decoded the way `subprocess` decodes text output."""
        with self._lock:
            chunks, self._chunks = self._chunks or [], None
        text = b"".join(chunks).decode(locale.getpreferredencoding(False), errors="replace")
        return text.replace("\r\n", "\n").replace("\r", "\n")


def _run_runner(
    args: list[str], env: dict[str, str], timeout: float
) -> tuple[int | None, str, str]:
    """
    Runs the runner script and returns its exit code, or None when it timed out, and the text it
    wrote to stdout and stderr.

    This waits for the runner, not for the end of its output. A process that the function starts,
    such as a command run with `subprocess` or a program left running in the background, inherits
    the output of the runner, and waiting for its end would wait until that process exits too: past
    the timeout, or until the timeout for a function that had already returned. On a timeout the
    runner is killed, on POSIX systems with the processes it started, since it runs in its own
    session.
    """
    readers: list[_OutputReader] = []
    proc = subprocess.Popen(
        args,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=0,
        env=env,
        start_new_session=os.name == "posix",
    )
    try:
        for pipe in (proc.stdout, proc.stderr):
            readers.append(_OutputReader(pipe))
        returncode = proc.wait(timeout=timeout)
        # What the runner wrote last can still be in the pipes.
        deadline = time.monotonic() + _OUTPUT_END_TIMEOUT_SECONDS
        for reader in readers:
            reader.wait_for_end(max(0, deadline - time.monotonic()))
    except subprocess.TimeoutExpired:
        _kill_runner(proc)
        returncode = None
    except BaseException:
        _kill_runner(proc)
        raise
    finally:
        # Also after a failure, so that the readers discard what is still written.
        output = [reader.take_text() for reader in readers]
    if returncode is None:
        return None, "", ""
    stdout, stderr = output
    return returncode, stdout, stderr


def _kill_runner(proc: subprocess.Popen) -> None:
    """Kills the runner, and on POSIX systems the other processes of its session, and reaps it."""
    if os.name == "posix":
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            proc.kill()
    else:
        proc.kill()
    proc.wait()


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
        returncode, stdout, stderr = _run_runner(
            [sys.executable, script_path, params_path, result_path], env, timeout
        )
        if returncode is None:
            return False, TIMEOUT_ERROR_MESSAGE
        result_data, read_error = _read_result(result_path, memory_limit, cpu_time_limit)
    finally:
        for path in temp_paths:
            try:
                os.remove(path)
            except Exception as e:
                _logger.warning("Failed to remove temporary file %s: %s", path, e)

    # NB: This is helpful for debugging
    if stdout:
        _logger.debug("Subprocess stdout: %s", stdout)
    if stderr:
        _logger.error("Subprocess stderr: %s", stderr)

    if result_data is not None:
        if result_data.get("success"):
            return True, result_data.get("result")
        return False, result_data.get("error")
    return False, no_result_error_message(
        returncode, read_error, LOCAL_MEMORY_LIMIT_SCOPE, _stderr_tail(stderr)
    )
