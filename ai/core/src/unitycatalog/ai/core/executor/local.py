import asyncio
import builtins
import functools
import inspect
import logging
import multiprocessing
import multiprocessing.connection
import os
import pickle
import sys
import time
import traceback
from typing import Any, Callable, Optional

try:
    import resource
except ImportError:  # Not available on Windows
    resource = None

from unitycatalog.ai.core.envs.executor_env_vars import (
    EXECUTOR_DISALLOWED_MODULES,
    EXECUTOR_MAX_CPU_TIME_LIMIT,
    EXECUTOR_MAX_MEMORY_LIMIT,
    EXECUTOR_TIMEOUT,
)
from unitycatalog.ai.core.executor.common import (
    IMPORT_DISALLOWED_MESSAGE,
    IMPORT_DISALLOWED_MESSAGE_TEMPLATE,
    MB_CONVERSION,
    NO_OUTPUT_MESSAGE,
    OPEN_DISALLOWED_MESSAGE,
    SANDBOX_MEMORY_LIMIT_SCOPE,
    SANDBOX_UNSUPPORTED_MESSAGE,
    TIMEOUT_ERROR_MESSAGE,
    no_result_error_message,
)

_logger = logging.getLogger(__name__)

_STATM_PATH = "/proc/self/statm"


def _limit_resources(cpu_time_limit: int, memory_limit: int):
    """
    Limit CPU and memory usage.

    Notes:
        This CPU restriction will only work on Unix-based systems. When
        operating in an OS that does not support these limits, the function
        execution process will have full access to system resources.
        The memory limit caps the virtual memory (address space) that the process can
        allocate on top of what it already holds when the limit is applied. A forked
        process inherits the whole address space of its parent, which can already be
        far larger than the limit, so an absolute cap would leave it unable to allocate
        anything at all. An existing lower limit is never raised, and when the current
        address space size cannot be read, no memory limit is applied.
        The memory limit configuration will only work on Linux machines.
        The CPU time limit is for total CPU execution time and is not related
        to the wall-clock time. The process may still be terminated if it exceeds
        the wall-clock time limit set by the multiprocessing library, depending on
        the system's scheduling and load.

    Parameters:
        cpu_time_limit: Maximum CPU time in seconds.
        memory_limit: Maximum additional virtual memory in MB that the process can
            allocate on top of the address space it holds when the limit is applied.
    """
    if resource is None:
        return

    try:
        resource.setrlimit(resource.RLIMIT_CPU, (cpu_time_limit, cpu_time_limit))
    except Exception as e:
        _logger.info("Warning: unable to set RLIMIT_CPU: %s", e)

    address_space = _address_space_in_use()
    if address_space is None:
        _logger.info(
            "Warning: unable to set RLIMIT_AS: cannot read the current address space size from %s",
            _STATM_PATH,
        )
        return

    try:
        existing_limits = [
            limit
            for limit in resource.getrlimit(resource.RLIMIT_AS)
            if limit != resource.RLIM_INFINITY
        ]
        memory_bytes = min([address_space + memory_limit * MB_CONVERSION, *existing_limits])
        resource.setrlimit(resource.RLIMIT_AS, (memory_bytes, memory_bytes))
    except Exception as e:
        _logger.info("Warning: unable to set RLIMIT_AS: %s", e)


def _address_space_in_use() -> Optional[int]:
    """Returns the current process's virtual memory size in bytes, or None when it is unknown."""
    try:
        with open(_STATM_PATH) as statm:
            return int(statm.read().split()[0]) * resource.getpagesize()
    except (OSError, ValueError, IndexError):
        return None


def _is_library_code(
    caller_globals: dict[str, Any], func_globals: Optional[dict[str, Any]]
) -> bool:
    """
    Returns whether code running with `caller_globals` belongs to an imported module
    other than the one that defines the sandboxed function.

    The function's own namespace, the `builtins` namespace and the `__main__`
    namespace are never treated as library code, so `exec` or `eval` with one of
    them stays restricted. Any other loaded module's namespace counts as library
    code, which means these checks are not a security boundary.
    """
    main_module = sys.modules.get("__main__")
    restricted_namespaces = (
        func_globals,
        builtins.__dict__,
        getattr(main_module, "__dict__", None),
    )
    if func_globals is None or any(caller_globals is ns for ns in restricted_namespaces):
        return False
    module = sys.modules.get(caller_globals.get("__name__"))
    return getattr(module, "__dict__", None) is caller_globals


def _function_globals(func: Callable[..., Any]) -> Optional[dict[str, Any]]:
    """
    Returns the globals of the code that `func` runs as its own, looking through
    decorators that set `__wrapped__` and through `functools.partial`.

    A wrapper that does not set `__wrapped__` is not looked through. Its own module's
    globals are used, so the body of a function it wraps from another loaded module
    counts as library code and is not restricted.
    """
    target = inspect.unwrap(func)
    while isinstance(target, functools.partial):
        target = inspect.unwrap(target.func)
    return getattr(target, "__globals__", None)


def _disable_unwanted_imports(func: Callable[..., Any]):
    """
    Override the built-in __import__ and open function to block
    potentially dangerous modules and file access in the sandboxed function.

    Only the function's own code is restricted. Imported libraries can still import
    the modules they depend on and read their files, so that a library the function
    uses works whether or not it was already loaded before the sandbox started.
    """
    original_import = builtins.__import__
    original_open = builtins.open
    func_globals = _function_globals(func)

    def restricted_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name in EXECUTOR_DISALLOWED_MODULES.get() and not _is_library_code(
            sys._getframe(1).f_globals, func_globals
        ):
            error_msg = IMPORT_DISALLOWED_MESSAGE_TEMPLATE.format(
                module_name=name, import_disallowed_message=IMPORT_DISALLOWED_MESSAGE
            )
            raise ImportError(error_msg)
        return original_import(name, globals, locals, fromlist, level)

    builtins.__import__ = restricted_import

    def disabled_open(*args, **kwargs):
        if _is_library_code(sys._getframe(1).f_globals, func_globals):
            return original_open(*args, **kwargs)
        raise ImportError(OPEN_DISALLOWED_MESSAGE)

    builtins.open = disabled_open


def _sandboxed_wrapper(
    sender: multiprocessing.connection.Connection,
    func: Callable[..., Any],
    params: dict[str, Any],
    cpu_time_limit: int,
    memory_limit: int,
):
    """
    Execute the provided callable in a sandboxed environment.

    Applies resource limits and restricts dangerous module imports.
    The function `func` is called with keyword arguments from `params`.
    If the function returns a coroutine, it is executed via asyncio.run().
    The result or any exception's full stack trace is sent through `sender`.
    The send happens on the calling thread, because starting a new thread
    (as `multiprocessing.Queue.put` does) needs a fresh stack mapping that the
    memory limit may not leave room for.

    Once the result is sent, the process exits at once, stopping any thread that the
    function left running. Its normal exit would wait for those threads, and the calling
    process waits for it to exit, so such a thread would hold back a result that was
    already sent until the timeout discarded it.
    """
    try:
        _limit_resources(cpu_time_limit, memory_limit)
        _disable_unwanted_imports(func)
        result = func(**params)
        if asyncio.iscoroutine(result):
            result = asyncio.run(result)
        parsed_result = result if result is not None else NO_OUTPUT_MESSAGE
        sender.send((True, parsed_result))
    except Exception:
        tb = traceback.format_exc()
        sender.send((False, tb))
    _exit_after_result()


def _exit_after_result():
    """
    Flushes the standard streams, stops the child processes and exits without waiting for other
    threads. `os._exit` skips multiprocessing's own exit handler, which stops daemon processes, so
    without this step a pool or a process that the function left running would outlive the call.
    """
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:
            pass
    try:
        _stop_child_processes()
    except Exception:
        pass
    os._exit(0)


def _stop_child_processes():
    """
    Stops the processes that the function started with `multiprocessing` and left running. A pool
    replaces a worker that has stopped, so this looks again until none is left, for a second at
    most, so that it doesn't hold back the result.
    """
    deadline = time.monotonic() + 1
    while children := multiprocessing.active_children():
        if time.monotonic() >= deadline:
            for child in children:
                child.kill()
            return
        for child in children:
            child.terminate()
        for child in children:
            child.join(max(0, deadline - time.monotonic()))


def _receive_result(
    receiver: multiprocessing.connection.Connection, process: multiprocessing.Process
) -> tuple[bool, Any]:
    """
    Waits for the sandboxed process to send its result or to exit, then reaps it.

    The result is read before joining the process, so a result larger than the pipe
    buffer cannot block the process from exiting. When the process exits without
    sending anything, or sends something that cannot be read, the returned error
    describes how it exited.
    """
    payload = None
    read_error = None
    try:
        with receiver:
            multiprocessing.connection.wait([receiver, process.sentinel])
            if receiver.poll():
                payload = receiver.recv_bytes()
    except EOFError:
        pass
    except Exception as e:
        read_error = f"{type(e).__name__}: {e}"
    finally:
        process.join()
    result = None
    if payload is not None:
        try:
            result = pickle.loads(payload)
        except Exception as e:
            read_error = f"{type(e).__name__}: {e}"
    exit_code = process.exitcode
    if result is not None:
        return result
    return False, no_result_error_message(exit_code, read_error, SANDBOX_MEMORY_LIMIT_SCOPE)


def is_sandbox_supported() -> bool:
    """Returns whether the 'fork' start method that the sandbox executor needs is available."""
    return "fork" in multiprocessing.get_all_start_methods()


async def run_in_sandbox_async(
    func: Callable[..., Any], params: dict[str, Any]
) -> tuple[bool, Any]:
    """
    Executes a Python callable in a sandboxed subprocess using multiprocessing.
    Specific core Python modules are restricted to prevent unwanted behavior.
    The function is executed with a timeout and resource limits for CPU and memory.
    The function's result, or a description of the failure, is returned.

    On a timeout the process is terminated. If the call is cancelled or fails otherwise, the
    process is killed. The thread reading its result finishes once the process is gone. Known
    limitation: if the process dies partway through sending its result while another process
    forked from this one still holds the sending end of the pipe, that thread stays blocked
    until the other process exits.

    Parameters:
        func: The callable to execute.
        params: A dictionary of keyword arguments to pass to the function.

    Returns:
        A tuple (success, result). If success is False, result contains a descriptive
        error message or the error stack trace.
    """
    if not is_sandbox_supported():
        return False, SANDBOX_UNSUPPORTED_MESSAGE

    cpu_time_limit = EXECUTOR_MAX_CPU_TIME_LIMIT.get()
    memory_limit = EXECUTOR_MAX_MEMORY_LIMIT.get()
    timeout = EXECUTOR_TIMEOUT.get()

    ctx = multiprocessing.get_context("fork")
    receiver, sender = ctx.Pipe(duplex=False)
    p = ctx.Process(
        target=_sandboxed_wrapper, args=(sender, func, params, cpu_time_limit, memory_limit)
    )
    p.start()
    sender.close()

    loop = asyncio.get_event_loop()
    try:
        return await asyncio.wait_for(
            loop.run_in_executor(None, _receive_result, receiver, p), timeout
        )
    except asyncio.TimeoutError:
        p.terminate()
        await loop.run_in_executor(None, p.join)
        return False, TIMEOUT_ERROR_MESSAGE
    finally:
        # Still alive only after a cancellation or another error, including one while waiting
        # for a terminated process to exit. The join is bounded because it runs on the event
        # loop: a child stuck in uninterruptible I/O is reaped later by a thread still waiting
        # on it, or by multiprocessing's cleanup of finished children.
        if p.is_alive():
            p.kill()
            p.join(timeout=1)


def run_in_sandbox(func: Callable[..., Any], params: dict[str, Any]) -> tuple[bool, Any]:
    """
    Synchronous version of run_in_sandbox_async to support non-async APIs.
    Executes the given function in a sandboxed subprocess using multiprocessing
    with resource limits and a restricted import mechanism.

    This function first checks if an event loop is already running. If one is found
    (e.g. in a Jupyter environment), it uses that loop's run_until_complete method;
    otherwise, it creates a new event loop with asyncio.run().

    Parameters:
        func: The callable to execute.
        params: A dictionary of keyword arguments to pass to the function.

    Returns:
        A tuple (success, result) as returned by run_in_sandbox_async.
    """
    if not callable(func):
        raise TypeError("The provided function is not callable.")
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        # No running loop: create one and schedule the coroutine as a task.
        loop = asyncio.new_event_loop()
        try:
            task = loop.create_task(run_in_sandbox_async(func, params))
            return loop.run_until_complete(task)
        finally:
            loop.close()
    else:
        return loop.run_until_complete(run_in_sandbox_async(func, params))
