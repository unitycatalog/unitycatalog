import asyncio
import concurrent.futures
import functools
import importlib
import logging
import mmap
import multiprocessing
import os
import signal
import struct
import sys
import threading
import time

import pytest

import unitycatalog.ai.core.executor.local as local_executor
from tests.core.sandbox_decorators import opaque, passthrough
from unitycatalog.ai.core.executor.common import SANDBOX_UNSUPPORTED_MESSAGE
from unitycatalog.ai.core.executor.local import run_in_sandbox, run_in_sandbox_async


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


def invalid_import_function():
    """
    A function that uses a disallowed module.
    """
    import sys

    return sys.version


def invalid_file_access_function():
    """
    A function that tries to read a file.
    """
    with open("test.txt", "r") as f:
        return f.read()


def sleep_function(seconds: int):
    """
    A function that sleeps for a specified number of seconds.
    """
    time.sleep(seconds)
    return "Slept for {} seconds".format(seconds)


def allowed_import_function():
    """
    A function that uses an allowed module.
    """
    import math  # math is allowed

    return math.sqrt(16)


def none_returning_function():
    """
    A function that returns None.
    """
    return None


def mean_of(values: list[float]) -> float:
    import statistics

    return statistics.mean(values)


def gzip_round_trip(text: str) -> str:
    import gzip

    return gzip.decompress(gzip.compress(text.encode())).decode()


def mime_type_from_file(path: str) -> str:
    import mimetypes

    return mimetypes.MimeTypes([path]).guess_type("report.uctest")[0]


def dunder_import_function():
    return __import__("sys").version


def from_import_function():
    from subprocess import run

    return run


def nested_import_function():
    def load():
        import sys

        return sys.version

    return load()


def exec_import_function():
    exec("import sys", {})
    return "imported"


def builtins_namespace_import_function():
    import builtins

    exec("import sys", builtins.__dict__)
    return "imported"


def builtins_namespace_open_function():
    import builtins

    return eval("open('test.txt')", builtins.__dict__)


def main_namespace_import_function():
    exec("import sys", __import__("__main__").__dict__)
    return "imported"


@passthrough
def decorated_import_function():
    import subprocess

    return subprocess.__name__


@passthrough
def decorated_mean_of(values: list[float]) -> float:
    import statistics

    return statistics.mean(values)


@opaque
def opaque_decorated_import_function():
    import subprocess

    return subprocess.__name__


def restricted_import_with_argument(name: str):
    return __import__(name).__name__


def test_invalid_import():
    succeeded, result = run_in_sandbox(invalid_import_function, {})
    assert not succeeded
    assert "ImportError: The import of module 'sys' is restricted" in result


@pytest.mark.asyncio
async def test_invalid_import_async():
    succeeded, result = await run_in_sandbox_async(invalid_import_function, {})
    assert not succeeded
    assert "ImportError: The import of module 'sys' is restricted" in result


def test_computational_complex_function():
    succeeded, result = run_in_sandbox(computational_complex_function, {"x": 2, "y": 6})
    assert succeeded
    assert result == 2016


@pytest.mark.asyncio
async def test_computational_complex_function_async():
    succeeded, result = await run_in_sandbox_async(computational_complex_function, {"x": 2, "y": 6})
    assert succeeded
    assert result == 2016


def test_guard_against_high_cpu_usage(monkeypatch):
    monkeypatch.setenv("EXECUTOR_MAX_CPU_TIME_LIMIT", "1")
    succeeded, result = run_in_sandbox(computational_complex_function, {"x": 2, "y": 100})
    assert not succeeded
    assert "The function execution has been terminated with a signal" in result
    assert "on top of the address space the sandbox process inherits" in result


@pytest.mark.asyncio
async def test_guard_against_high_cpu_usage_async(monkeypatch):
    monkeypatch.setenv("EXECUTOR_MAX_CPU_TIME_LIMIT", "1")
    succeeded, result = await run_in_sandbox_async(
        computational_complex_function, {"x": 2, "y": 100}
    )
    assert not succeeded
    assert "The function execution has been terminated with a signal" in result


def test_function_execution_timeout(monkeypatch):
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "1")
    succeeded, result = run_in_sandbox(sleep_function, {"seconds": 2})
    assert not succeeded
    assert "The function execution has timed out and has been canceled" in result


@pytest.mark.asyncio
async def test_function_execution_timeout_async(monkeypatch):
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "1")
    succeeded, result = await run_in_sandbox_async(sleep_function, {"seconds": 2})
    assert not succeeded
    assert "The function execution has timed out and has been canceled" in result


@pytest.mark.asyncio
@pytest.mark.skipif(not local_executor.is_sandbox_supported(), reason="Needs the fork start method")
@pytest.mark.parametrize("after_timeout", [False, True])
async def test_cancelling_async_execution_kills_sandbox_process(monkeypatch, after_timeout):
    # With after_timeout, the call is cancelled while it waits for the terminated process.
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "1" if after_timeout else "30")
    ctx = multiprocessing.get_context("fork")
    pid_receiver, pid_sender = ctx.Pipe(duplex=False)
    stop_receiver, stop_sender = ctx.Pipe(duplex=False)

    def block_until_stopped():
        # SIGTERM is caught and reported without stopping the process, so only SIGKILL ends it.
        signal.signal(signal.SIGTERM, lambda *_: pid_sender.send("terminated"))
        stop_sender.close()
        pid_sender.send(os.getpid())
        stop_receiver.poll(30)
        pid_sender.send("exited_normally")

    task = asyncio.create_task(run_in_sandbox_async(block_until_stopped, {}))
    loop = asyncio.get_running_loop()
    try:
        assert await loop.run_in_executor(None, pid_receiver.poll, 5)
        child_pid = pid_receiver.recv()
        if after_timeout:
            assert await loop.run_in_executor(None, pid_receiver.poll, 5)
            assert pid_receiver.recv() == "terminated"

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        with pytest.raises(ProcessLookupError):
            os.kill(child_pid, 0)
        assert not pid_receiver.poll(0)
    finally:
        stop_sender.close()
        if not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        pid_receiver.close()
        pid_sender.close()
        stop_receiver.close()


@pytest.mark.asyncio
@pytest.mark.skipif(not local_executor.is_sandbox_supported(), reason="Needs the fork start method")
async def test_failed_async_execution_kills_sandbox_process(monkeypatch):
    processes = []

    def fail_to_receive(receiver, process):
        processes.append(process)
        raise RuntimeError("receive failed")

    monkeypatch.setattr(local_executor, "_receive_result", fail_to_receive)
    try:
        with pytest.raises(RuntimeError, match="receive failed"):
            await run_in_sandbox_async(sleep_function, {"seconds": 30})

        assert processes[0].exitcode == -signal.SIGKILL
    finally:
        if processes and processes[0].is_alive():
            processes[0].kill()
            processes[0].join()


@pytest.mark.asyncio
async def test_concurrent_calls():
    tasks = [run_in_sandbox_async(sleep_function, {"seconds": 1}) for _ in range(10)]

    start_time = time.perf_counter()
    results = await asyncio.gather(*tasks)
    elapsed = time.perf_counter() - start_time

    for success, result in results:
        assert success, f"Task failed with error: {result}"

    assert elapsed < 2, f"Expected concurrent execution, but tasks took {elapsed:.2f} seconds"


def test_no_op_function():
    def no_op():
        pass

    succeeded, result = run_in_sandbox(no_op, {})
    assert succeeded
    assert "The function execution has completed, but no output was produced" in result


@pytest.mark.asyncio
async def test_no_op_function_async():
    def no_op():
        pass

    succeeded, result = await run_in_sandbox_async(no_op, {})
    assert succeeded
    assert "The function execution has completed, but no output was produced" in result


def test_exception_in_function():
    def raise_exception():
        raise ValueError("This is a test exception")

    succeeded, result = run_in_sandbox(raise_exception, {})
    assert not succeeded
    assert "ValueError: This is a test exception" in result


@pytest.mark.asyncio
async def test_exception_in_function_async():
    def raise_exception():
        raise ValueError("This is a test exception")

    succeeded, result = await run_in_sandbox_async(raise_exception, {})
    assert not succeeded
    assert "ValueError: This is a test exception" in result


def test_invalid_file_access():
    succeeded, result = run_in_sandbox(invalid_file_access_function, {})
    assert not succeeded
    assert "ImportError: The use of the 'open' function is restricted" in result


@pytest.mark.asyncio
async def test_invalid_file_access_async():
    succeeded, result = await run_in_sandbox_async(invalid_file_access_function, {})
    assert not succeeded
    assert "ImportError: The use of the 'open' function is restricted" in result


def test_allowed_import_function():
    succeeded, result = run_in_sandbox(allowed_import_function, {})
    assert succeeded
    assert result == 4.0


@pytest.mark.asyncio
async def test_allowed_import_function_async():
    succeeded, result = await run_in_sandbox_async(allowed_import_function, {})
    assert succeeded
    assert result == 4.0


def test_none_returning_function():
    succeeded, result = run_in_sandbox(none_returning_function, {})
    assert succeeded
    assert "The function execution has completed, but no output was produced" in result


@pytest.mark.asyncio
async def test_none_returning_function_async():
    succeeded, result = await run_in_sandbox_async(none_returning_function, {})
    assert succeeded
    assert "The function execution has completed, but no output was produced" in result


def test_non_callable_function():
    with pytest.raises(TypeError):
        run_in_sandbox("not a function", {})


def test_concurrent_sync_calls():
    def sleep_and_return(seconds: int):
        time.sleep(seconds)
        return seconds

    with concurrent.futures.ThreadPoolExecutor() as executor:
        futures = [
            executor.submit(run_in_sandbox, sleep_and_return, {"seconds": 1}) for _ in range(10)
        ]
        results = [f.result() for f in futures]

    for succeeded, result in results:
        assert succeeded
        assert result == 1


@pytest.fixture
def executor_without_resource_module(monkeypatch):
    monkeypatch.setitem(sys.modules, "resource", None)
    yield importlib.reload(local_executor)
    # Must run before the reload below so the real `resource` module is imported again.
    monkeypatch.undo()
    importlib.reload(local_executor)


def test_executor_imports_and_skips_limits_without_resource_module(
    executor_without_resource_module, caplog
):
    assert executor_without_resource_module.resource is None
    with caplog.at_level(logging.INFO, logger=local_executor.__name__):
        executor_without_resource_module._limit_resources(cpu_time_limit=1, memory_limit=1)

    assert "unable to set RLIMIT" not in caplog.text


def test_sandbox_reports_unsupported_platform_without_fork(monkeypatch):
    monkeypatch.setattr(multiprocessing, "get_all_start_methods", lambda: ["spawn"])

    assert run_in_sandbox(simple_function, {"x": 1, "y": 2}) == (
        False,
        SANDBOX_UNSUPPORTED_MESSAGE,
    )


MB = 1024 * 1024

linux_only = pytest.mark.skipif(
    sys.platform != "linux", reason="The memory limit is only enforced on Linux"
)


@pytest.fixture
def parent_address_space_above_memory_limit():
    try:
        reservation = mmap.mmap(-1, 1024 * MB, flags=mmap.MAP_PRIVATE, prot=mmap.PROT_READ)
    except OSError as e:
        pytest.skip(f"Unable to reserve 1 GB of address space: {e}")
    yield
    reservation.close()


def allocate_and_return_size(megabytes: int) -> int:
    return len(bytearray(megabytes * MB))


@linux_only
def test_function_can_allocate_memory_when_parent_address_space_exceeds_limit(
    parent_address_space_above_memory_limit, monkeypatch
):
    monkeypatch.setenv("EXECUTOR_MAX_MEMORY_LIMIT", "100")

    succeeded, result = run_in_sandbox(allocate_and_return_size, {"megabytes": 80})

    assert succeeded, result
    assert result == 80 * MB


@linux_only
@pytest.mark.asyncio
async def test_concurrent_calls_return_results_when_parent_address_space_exceeds_limit(
    parent_address_space_above_memory_limit,
):
    results = await asyncio.gather(
        *[run_in_sandbox_async(simple_function, {"x": i, "y": 1}) for i in range(5)]
    )

    assert results == [(True, i + 1) for i in range(5)]


@linux_only
def test_memory_limit_is_still_enforced_when_parent_address_space_exceeds_limit(
    parent_address_space_above_memory_limit, monkeypatch
):
    monkeypatch.setenv("EXECUTOR_MAX_MEMORY_LIMIT", "50")

    succeeded, result = run_in_sandbox(allocate_and_return_size, {"megabytes": 200})

    assert not succeeded
    assert "MemoryError" in result


def test_result_larger_than_pipe_buffer_is_returned(monkeypatch):
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "5")

    def large_result():
        return "x" * MB

    succeeded, result = run_in_sandbox(large_result, {})

    assert succeeded, result
    assert result == "x" * MB


def leave_thread_running(seconds: int) -> str:
    """
    Returns at once and leaves a thread running for `seconds`, as code that does work in the
    background does.
    """
    threading.Thread(target=time.sleep, args=(seconds,)).start()
    return "returned"


@pytest.mark.skipif(not local_executor.is_sandbox_supported(), reason="Needs the fork start method")
def test_result_is_returned_while_a_thread_of_the_function_still_runs(monkeypatch):
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "10")
    start = time.monotonic()

    succeeded, result = run_in_sandbox(leave_thread_running, {"seconds": 60})

    assert (succeeded, result) == (True, "returned")
    assert time.monotonic() - start < 10


@pytest.mark.asyncio
@pytest.mark.skipif(not local_executor.is_sandbox_supported(), reason="Needs the fork start method")
async def test_result_is_returned_while_a_thread_of_the_function_still_runs_async(monkeypatch):
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "10")
    start = time.monotonic()

    succeeded, result = await run_in_sandbox_async(leave_thread_running, {"seconds": 60})

    assert (succeeded, result) == (True, "returned")
    assert time.monotonic() - start < 10


def leave_process_running(beat_path: str, daemon: bool) -> str:
    """Returns once a process that it started, and that runs for 20 seconds, is running."""
    code = (
        "import time\n"
        "for _ in range(400):\n"
        "    with open(path, 'a') as f:\n"
        "        f.write('.')\n"
        "    time.sleep(0.05)\n"
    )
    multiprocessing.Process(target=exec, args=(code, {"path": beat_path}), daemon=daemon).start()
    while not os.path.exists(beat_path):
        time.sleep(0.05)
    return "returned"


@pytest.mark.skipif(not local_executor.is_sandbox_supported(), reason="Needs the fork start method")
@pytest.mark.parametrize("daemon", [True, False])
def test_process_that_the_function_leaves_running_is_stopped(monkeypatch, tmp_path, daemon):
    monkeypatch.setenv("EXECUTOR_TIMEOUT", "10")
    # The sandbox restricts open() in the function's process, and a forked child inherits that.
    monkeypatch.setattr(local_executor, "_disable_unwanted_imports", lambda func: None)
    beat_path = tmp_path / "beat"

    result = run_in_sandbox(leave_process_running, {"beat_path": str(beat_path), "daemon": daemon})

    assert result == (True, "returned")
    beats = beat_path.stat().st_size
    time.sleep(1)
    assert beat_path.stat().st_size == beats


def print_and_return():
    sys.stdout.write("printed by the function")
    return "returned"


@pytest.mark.skipif(not local_executor.is_sandbox_supported(), reason="Needs the fork start method")
def test_output_printed_by_the_function_is_written(capfd):
    succeeded, result = run_in_sandbox(print_and_return, {})

    assert (succeeded, result) == (True, "returned")
    assert "printed by the function" in capfd.readouterr().out


def test_unpicklable_result_reports_the_pickling_error():
    def unpicklable_result():
        return lambda: None

    succeeded, result = run_in_sandbox(unpicklable_result, {})

    assert not succeeded
    assert "pickle" in result.lower()


def write_partial_result_frame(sender):
    # The length header promises 100 bytes and only 7 follow, so the reader hits EOF mid-frame.
    os.write(sender.fileno(), struct.pack("!i", 100) + b"partial")


def write_partial_result_frame_and_exit(sender):
    write_partial_result_frame(sender)
    os._exit(0)


def write_partial_result_frame_and_get_killed(sender):
    write_partial_result_frame(sender)
    os.kill(os.getpid(), signal.SIGKILL)


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        (
            write_partial_result_frame_and_exit,
            "exited with code 0, but its result could not be read: OSError",
        ),
        (write_partial_result_frame_and_get_killed, "terminated with a signal 9."),
    ],
    ids=["exit", "killed"],
)
@pytest.mark.skipif(not local_executor.is_sandbox_supported(), reason="Needs the fork start method")
def test_partial_result_is_reported_with_how_the_process_ended(target, expected):
    ctx = multiprocessing.get_context("fork")
    receiver, sender = ctx.Pipe(duplex=False)
    process = ctx.Process(target=target, args=(sender,))
    process.start()
    sender.close()

    succeeded, result = local_executor._receive_result(receiver, process)

    assert process.exitcode is not None
    assert not succeeded
    assert expected in result


def fail_to_unpickle(error_type):
    raise error_type("cannot rebuild this object")


class UnpicklableInParent:
    def __init__(self, error_type):
        self.error_type = error_type

    def __reduce__(self):
        return fail_to_unpickle, (self.error_type,)


@pytest.mark.parametrize("error_type", [ValueError, EOFError])
def test_result_that_cannot_be_unpickled_is_reported_as_unreadable(error_type):
    def unreadable_result():
        return UnpicklableInParent(error_type)

    succeeded, result = run_in_sandbox(unreadable_result, {})

    assert not succeeded
    assert (
        f"exited with code 0, but its result could not be read: "
        f"{error_type.__name__}: cannot rebuild this object" in result
    )


def test_process_exiting_without_result_reports_its_exit_code():
    def exit_process():
        import os

        os._exit(3)

    succeeded, result = run_in_sandbox(exit_process, {})

    assert not succeeded
    assert "exited with code 3" in result


def read_memory_limit():
    import resource

    return resource.getrlimit(resource.RLIMIT_AS)


def test_memory_limit_is_not_applied_when_address_space_size_is_unknown(
    monkeypatch, tmp_path, caplog
):
    resource = pytest.importorskip("resource")
    monkeypatch.setattr(local_executor, "_STATM_PATH", str(tmp_path / "missing"))
    original_limits = resource.getrlimit(resource.RLIMIT_AS)
    limited_resources = []

    with (
        monkeypatch.context() as patched,
        caplog.at_level(logging.INFO, logger=local_executor.__name__),
    ):
        patched.setattr(
            local_executor.resource,
            "setrlimit",
            lambda limited_resource, limits: limited_resources.append(limited_resource),
        )
        local_executor._limit_resources(cpu_time_limit=resource.RLIM_INFINITY, memory_limit=1)
    succeeded, result = run_in_sandbox(read_memory_limit, {})

    assert "cannot read the current address space size" in caplog.text
    assert resource.RLIMIT_AS not in limited_resources
    assert succeeded, result
    assert result == original_limits


@linux_only
def test_lower_existing_memory_limit_is_not_raised(monkeypatch):
    import resource

    monkeypatch.setenv("EXECUTOR_MAX_MEMORY_LIMIT", "1000")
    original_limits = resource.getrlimit(resource.RLIMIT_AS)
    lower_soft_limit = local_executor._address_space_in_use() + 300 * MB
    resource.setrlimit(resource.RLIMIT_AS, (lower_soft_limit, original_limits[1]))
    try:
        succeeded, result = run_in_sandbox(read_memory_limit, {})
    finally:
        resource.setrlimit(resource.RLIMIT_AS, original_limits)

    assert succeeded, result
    assert result == (lower_soft_limit, lower_soft_limit)


@pytest.fixture(params=[True, False], ids=["preloaded", "not_preloaded"])
def library_loaded_in_parent(request, monkeypatch):
    def prepare(module_name: str):
        if request.param:
            importlib.import_module(module_name)
        else:
            monkeypatch.delitem(sys.modules, module_name, raising=False)

    return prepare


LIBRARY_CASES = [
    pytest.param(mean_of, {"values": [1, 2, 3, 4]}, "statistics", 2.5, id="statistics"),
    pytest.param(decorated_mean_of, {"values": [1, 2, 3, 4]}, "statistics", 2.5, id="decorated"),
    pytest.param(
        functools.partial(mean_of, values=[1, 2, 3, 4]), {}, "statistics", 2.5, id="partial"
    ),
    pytest.param(gzip_round_trip, {"text": "uc"}, "gzip", "uc", id="gzip"),
]


@pytest.mark.parametrize(("func", "params", "module_name", "expected"), LIBRARY_CASES)
def test_function_can_import_library_that_imports_restricted_modules(
    func, params, module_name, expected, library_loaded_in_parent
):
    library_loaded_in_parent(module_name)
    succeeded, result = run_in_sandbox(func, params)
    assert succeeded, result
    assert result == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(("func", "params", "module_name", "expected"), LIBRARY_CASES)
async def test_function_can_import_library_that_imports_restricted_modules_async(
    func, params, module_name, expected, library_loaded_in_parent
):
    library_loaded_in_parent(module_name)
    succeeded, result = await run_in_sandbox_async(func, params)
    assert succeeded, result
    assert result == expected


def test_library_called_by_function_can_open_files(tmp_path, library_loaded_in_parent):
    library_loaded_in_parent("mimetypes")
    mime_types = tmp_path / "mime.types"
    mime_types.write_text("application/x-uctest uctest\n")
    succeeded, result = run_in_sandbox(mime_type_from_file, {"path": str(mime_types)})
    assert succeeded, result
    assert result == "application/x-uctest"


@pytest.mark.parametrize(
    ("func", "message"),
    [
        (dunder_import_function, "The import of module 'sys' is restricted"),
        (from_import_function, "The import of module 'subprocess' is restricted"),
        (nested_import_function, "The import of module 'sys' is restricted"),
        (exec_import_function, "The import of module 'sys' is restricted"),
        (builtins_namespace_import_function, "The import of module 'sys' is restricted"),
        (builtins_namespace_open_function, "is restricted"),
        (main_namespace_import_function, "The import of module 'sys' is restricted"),
        (decorated_import_function, "The import of module 'subprocess' is restricted"),
        (
            functools.partial(restricted_import_with_argument, name="sys"),
            "The import of module 'sys' is restricted",
        ),
    ],
)
def test_restricted_import_by_function_is_blocked(func, message):
    succeeded, result = run_in_sandbox(func, {})
    assert not succeeded
    assert message in result


def test_wrapper_without_wrapped_is_not_looked_through():
    succeeded, result = run_in_sandbox(opaque_decorated_import_function, {})
    assert succeeded, result
    assert result == "subprocess"


def build_function_like_the_client(source: str, name: str):
    namespace = {}
    exec(source, namespace)
    return namespace[name]


def test_function_built_from_source_can_import_library(monkeypatch):
    func = build_function_like_the_client(
        "def mean_of(values):\n    import statistics\n    return statistics.mean(values)\n",
        "mean_of",
    )
    monkeypatch.delitem(sys.modules, "statistics", raising=False)
    succeeded, result = run_in_sandbox(func, {"values": [1, 2]})
    assert succeeded, result
    assert result == 1.5


@pytest.mark.parametrize(
    "body",
    [
        "import sys\n    return sys.version",
        "return open('test.txt').read()",
        "exec(\"__name__ = 'json'\\nimport sys\", {})",
    ],
    ids=["import", "open", "spoofed_module_name"],
)
def test_function_built_from_source_is_still_restricted(body):
    func = build_function_like_the_client(f"def restricted():\n    {body}\n", "restricted")
    succeeded, result = run_in_sandbox(func, {})
    assert not succeeded
    assert "is restricted" in result
