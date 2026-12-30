import asyncio
import concurrent.futures
import contextvars
import threading
from typing import Any, Callable, Coroutine


def run_on_new_thread(
    function: Callable[[], Any], name: str = "unitycatalog-client"
) -> concurrent.futures.Future:
    """
    Runs `function` on a thread of its own rather than on an executor, whose workers may all be
    busy.
    """
    future = concurrent.futures.Future()
    # A running future can't be cancelled, so cancelling a caller that waits for it doesn't make
    # the result below fail to set.
    future.set_running_or_notify_cancel()

    def run():
        try:
            future.set_result(function())
        except BaseException as e:
            future.set_exception(e)

    threading.Thread(target=run, name=name, daemon=True).start()
    return future


def call_off_running_loop(function: Callable[[], Any], name: str = "unitycatalog-sync-call") -> Any:
    """
    Calls `function` and returns its result. When an event loop is running on this thread, as in
    a Jupyter kernel, an async web handler or an async agent framework, it is called on a thread
    of its own with a copy of the caller's context, and this call waits for it, so that it can
    run an event loop of its own, for example with `asyncio.run`. Neither the caller's loop nor
    the `asyncio` module is patched, so this works on any event loop implementation, uvloop
    included.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return function()
    context = contextvars.copy_context()
    return run_on_new_thread(lambda: context.run(function), name=name).result()


def run_coroutine_sync(coroutine: Coroutine[Any, Any, Any]) -> Any:
    """
    Runs `coroutine` to completion with `asyncio.run` and returns its result, from sync code on
    any thread, also one whose event loop is running (see `call_off_running_loop`).
    """
    return call_off_running_loop(lambda: asyncio.run(coroutine))
