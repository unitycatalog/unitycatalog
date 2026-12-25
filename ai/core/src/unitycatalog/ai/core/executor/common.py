DISALLOWED_MODULES = {
    "sys",
    "subprocess",
    "ctypes",
    "socket",
    "importlib",
    "pickle",
    "marshal",
    "shutil",
}
MB_CONVERSION = 1024 * 1024

TIMEOUT_ERROR_MESSAGE = (
    "The function execution has timed out and has been canceled due to excessive resource consumption.\n"
    "There are two timeout conditions to consider:\n"
    "\t1. You can increase the CPU execution timeout by setting "
    "the environment variable EXECUTOR_MAX_CPU_TIME_LIMIT. The default value is 10 seconds.\n"
    "\t2. You can increase the wall-clock time limit by setting the environment variable "
    "EXECUTOR_TIMEOUT. The default value is 20 seconds.\n"
)

NO_OUTPUT_MESSAGE = (
    "The function execution has completed, but no output was produced. "
    "This may indicate that the function did not return a value or that an error occurred "
    "without being captured. Check the function implementation by calling the `get_function_source` client API. "
    "Alternatively, to directly fetch a usable callable for direct local execution, utilize the `get_function_as_callable` client API."
)

OPEN_DISALLOWED_MESSAGE = (
    "The use of the 'open' function is restricted within the local sandbox executor for safety reasons. "
    "This is to prevent the execution of potentially dangerous code or access to sensitive system resources. "
    "If you need to read or write files within your function, utilize a different execution mode in your function client."
)

IMPORT_DISALLOWED_MESSAGE = (
    "You may not use this module within the local sandbox executor for safety reasons. "
    "This is to prevent the execution of potentially dangerous code or access to sensitive system resources. "
    "Set a different execution mode in your function client in order to execute this function."
)


TERMINATED_MESSAGE_TEMPLATE = (
    "The function execution has been terminated with a signal {signal_num}. "
    "This likely indicates that the function exceeded its resource limits "
    "(CPU execution time or exceeded its virtual memory cgroup allocation). "
    "You can adjust the following environment variables to increase the limits if "
    "you are certain that your function is behaving as expected:\n"
    "\t1. EXECUTOR_MAX_CPU_TIME_LIMIT: Maximum CPU execution time limit for the executor "
    "measured in CPU seconds (total CPU execution time, not wall-clock time).\n"
    "\t2. EXECUTOR_MAX_MEMORY_LIMIT: Maximum virtual memory, measured in MB, "
    "{memory_limit_scope}. "
    "The default value is 100 MB. Note that this restriction is only applicable to Linux environments "
    "and has no functional use in Mac OSX or Windows.\n"
)

SANDBOX_MEMORY_LIMIT_SCOPE = (
    "that the function can allocate on top of the address space the sandbox process inherits"
)
LOCAL_MEMORY_LIMIT_SCOPE = (
    "of the whole function execution process, the Python interpreter and its imports included"
)

EXITED_WITHOUT_RESULT_MESSAGE_TEMPLATE = (
    "The function execution process exited with code {exit_code} before it could report a result. "
    "This can happen when the function exits the process itself, or when the process runs out of "
    "memory while reporting its result or error. If the function needs more memory, increase the "
    "EXECUTOR_MAX_MEMORY_LIMIT environment variable. Errors raised by the function are normally "
    "reported as its result, so a traceback may appear on the standard error output of the "
    "process only when it could not send its result.\n"
)

UNREADABLE_RESULT_MESSAGE_TEMPLATE = (
    "The function execution process exited with code {exit_code}, but its result could not be "
    "read: {error}\n"
)

IMPORT_DISALLOWED_MESSAGE_TEMPLATE = (
    "The import of module '{module_name}' is restricted. {import_disallowed_message}"
)

SANDBOX_UNSUPPORTED_MESSAGE = (
    "The 'sandbox' execution mode runs functions in a forked subprocess, but the 'fork' start "
    "method is not available on this platform (for example, Windows). "
    "Set execution_mode='local' in your function client to execute functions in the current "
    "process, without sandbox restrictions."
)


def no_result_error_message(
    exit_code: int | None, read_error: str | None, memory_limit_scope: str, detail: str = ""
) -> str:
    """
    Returns the error message for a function execution process that ended without a usable result.

    Args:
        exit_code: The exit code of the process. A negative value is the signal that terminated it.
        read_error: Why the result could not be read, or None when the process reported nothing.
        memory_limit_scope: What EXECUTOR_MAX_MEMORY_LIMIT covers in the executor
            that ran the process.
        detail: Text to append to the message, unless a signal terminated the process.

    Returns:
        The error message.
    """
    if exit_code is not None and exit_code < 0:
        return TERMINATED_MESSAGE_TEMPLATE.format(
            signal_num=-exit_code, memory_limit_scope=memory_limit_scope
        )
    if read_error is not None:
        message = UNREADABLE_RESULT_MESSAGE_TEMPLATE.format(exit_code=exit_code, error=read_error)
    else:
        message = EXITED_WITHOUT_RESULT_MESSAGE_TEMPLATE.format(exit_code=exit_code)
    return message + detail
