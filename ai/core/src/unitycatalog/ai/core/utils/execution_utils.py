import ast
import logging
from enum import Enum

_logger = logging.getLogger(__name__)


class ExecutionMode(str, Enum):
    LOCAL = "local"
    SANDBOX = "sandbox"

    def __str__(self) -> str:
        return self.value

    @classmethod
    def validate(cls, value: str) -> "ExecutionMode":
        try:
            return cls(value)
        except ValueError as e:
            raise ValueError(
                f"Invalid execution mode '{value}'. Allowed values are: {', '.join([mode.value for mode in cls])}"
            ) from e


class ExecutionModeDatabricks(str, Enum):
    SERVERLESS = "serverless"
    LOCAL = "local"

    def __str__(self) -> str:
        return self.value

    @classmethod
    def validate(cls, value: str) -> "ExecutionModeDatabricks":
        try:
            if value == cls.LOCAL.value:
                _logger.warning(
                    "You are running in 'local' execution mode, which is intended only for development and debugging. "
                    "For production, please switch to 'serverless' execution mode. Before deploying, create a client "
                    "using 'serverless' mode to validate your code's behavior and ensure full compatibility."
                )
            return cls(value)
        except ValueError as e:
            raise ValueError(
                f"Execution mode '{value}' is not valid. "
                f"Allowed values are: {', '.join(mode.value for mode in cls)}"
            ) from e


class _ExecNamespace(dict):
    """Execution globals where reads by subscript, `in` and `get` fall through to
    the fallback namespace; iteration and `copy()` see only locally written names."""

    def __init__(self, fallback: dict):
        super().__init__()
        self._fallback = fallback
        # CPython reads these from the globals dict directly, skipping __missing__.
        for key in ("__builtins__", "__name__", "__package__", "__spec__"):
            if key in fallback:
                self[key] = fallback[key]

    def __missing__(self, key):
        return self._fallback[key]

    def __contains__(self, key):
        return super().__contains__(key) or key in self._fallback

    def get(self, key, default=None):
        if super().__contains__(key):
            return super().__getitem__(key)
        return self._fallback.get(key, default)


def load_function_from_string(
    func_def_str: str, register_function: bool = True, namespace: dict = None
) -> callable:
    """
    Convert a function definition string into a callable using the ast module.

    This function parses the string into an AST, finds the first function definition,
    compiles the AST into a code object, executes it in a private namespace whose reads fall through to `namespace`
    while its writes (module-level names and `global` assignments) stay private,
    and optionally registers the function in `namespace`.

    Example usage:

    With default global registration (does not work in interactive environments):
    ```python
    func_str = '''
    def multiply_numbers(a: int, b: int) -> int:
        \"\"\"
        Multiplies two numbers.
            Args:
                a (int): first number.
                b (int): second number.
        \"\"\"
        return a * b
    '''
    function_def = load_function_from_string(func_str, register_function=True)
    multiply_numbers(a=2, b=4)  # returns 8
    ```

    With default global registration in an interactive environment (i.e. Jupyter):
    ```python
    func_str = '''
    def multiply_numbers(a: int, b: int) -> int:
        \"\"\"
        Multiplies two numbers.
            Args:
                a (int): first number.
                b (int): second number.
        \"\"\"
        return a * b
    '''

    function_def = load_function_from_string(func_str, register_function=True)

    globals()["multiply_numbers"] = (
        function_def  # directly applying to globals outside of the callable is required for Jupyter
    )

    multiply_numbers(a=2, b=4)  # returns 8
    ```

    With custom namespace:
    ```python
    from types import SimpleNamespace

    func_str = '''
    def multiply_numbers_with_constant(a: int, b: int) -> int:
        \"\"\"
        Multiplies two numbers with a constant.
            Args:
                a (int): first number.
                b (int): second number.
        \"\"\"
        return a * b * c
    '''

    scoped_namespace = {
        "__builtins__": __builtins__,
        "c": 42,
    }
    c = 100  # this will not be used in the function
    load_function_from_string(func_str, register_function=True, namespace=scoped_namespace)

    scoped_ns = SimpleNamespace(**scoped_namespace)

    scoped_ns.multiply_numbers_with_constant(a=2, b=3)  # returns 252
    ```

    With no registration and direct usage of the aliased function object:
    ```python
    func_str = '''
    def multiply_numbers(a: int, b: int) -> int:
        \"\"\"
        Multiplies two numbers.
            Args:
                a (int): first number.
                b (int): second number.
        \"\"\"
        return a * b
    '''

    function_def = load_function_from_string(func_str, register_function=False)

    function_def(a=3, b=4)  # returns 12
    ```

    Args:
        func_def_str: A string containing a valid Python function definition.
        register_function: If True, registers the function in either the specified
            `namespace` entry or, if `namespace` is not specified, the global namespace.
            If False, the function is not registered and is only accessible via the
            returned callable function object.
        namespace: Optional dictionary the function reads unresolved globals from, live, at
            call time. Defaults to this module's globals. Names the loaded source defines or
            assigns with `global` are not written back to it.

    Returns:
        callable: The function object created from the string.
    """

    namespace = namespace if namespace is not None else globals()

    function_error = "Function definition not found in the provided string."

    try:
        module_ast = ast.parse(func_def_str)
    except SyntaxError as e:
        raise ValueError(function_error) from e

    func_def_node = None
    for node in module_ast.body:
        if isinstance(node, ast.FunctionDef):
            func_def_node = node
            break
    if func_def_node is None:
        raise ValueError(function_error)

    func_name = func_def_node.name
    code_obj = compile(module_ast, filename="<ast>", mode="exec")
    # Use one dict as both globals and locals so module-level names resolve through
    # __globals__; fall back to namespace for live reads without writing module names or
    # __builtins__ back into it.
    exec_namespace = _ExecNamespace(namespace)
    exec(code_obj, exec_namespace, exec_namespace)
    func_obj = exec_namespace[func_name]

    if register_function:
        namespace[func_name] = func_obj
        # Resolve the function's own name through namespace so later rebindings are seen.
        del exec_namespace[func_name]
    return func_obj
