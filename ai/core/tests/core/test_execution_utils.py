from decimal import Decimal

import pytest

from unitycatalog.ai.core.utils.execution_utils import load_function_from_string


def test_load_function_default_registration():
    func_str = """
def add_numbers(a: int, b: int) -> int:
    \"\"\"Adds two numbers.\"\"\"
    return a + b
"""
    test_namespace = {}
    func = load_function_from_string(func_str, register_function=True, namespace=test_namespace)
    assert callable(func)
    assert func.__name__ == "add_numbers"
    assert "add_numbers" in test_namespace
    assert test_namespace["add_numbers"] is func
    assert func(2, 3) == 5


def test_load_function_no_registration():
    func_str = """
def multiply_numbers(a: int, b: int) -> int:
    \"\"\"Multiplies two numbers.\"\"\"
    return a * b
"""
    globals().pop("multiply_numbers", None)

    func = load_function_from_string(func_str, register_function=False)
    assert callable(func)
    assert func.__name__ == "multiply_numbers"
    assert globals().get("multiply_numbers") is None
    assert func(3, 4) == 12


def test_load_function_invalid_string():
    invalid_str = "This is not a function definition"
    with pytest.raises(ValueError, match="Function definition not found in the provided string."):
        load_function_from_string(invalid_str)


def test_load_function_ast_name_extraction():
    func_str = """
def greet(name: str) -> str:
    \"\"\"Greet someone.\"\"\"
    return f"Hello, {name}!"
"""
    globals().pop("greet", None)
    func = load_function_from_string(func_str, register_function=False)
    assert func.__name__ == "greet"
    assert func("Alice") == "Hello, Alice!"
    assert globals().get("greet") is None


@pytest.mark.parametrize("register_function", [True, False])
def test_load_function_with_module_level_import(register_function):
    func_str = """
from decimal import Decimal

def one() -> Decimal:
    return Decimal(1)
"""
    test_namespace = {}
    func = load_function_from_string(
        func_str, register_function=register_function, namespace=test_namespace
    )
    assert func() == Decimal(1)
    assert "Decimal" not in test_namespace
    if register_function:
        assert test_namespace["one"] is func
    else:
        assert "one" not in test_namespace


@pytest.mark.parametrize("register_function", [True, False])
def test_load_function_with_module_level_helper_and_namespace_binding(register_function):
    func_str = """
from decimal import Decimal

def scaled_one() -> Decimal:
    return _helper() * scale

def _helper() -> Decimal:
    return Decimal(1)
"""
    test_namespace = {"scale": Decimal("2")}
    func = load_function_from_string(
        func_str, register_function=register_function, namespace=test_namespace
    )
    assert func() == Decimal("2")
    assert "Decimal" not in test_namespace
    assert "_helper" not in test_namespace
    if register_function:
        assert test_namespace["scaled_one"] is func
    else:
        assert "scaled_one" not in test_namespace


@pytest.mark.parametrize("register_function", [True, False])
def test_load_function_self_recursion(register_function):
    ns = {}
    func = load_function_from_string(
        "def fact(n: int) -> int:\n    return 1 if n <= 1 else n * fact(n - 1)\n",
        register_function=register_function,
        namespace=ns,
    )
    assert func(5) == 120
    assert "__builtins__" not in ns


def test_load_function_live_fallback_namespace():
    ns = {}
    load_function_from_string(
        "def caller() -> int:\n    return callee() + 1\n",
        register_function=True,
        namespace=ns,
    )
    load_function_from_string(
        "def callee() -> int:\n    return 41\n",
        register_function=True,
        namespace=ns,
    )
    assert ns["caller"]() == 42

    rebind_ns = {"scale": 2}
    scaled = load_function_from_string(
        "def scaled(value: int) -> int:\n    return value * scale\n",
        register_function=False,
        namespace=rebind_ns,
    )
    assert scaled(3) == 6
    rebind_ns["scale"] = 10
    assert scaled(3) == 30

    global_ns = {"counter": 0}
    inc = load_function_from_string(
        "def inc() -> int:\n    global counter\n    counter += 1\n    return counter\n",
        register_function=False,
        namespace=global_ns,
    )
    assert inc() == 1
    assert inc() == 2
    assert global_ns["counter"] == 0

    restricted_ns = {"__builtins__": {"len": len}}
    ok_func = load_function_from_string(
        "def check_len(items):\n    return len(items)\n",
        register_function=False,
        namespace=restricted_ns,
    )
    bad_func = load_function_from_string(
        "def call_abs(x):\n    return abs(x)\n",
        register_function=False,
        namespace=restricted_ns,
    )
    assert ok_func([1, 2]) == 2
    with pytest.raises(NameError):
        bad_func(-1)


def test_load_function_recursion_uses_rebound_name():
    ns = {}
    fib = load_function_from_string(
        "def fib(n: int) -> int:\n    return n if n < 2 else fib(n - 1) + fib(n - 2)\n",
        register_function=True,
        namespace=ns,
    )
    calls = []

    def counting(n):
        calls.append(n)
        return fib(n)

    ns["fib"] = counting
    assert fib(5) == 5
    assert len(calls) == 14


def test_load_function_default_namespace_metadata_and_isolation():
    import unitycatalog.ai.core.utils.execution_utils as execution_utils

    before = set(vars(execution_utils))
    func = load_function_from_string(
        "import fractions\n\ndef half(x: int) -> float:\n    return float(fractions.Fraction(x, 2))\n"
    )

    assert func(3) == 1.5
    assert func.__module__ == "unitycatalog.ai.core.utils.execution_utils"
    assert set(vars(execution_utils)) == before


def test_load_function_named_like_a_module_name_does_not_break_later_loads():
    import unitycatalog.ai.core.utils.execution_utils as execution_utils

    load_function_from_string("def compile(x):\n    return x\n")
    other = load_function_from_string("def other(x):\n    return x + 1\n")

    assert other(1) == 2
    assert "compile" not in vars(execution_utils)


@pytest.mark.parametrize("register_function", [True, False])
def test_load_function_recursion_works_in_the_default_namespace(register_function):
    fact = load_function_from_string(
        "def fact(n):\n    return 1 if n <= 1 else n * fact(n - 1)\n",
        register_function=register_function,
    )

    assert fact(5) == 120


def test_functions_loaded_without_a_namespace_do_not_see_each_other():
    load_function_from_string("def b():\n    return 1\n")
    a = load_function_from_string("def a():\n    return b()\n")

    with pytest.raises(NameError):
        a()


def test_load_function_module_level_code_reads_namespace():
    ns = {"BASE": 10}
    func = load_function_from_string(
        "OFFSET = BASE + 1\n\ndef add_offset(x: int) -> int:\n    return x + OFFSET\n",
        register_function=False,
        namespace=ns,
    )
    assert func(1) == 12
    assert "OFFSET" not in ns
