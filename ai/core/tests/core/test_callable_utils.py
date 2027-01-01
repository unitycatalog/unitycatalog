import ast
import builtins
import datetime
import decimal
import functools
import importlib.util
import inspect
import re
import sys
import textwrap
import warnings
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple, Union

import pytest

from unitycatalog.ai.core.types import Variant
from unitycatalog.ai.core.utils.callable_utils import (
    ServiceCredential,
    _parse_routine_definition,
    _parse_sql_data_type,
    construct_credentials_statement,
    construct_dependency_statement,
    construct_secrets_statement,
    defined_function_name,
    dynamically_construct_python_function,
    extract_function_metadata,
    format_default_value,
    generate_sql_function_body,
    generate_wrapped_sql_function_body,
    generated_function_name,
    get_callable_definition,
)
from unitycatalog.ai.core.utils.callable_utils_oss import generate_function_info
from unitycatalog.ai.core.utils.execution_utils import load_function_from_string
from unitycatalog.ai.core.utils.function_processing_utils import (
    process_function_parameter_defaults,
)
from unitycatalog.ai.core.utils.type_utils import SQL_TYPE_TO_PYTHON_TYPE_MAPPING
from unitycatalog.ai.test_utils.function_utils import (
    ASYNC_FUNCTION_ERROR,
    ASYNC_WRAPPER_ERROR,
    async_int_func,
    async_int_func_partial,
    async_int_gen,
    run_sync,
)
from unitycatalog.ai.test_utils.function_utils_oss import generate_function_info_with_params_oss
from unitycatalog.client.models import FunctionInfo, FunctionParameterInfo, FunctionParameterInfos

# ---------------------------
# Tests for Simple Functions and Docstrings
# ---------------------------


def test_simple_function_no_docstring():
    def simple_func(a: int, b: int) -> int:
        """
        Simple addition
        Args:
            a: Parameter a
            b: Parameter b
        """
        return a + b

    sql_body = generate_sql_function_body(simple_func, "test_catalog", "test_schema", True)

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`simple_func`(a LONG COMMENT 'Parameter a', b LONG COMMENT 'Parameter b')
RETURNS LONG
LANGUAGE PYTHON
COMMENT 'Simple addition'
AS $$
    return a + b
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_multiline_docstring():
    def multiline_docstring_func(a: int, b: int) -> str:
        """
        A function with a multiline docstring.

        This docstring spans multiple lines and
        describes the function in detail.

        Args:
            a: The first number
            b: The second number

        Returns:
            str: The string representation of the sum of a and b
        """
        return str(a + b)

    sql_body = generate_sql_function_body(multiline_docstring_func, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`multiline_docstring_func`(a LONG COMMENT 'The first number', b LONG COMMENT 'The second number')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with a multiline docstring. This docstring spans multiple lines and describes the function in detail.'
AS $$
    return str(a + b)
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_detailed_docstring():
    def detailed_func(a: int, b: int) -> int:
        """
        A detailed function example.

        Args:
            a: The first number
            b: The second number

        Returns:
            int: The sum of a and b

        Raises:
            ValueError: If a or b are negative
        """
        if a < 0 or b < 0:
            raise ValueError("Both numbers must be non-negative")
        return a + b

    sql_body = generate_sql_function_body(detailed_func, "test_catalog", "test_schema", True)

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`detailed_func`(a LONG COMMENT 'The first number', b LONG COMMENT 'The second number')
RETURNS LONG
LANGUAGE PYTHON
COMMENT 'A detailed function example.'
AS $$
    if a < 0 or b < 0:
        raise ValueError("Both numbers must be non-negative")
    return a + b
$$;
"""
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_google_docstring():
    def my_function(a: int, b: str) -> float:
        """
        This function adds the length of a string to an integer.

        Args:
            a (int): The integer to add to.
            b (str): The string to get the length of.

        Returns:
            float: The sum of the integer and the length of the string.
        """
        return a + len(b)

    sql_body = generate_sql_function_body(my_function, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`my_function`(a LONG COMMENT 'The integer to add to.', b STRING COMMENT 'The string to get the length of.')
RETURNS DOUBLE
LANGUAGE PYTHON
COMMENT 'This function adds the length of a string to an integer.'
AS $$
    return a + len(b)
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_multiline_argument_description():
    def my_multiline_arg_function(a: int, b: str) -> str:
        """
        This function has a multi-line argument list.

        Args:
            a: The first argument, which is an integer.
               The integer is guaranteed to be positive.
            b: The second argument, which is a string.
               The string should be more than 100 characters long.

        Returns:
            str: A string that concatenates the integer and string.
        """
        return f"{a}-{b}"

    sql_body = generate_sql_function_body(
        my_multiline_arg_function, "test_catalog", "test_schema", True
    )

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`my_multiline_arg_function`(a LONG COMMENT 'The first argument, which is an integer. The integer is guaranteed to be positive.', b STRING COMMENT 'The second argument, which is a string. The string should be more than 100 characters long.')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'This function has a multi-line argument list.'
AS $$
    return f"{a}-{b}"
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_extra_docstring_params_ignored():
    def func_with_extra_param_in_docstring(a: int) -> str:
        """
        A function with extra parameter in docstring.

        Args:
            a: The first argument
            b: An extra parameter not in function signature

        Returns:
            str: The string representation of the first argument
        """
        return str(a)

    # We expect the generated SQL to ignore 'b' since it's not in the function signature
    with pytest.warns(
        UserWarning,
        match="The following parameters are documented in the docstring but not present in the function signature: b",
    ) as record:
        sql_body = generate_sql_function_body(
            func_with_extra_param_in_docstring, "test_catalog", "test_schema"
        )

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_extra_param_in_docstring`(a LONG COMMENT 'The first argument')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with extra parameter in docstring.'
AS $$
    return str(a)
$$;
    """

    assert sql_body.strip() == expected_sql.strip()

    assert len(record) == 1


# ---------------------------
# Tests for environment dependency specifications
# ---------------------------


def test_environment_dependencies_formatting():
    def func_with_env_deps(a: int) -> str:
        """
        A function that requires specific environment dependencies.

        Args:
            a: An integer

        Returns:
            str: A string representation of the integer
        """
        return str(a)

    sql_body = generate_sql_function_body(
        func_with_env_deps, "test_catalog", "test_schema", True, ["numpy", "pandas"]
    )

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_with_env_deps`(a LONG COMMENT 'An integer')
RETURNS STRING
LANGUAGE PYTHON
ENVIRONMENT (dependencies = '["numpy", "pandas"]', environment_version = 'None')
COMMENT 'A function that requires specific environment dependencies.'
AS $$
    return str(a)
$$;
    """

    assert sql_body.strip() == expected_sql.strip()


def test_environment_dependencies_formatting_env_specified():
    def func_with_env_deps(a: int) -> str:
        """
        A function that requires specific environment dependencies.

        Args:
            a: An integer

        Returns:
            str: A string representation of the integer
        """
        return str(a)

    sql_body = generate_sql_function_body(
        func_with_env_deps, "test_catalog", "test_schema", True, ["numpy", "pandas"], "1"
    )

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_with_env_deps`(a LONG COMMENT 'An integer')
RETURNS STRING
LANGUAGE PYTHON
ENVIRONMENT (dependencies = '["numpy", "pandas"]', environment_version = '1')
COMMENT 'A function that requires specific environment dependencies.'
AS $$
    return str(a)
$$;
    """

    assert sql_body.strip() == expected_sql.strip()


def test_environment_version_formatting_no_deps():
    def func_with_env_deps(a: int) -> str:
        """
        A function that requires specific environment dependencies.

        Args:
            a: An integer

        Returns:
            str: A string representation of the integer
        """
        return str(a)

    sql_body = generate_sql_function_body(
        func_with_env_deps, "test_catalog", "test_schema", True, environment_version="1"
    )

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_with_env_deps`(a LONG COMMENT 'An integer')
RETURNS STRING
LANGUAGE PYTHON
ENVIRONMENT (environment_version = '1')
COMMENT 'A function that requires specific environment dependencies.'
AS $$
    return str(a)
$$;
    """

    assert sql_body.strip() == expected_sql.strip()


# ---------------------------
# Tests for Nested Functions and Classes
# ---------------------------


def test_function_with_nested():
    def outer_func(x: int, y: int) -> str:
        """
        A function that demonstrates nested functions.

        Args:
            x: The x parameter
            y: The y parameter

        Returns:
            str: A string representation of the sum of x and y
        """

        def inner_func(a: int) -> int:
            return a + y

        return str(inner_func(x))

    sql_body = generate_sql_function_body(outer_func, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`outer_func`(x LONG COMMENT 'The x parameter', y LONG COMMENT 'The y parameter')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that demonstrates nested functions.'
AS $$
    def inner_func(a: int) -> int:
        return a + y

    return str(inner_func(x))
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_multiline_string_literal():
    def render_letter(name: str) -> str:
        """
        Renders a letter.

        Args:
            name: the recipient
        """
        template = """Dear {name},
Thanks.
"""
        return template.format(name=name)

    sql_body = generate_sql_function_body(render_letter, "test_catalog", "test_schema")

    expected_sql = '''
CREATE FUNCTION `test_catalog`.`test_schema`.`render_letter`(name STRING COMMENT 'the recipient')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'Renders a letter.'
AS $$
    template = """Dear {name},
Thanks.
"""
    return template.format(name=name)
$$;
    '''
    assert sql_body.strip() == expected_sql.strip()


def test_two_space_function_with_multiline_string_literal():
    # fmt: off
    def render_note(name: str) -> str:
      """
      Renders a note.

      Args:
          name: the recipient
      """
      note = """Hi {name},
Bye.
"""
      return note.format(name=name)
    # fmt: on

    sql_body = generate_sql_function_body(render_note, "test_catalog", "test_schema")
    body = sql_body.split("AS $$\n")[1].split("\n$$;")[0]
    function_info = FunctionInfo(
        name="render_note",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="name", type_text="STRING", type_name="STRING", type_json="", position=0
                )
            ]
        ),
        full_data_type="STRING",
        routine_body="EXTERNAL",
        routine_definition=body,
    )
    namespace = {}

    exec(get_callable_definition(function_info), namespace)

    assert body == '    note = """Hi {name},\nBye.\n"""\n    return note.format(name=name)'
    assert namespace["render_note"]("Bo") == "Hi Bo,\nBye.\n"


@pytest.mark.parametrize(
    "build_definition", [get_callable_definition, dynamically_construct_python_function]
)
@pytest.mark.parametrize("keyword_name", ["return", "class"])
def test_keyword_function_name_gets_prefix(build_definition, keyword_name):
    function_info = FunctionInfo(
        name=keyword_name,
        input_params=FunctionParameterInfos(parameters=[]),
        full_data_type="STRING",
        routine_body="EXTERNAL",
        routine_definition='    return "ok"',
    )
    namespace = {}

    definition = build_definition(function_info)
    exec(definition, namespace)

    assert f"def _uc_{keyword_name}(" in definition
    assert namespace[f"_uc_{keyword_name}"]() == "ok"


@pytest.mark.parametrize(
    "build_definition", [get_callable_definition, dynamically_construct_python_function]
)
def test_builtin_function_name_used_by_body_reaches_the_builtin(build_definition):
    function_info = FunctionInfo(
        name="sum",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="values",
                    type_text="array<int>",
                    type_name="ARRAY",
                    type_json="",
                    position=0,
                )
            ]
        ),
        full_data_type="INT",
        routine_body="EXTERNAL",
        routine_definition="    return sum(values)",
    )
    namespace = {}

    definition = build_definition(function_info)
    exec(definition, namespace)
    def_name = next(
        node.name for node in ast.parse(definition).body if isinstance(node, ast.FunctionDef)
    )

    assert namespace[def_name]([1, 2, 3]) == 6


_BUILD_DEFINITIONS = pytest.mark.parametrize(
    "build_definition", [get_callable_definition, dynamically_construct_python_function]
)


def _function_info_named(name, body, parameters=("values",)):
    return FunctionInfo(
        name=name,
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name=parameter,
                    type_text="array<int>",
                    type_name="ARRAY",
                    type_json="",
                    position=position,
                )
                for position, parameter in enumerate(parameters)
            ]
        ),
        full_data_type="INT",
        routine_body="EXTERNAL",
        routine_definition=body,
    )


def _run_definition(build_definition, function_info, *args, **kwargs):
    """Returns the def name of the definition and the result of calling that function."""
    definition = build_definition(function_info)
    namespace = {}
    exec(definition, namespace)
    return defined_function_name(definition), namespace[defined_function_name(definition)](
        *args, **kwargs
    )


@_BUILD_DEFINITIONS
@pytest.mark.parametrize(
    ("body", "parameters", "kwargs", "expected_name", "expected_result"),
    [
        ("    return 1", (), {}, "sum", 1),
        ("    return sum", ("sum",), {"sum": 5}, "sum", 5),
        ("    sum = 3\n    return sum", (), {}, "sum", 3),
        ("    return v.sum", ("v",), {"v": SimpleNamespace(sum=4)}, "sum", 4),
        ("    return (lambda: sum([1, 2]))()", (), {}, "_uc_sum", 3),
        ("    def inner():\n        return sum([1, 2])\n    return inner()", (), {}, "_uc_sum", 3),
        ("    return [sum([i]) for i in range(3)]", (), {}, "_uc_sum", [0, 1, 2]),
        (
            "    class Holder:\n        total = sum([1, 2])\n    return Holder.total",
            (),
            {},
            "_uc_sum",
            3,
        ),
        ("    global sum\n    sum = 2\n    return 1", (), {}, "_uc_sum", 1),
    ],
)
def test_builtin_function_name_is_renamed_only_when_the_body_reads_the_builtin(
    build_definition, body, parameters, kwargs, expected_name, expected_result
):
    function_info = _function_info_named("sum", body, parameters)

    def_name, result = _run_definition(build_definition, function_info, **kwargs)

    assert (def_name, result) == (expected_name, expected_result)


@_BUILD_DEFINITIONS
def test_function_named_like_a_builtin_keeps_its_name_attribute_when_not_renamed(build_definition):
    namespace = {}
    exec(build_definition(_function_info_named("sum", "    return 1", ())), namespace)

    assert namespace["sum"].__name__ == "sum"


@_BUILD_DEFINITIONS
def test_recursion_on_a_name_that_is_not_a_builtin_still_works(build_definition):
    function_info = _function_info_named(
        "fact", "    return 1 if n <= 1 else n * fact(n - 1)", ("n",)
    )

    assert _run_definition(build_definition, function_info, n=5) == ("fact", 120)


@_BUILD_DEFINITIONS
def test_recursion_on_a_dunder_name_that_python_accepts_still_works(build_definition):
    function_info = _function_info_named(
        "__fact__", "    return 1 if n <= 1 else n * __fact__(n - 1)", ("n",)
    )

    assert _run_definition(build_definition, function_info, n=5) == ("__fact__", 120)


@_BUILD_DEFINITIONS
@pytest.mark.parametrize(
    ("name", "called_as", "expected_name"),
    [
        ("__all__", "__all__", "_uc___all__"),
        ("__annotations__", "__annotations__", "_uc___annotations__"),
        ("__class__", "__class__", "_uc___class__"),
        ("ﬁ", "fi", "_uc_fi"),
    ],
)
def test_recursion_on_a_renamed_name_that_python_can_read_still_works(
    build_definition, name, called_as, expected_name
):
    function_info = _function_info_named(
        name, f"    return 1 if n <= 1 else n * {called_as}(n - 1)", ("n",)
    )

    assert _run_definition(build_definition, function_info, n=5) == (expected_name, 120)


@_BUILD_DEFINITIONS
@pytest.mark.parametrize(
    ("body", "parameters", "kwargs", "expected"),
    [
        ("    return 1", (), {}, 1),
        ("    return __all__", ("__all__",), {"__all__": 5}, 5),
        ("    __all__ = 3\n    return __all__", (), {}, 3),
    ],
)
def test_renamed_name_that_the_body_does_not_read_as_a_global_adds_no_alias(
    build_definition, body, parameters, kwargs, expected
):
    function_info = _function_info_named("__all__", body, parameters)

    definition = build_definition(function_info)

    assert "globals().get(" not in definition
    assert _run_definition(build_definition, function_info, **kwargs) == ("_uc___all__", expected)


@_BUILD_DEFINITIONS
@pytest.mark.parametrize("name", ["__file__", "__builtins__", "__name__"])
def test_body_that_reads_a_name_the_namespace_defines_keeps_reading_the_namespace(
    build_definition, name
):
    function_info = _function_info_named(name, f"    return {name}", ())

    definition = build_definition(function_info)
    value = builtins if name == "__builtins__" else "value from the namespace"
    namespace = {name: value}
    exec(definition, namespace)

    assert "globals().get(" not in definition
    assert namespace[f"_uc_{name}"]() is value


@_BUILD_DEFINITIONS
@pytest.mark.parametrize(
    ("name", "body", "key", "value"),
    [
        (
            "__annotations__",
            "    return __annotations__['answer']",
            "__annotations__",
            {"answer": 1},
        ),
        ("ﬁ", "    return fi", "fi", "helper value"),
    ],
)
def test_renamed_function_reads_a_name_the_namespace_already_binds(
    build_definition, name, body, key, value
):
    definition = build_definition(_function_info_named(name, body, ()))
    namespace = {key: value}
    exec(definition, namespace)

    result = namespace[defined_function_name(definition)]()

    assert result == (value["answer"] if key == "__annotations__" else value)


@_BUILD_DEFINITIONS
@pytest.mark.parametrize(
    ("body", "parameters", "kwargs"),
    [
        ("    _uc___all__ = 7\n    return 1 if n <= 1 else n * __all__(n - 1)", ("n",), {"n": 1}),
        (
            "    return 1 if n <= 1 else n * __all__(n - 1)",
            ("n", "_uc___all__"),
            {"n": 1, "_uc___all__": 7},
        ),
        ("    globals = 7\n    return 1 if n <= 1 else n * __all__(n - 1)", ("n",), {"n": 1}),
    ],
)
def test_body_that_binds_a_name_the_alias_needs_still_starts(
    build_definition, body, parameters, kwargs
):
    function_info = _function_info_named("__all__", body, parameters)

    definition = build_definition(function_info)
    namespace = {}
    exec(definition, namespace)

    assert namespace["_uc___all__"](**kwargs) == 1


@_BUILD_DEFINITIONS
def test_builtin_function_name_with_a_body_that_does_not_compile_keeps_its_name(
    build_definition,
):
    definition = build_definition(_function_info_named("sum", "    return (", ()))

    assert "def sum(" in definition


@_BUILD_DEFINITIONS
@pytest.mark.parametrize(
    ("name", "expected_name"),
    [
        ("my-func", "_uc_my_func"),
        ("a@b", "_uc_a_b"),
        ("1st", "_uc_1st"),
        ("__debug__", "_uc___debug__"),
        ("__builtins__", "_uc___builtins__"),
        ("ﬁ", "_uc_fi"),
        ("__name__", "_uc___name__"),
        ("__package__", "_uc___package__"),
        ("__spec__", "_uc___spec__"),
        ("__loader__", "_uc___loader__"),
        ("__doc__", "_uc___doc__"),
        ("__file__", "_uc___file__"),
        ("__cached__", "_uc___cached__"),
        ("__path__", "_uc___path__"),
        ("__all__", "_uc___all__"),
        ("__annotations__", "_uc___annotations__"),
        ("__dict__", "_uc___dict__"),
        ("__class__", "_uc___class__"),
        ("__getattr__", "_uc___getattr__"),
        ("__dir__", "_uc___dir__"),
    ],
)
def test_unsafe_function_name_gets_a_prefixed_symbol_that_runs(
    build_definition, name, expected_name
):
    function_info = _function_info_named(name, '    return "ok"', ())

    assert _run_definition(build_definition, function_info) == (expected_name, "ok")


@_BUILD_DEFINITIONS
def test_fullwidth_builtin_function_name_does_not_shadow_the_builtin(build_definition):
    function_info = _function_info_named("ｓｕｍ", "    return sum(values)")

    assert _run_definition(build_definition, function_info, [1, 2, 3]) == ("_uc_sum", 6)


@pytest.mark.parametrize(
    "name", ["sum", "return", "class", "my-func", "a@b", "1st", "__debug__", "__builtins__", "ﬁ"]
)
def test_both_generators_write_the_same_def_name(name):
    function_info = _function_info_named(name, "    return sum(values)")

    assert defined_function_name(get_callable_definition(function_info)) == defined_function_name(
        dynamically_construct_python_function(function_info)
    )


def test_generated_function_name_prefixes_only_names_that_python_cannot_use():
    assert generated_function_name("return") == "_uc_return"
    assert generated_function_name("sum") == "sum"
    assert generated_function_name("match") == "match"


def test_defined_function_name_reads_the_def_after_signature_imports():
    function_info = FunctionInfo(
        name="return",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="day", type_text="date", type_name="DATE", type_json="", position=0
                )
            ]
        ),
        full_data_type="STRING",
        routine_body="EXTERNAL",
        routine_definition='    return "ok"',
    )
    definition = dynamically_construct_python_function(function_info)

    assert definition.startswith("import datetime")
    assert defined_function_name(definition) == "_uc_return"


def test_defined_function_name_rejects_source_that_does_not_parse():
    with pytest.raises(ValueError, match="^Invalid Python source code$"):
        defined_function_name("def (:")


def test_defined_function_name_rejects_source_without_a_function():
    with pytest.raises(
        ValueError, match="^No function definition found in the provided source code.$"
    ):
        defined_function_name("x = 1")


def stored_letter(name: str) -> str:
    """
    Renders a letter.

    Args:
        name: the recipient
    """
    template = """Dear {name},
Thanks.
"""
    return template.format(name=name)


def stored_query(name: str) -> str:
    """
    Renders a query.

    Args:
        name: the table
    """
    query = """
        SELECT *
        FROM {name}
    """
    return query.format(name=name)


@pytest.mark.parametrize(
    ("func", "stored_body"),
    [
        (
            stored_letter,
            '    template = """Dear {name},\nThanks.\n"""\n    return template.format(name=name)',
        ),
        (
            stored_query,
            'query = """\n    SELECT *\n    FROM {name}\n"""\nreturn query.format(name=name)',
        ),
    ],
)
def test_stored_body_layout_of_top_level_function(func, stored_body):
    assert generate_function_info(func).routine_definition == stored_body


# fmt: off
def noted_join(name: str) -> str:
    """
    Joins two names.

    Args:
        name: the name
    """
    """A note,
not part of the result."""
    return """a
    b""".join([name, name])


def noted_join_fstring(name: str) -> str:
    """
    Joins two names.

    Args:
        name: the name
    """
    f"""A note about {name},
not part of the result."""
    return f"""a
    b""".join([name, name])
# fmt: on


@pytest.mark.parametrize(
    ("func", "stored_body"),
    [
        (
            noted_join,
            '    """A note,\nnot part of the result."""\n    return """a\n    b""".join([name, name])',
        ),
        (
            noted_join_fstring,
            '    f"""A note about {name},\nnot part of the result."""\n'
            '    return f"""a\n    b""".join([name, name])',
        ),
    ],
)
def test_string_statement_keeps_its_lines_as_written(func, stored_body):
    assert generate_function_info(func).routine_definition == stored_body


def generated_body(func, writer):
    if writer == "oss":
        return generate_function_info(func).routine_definition
    sql_body = generate_sql_function_body(func, "test_catalog", "test_schema")
    return sql_body.split("AS $$\n")[1].split("\n$$;")[0]


@pytest.mark.parametrize(
    "build_definition", [get_callable_definition, dynamically_construct_python_function]
)
@pytest.mark.parametrize("writer", ["oss", "databricks"])
@pytest.mark.parametrize(
    "docstring_line",
    [
        "content\n    indented",
        "    content",
        "      content\n  more",
        "            content\n                more",
        "\t" * 9 + "tabbed",
    ],
)
def test_nested_function_docstring_keeps_its_value(
    build_definition, writer, docstring_line, tmp_path
):
    module_path = tmp_path / "nested_docstring_module.py"
    module_path.write_text(
        "def nested_docstring() -> str:\n"
        '    """Returns the docstring of a nested function."""\n'
        "    def helper():\n"
        '        """Summary.\n'
        f"{docstring_line}\n"
        '        """\n'
        "    return helper.__doc__\n"
    )
    spec = importlib.util.spec_from_file_location("nested_docstring_module", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    nested_docstring = module.nested_docstring
    function_info = FunctionInfo(
        name="nested_docstring",
        input_params=FunctionParameterInfos(parameters=[]),
        full_data_type="STRING",
        routine_body="EXTERNAL",
        routine_definition=generated_body(nested_docstring, writer),
    )
    namespace = {}

    exec(build_definition(function_info), namespace)

    assert namespace["nested_docstring"]() == nested_docstring()


INSPECT_STOPS_AT_COLUMN_0_BACKSLASH = pytest.mark.skipif(
    sys.version_info < (3, 12),
    reason="inspect.getsource stops at a backslash line at column 0 before Python 3.12",
)


@pytest.mark.parametrize(
    "build_definition", [get_callable_definition, dynamically_construct_python_function]
)
@pytest.mark.parametrize("writer", ["oss", "databricks"])
@pytest.mark.parametrize(
    "body",
    [
        pytest.param(
            "    y = '''a\n  b'''\n\\\n    return y",
            marks=INSPECT_STOPS_AT_COLUMN_0_BACKSLASH,
            id="column-0-backslash-line",
        ),
        pytest.param(
            "    y = '''a\n  b'''\n    if y:\n\\\n        return y\n    return ''",
            marks=INSPECT_STOPS_AT_COLUMN_0_BACKSLASH,
            id="column-0-backslash-line-in-a-block",
        ),
        pytest.param(
            "    \\\n        y = '''a\n  b'''\n    return y", id="indented-backslash-line"
        ),
    ],
)
def test_statement_after_a_backslash_line_keeps_its_block(build_definition, writer, body, tmp_path):
    module_path = tmp_path / "backslash_module.py"
    module_path.write_text(f'def backslash_line() -> str:\n    """Returns a string."""\n{body}\n')
    spec = importlib.util.spec_from_file_location("backslash_module", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    function_info = FunctionInfo(
        name="backslash_line",
        input_params=FunctionParameterInfos(parameters=[]),
        full_data_type="STRING",
        routine_body="EXTERNAL",
        routine_definition=generated_body(module.backslash_line, writer),
    )
    namespace = {}

    exec(build_definition(function_info), namespace)

    assert namespace["backslash_line"]() == "a\n  b"


def test_stored_body_that_does_not_tokenize_is_indented_line_by_line(caplog):
    function_info = FunctionInfo(
        name="broken",
        input_params=FunctionParameterInfos(parameters=[]),
        full_data_type="STRING",
        routine_body="EXTERNAL",
        routine_definition='x = (1,\n    2\nreturn """a\n  b',
    )

    with caplog.at_level("DEBUG", logger="unitycatalog.ai.core.utils.code_layout"):
        definition = get_callable_definition(function_info)

    assert definition == 'def broken():\n    x = (1,\n        2\n    return """a\n      b\n'
    assert [
        (record.levelname, record.getMessage().split(": ")[0])
        for record in caplog.records
        if record.name == "unitycatalog.ai.core.utils.code_layout"
    ] == [("WARNING", "Laying out code that does not tokenize without string lines")]


STORED_BODY_CASES = [
    # OSS body of a string at column 0.
    (
        '    template = """Dear {name},\nThanks.\n"""\n    return template.format(name=name)',
        "Dear Bo,\nThanks.\n",
    ),
    # OSS body of a string indented like the code, with an empty line inside the string.
    (
        'template = """Dear {name},\n\n    Thanks.\n"""\nreturn template.format(name=name)',
        "Dear Bo,\n\n        Thanks.\n    ",
    ),
    # OSS body of a string indented like the code.
    (
        'template = """Dear {name},\n    Thanks.\n"""\nreturn template.format(name=name)',
        "Dear Bo,\n        Thanks.\n    ",
    ),
    # Databricks body of a string indented like the code.
    (
        '    template = """Dear {name},\n        Thanks.\n    """\n    return template.format(name=name)',
        "Dear Bo,\n        Thanks.\n    ",
    ),
    # Databricks body of a string at column 0, with string lines indented like the body.
    (
        '        template = """Dear {name},\n    Thanks.\n    """\n        return template.format(name=name)',
        "Dear Bo,\nThanks.\n",
    ),
    # Body written by hand, with a string line left of where the shift would move it.
    (
        '        template = """Dear {name},\nThanks."""\n        return template.format(name=name)',
        "Dear Bo,\nThanks.",
    ),
    # OSS body of a nested function, with string lines at different columns left of the code.
    (
        '        query = """\nSELECT *\n    FROM {name}\n"""\n        return query.format(name=name)',
        "\nSELECT *\n    FROM Bo\n",
    ),
    # Body whose only nested block is 8 columns deep, under a comment indented by 4.
    (
        'if name:\n    # greet\n        return "Dear " + name\nreturn ""',
        "Dear Bo",
    ),
    # Body whose only nested block is 8 columns deep, after a string line indented by 4.
    (
        'note = """Dear\n    {name}"""\nif name:\n        return note.format(name=name)\nreturn ""',
        "Dear\n        Bo",
    ),
    # Body written by hand with a tab margin.
    ("\tnote = '''Dear\n\t{name}'''\n\treturn note.format(name=name)", "Dear\n\tBo"),
    # Body written by hand whose first statement starts with a line continuation.
    ('\\\n    if name:\n    return "Dear " + name', "Dear Bo"),
]


@pytest.mark.parametrize(
    "build_definition", [get_callable_definition, dynamically_construct_python_function]
)
@pytest.mark.parametrize(("stored_body", "expected"), STORED_BODY_CASES)
def test_multiline_string_literal_survives_stored_body(build_definition, stored_body, expected):
    function_info = FunctionInfo(
        name="render_letter",
        input_params=FunctionParameterInfos(
            parameters=[
                FunctionParameterInfo(
                    name="name", type_text="STRING", type_name="STRING", type_json="", position=0
                )
            ]
        ),
        full_data_type="STRING",
        routine_body="EXTERNAL",
        routine_definition=stored_body,
    )
    namespace = {}

    exec(build_definition(function_info), namespace)

    assert namespace["render_letter"]("Bo") == expected


def test_function_with_class():
    def func_with_class(a: int) -> str:
        """
        A function that defines a class inside.

        Args:
            a: The parameter a

        Returns:
            str: A string representation of the object created
        """

        class Example:
            def __init__(self, val: int):
                self.val = val

            def double(self) -> int:
                return self.val * 2

        obj = Example(a)
        return str(obj.double())

    sql_body = generate_sql_function_body(func_with_class, "test_catalog", "test_schema", True)

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_with_class`(a LONG COMMENT 'The parameter a')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that defines a class inside.'
AS $$
    class Example:
        def __init__(self, val: int):
            self.val = val

        def double(self) -> int:
            return self.val * 2

    obj = Example(a)
    return str(obj.double())
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_lambda():
    def lambda_func(x: int) -> str:
        """
        A function with a lambda expression.

        Args:
            x: The input value

        Returns:
            str: A string representation of the lambda result
        """
        square = lambda a: a * a
        return str(square(x))

    sql_body = generate_sql_function_body(lambda_func, "test_catalog", "test_schema", True)

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`lambda_func`(x LONG COMMENT 'The input value')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with a lambda expression.'
AS $$
    square = lambda a: a * a
    return str(square(x))
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_heavily_nested_structure():
    def func_with_heavily_nested(a: List[Dict[str, List[Dict[str, int]]]]) -> str:
        """
        A function that accepts a heavily nested structure of lists and dictionaries.

        Args:
            a: A list of dictionaries where the key is a string and the value is a list of dictionaries
               with string keys and integer values.

        Returns:
            str: A string representation of the nested structure
        """
        return str(a)

    sql_body = generate_sql_function_body(func_with_heavily_nested, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_heavily_nested`(a ARRAY<MAP<STRING, ARRAY<MAP<STRING, LONG>>>> COMMENT 'A list of dictionaries where the key is a string and the value is a list of dictionaries with string keys and integer values.')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that accepts a heavily nested structure of lists and dictionaries.'
AS $$
    return str(a)
$$;
    """

    assert sql_body.strip() == expected_sql.strip()


# ---------------------------
# Tests for Decorators
# ---------------------------


def test_function_with_decorator():
    @staticmethod
    def decorated_func(a: int, b: int) -> int:
        """
        A static method decorated function.

        Args:
            a: First integer
            b: Second integer

        Returns:
            int: Sum of a and b
        """
        return a + b

    sql_body = generate_sql_function_body(decorated_func, "test_catalog", "test_schema", True)

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`decorated_func`(a LONG COMMENT 'First integer', b LONG COMMENT 'Second integer')
RETURNS LONG
LANGUAGE PYTHON
COMMENT 'A static method decorated function.'
AS $$
    return a + b
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


# ---------------------------
# Tests for Error Handling
# ---------------------------


def test_function_with_try_except():
    def try_except_func(a: int, b: int) -> int:
        """
        A function with try-except block.

        Args:
            a: First number
            b: Second number

        Returns:
            int: Sum of a and b
        """
        try:
            return a + b
        except Exception as e:
            raise ValueError(f"Invalid operation") from e

    sql_body = generate_sql_function_body(try_except_func, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`try_except_func`(a LONG COMMENT 'First number', b LONG COMMENT 'Second number')
RETURNS LONG
LANGUAGE PYTHON
COMMENT 'A function with try-except block.'
AS $$
    try:
        return a + b
    except Exception as e:
        raise ValueError(f"Invalid operation") from e
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_multiple_return_paths():
    def multiple_return_func(a: int) -> str:
        """
        A function with multiple return paths.
        Args:
            a: An integer
        """
        if a > 0:
            return "Positive"
        else:
            return "Negative"

    sql_body = generate_sql_function_body(multiple_return_func, "test_catalog", "test_schema", True)

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`multiple_return_func`(a LONG COMMENT 'An integer')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with multiple return paths.'
AS $$
    if a > 0:
        return "Positive"
    else:
        return "Negative"
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_returning_any():
    def func_returning_any(a: int) -> Any:
        """
        A function that returns Any type.

        Args:
            a: An integer
        """
        return a

    with pytest.raises(
        ValueError,
        match="Error in return type for function 'func_returning_any': typing.Any. 'Any' type is not supported. Please specify a concrete return type.",
    ):
        generate_sql_function_body(func_returning_any, "test_catalog", "test_schema")


def test_function_returning_union():
    def func_returning_union(a: int) -> Union[int, str]:
        """
        A function that returns a Union of int and str.

        Args:
            a: An integer

        Returns:
            Union[int, str]: Either an integer or a string
        """
        if a > 0:
            return a
        return str(a)

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in return type for function 'func_returning_union': typing.Union[int, str]. Union types are not supported in return types."
        ),
    ):
        generate_sql_function_body(func_returning_union, "test_catalog", "test_schema")


# ---------------------------
# Tests for Input Types
# ---------------------------


def test_function_with_list_input():
    def func_with_list(a: List[int]) -> str:
        """
        A function that accepts a list of integers.

        Args:
            a: A list of integers

        Returns:
            str: A string representation of the list
        """
        return str(a)

    sql_body = generate_sql_function_body(func_with_list, "test_catalog", "test_schema", True)

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_with_list`(a ARRAY<LONG> COMMENT 'A list of integers')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that accepts a list of integers.'
AS $$
    return str(a)
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_map_input():
    def func_with_map(a: Dict[str, int]) -> str:
        """
        A function that accepts a map with string keys and integer values.

        Args:
            a: A map with string keys and integer values

        Returns:
            str: A string representation of the map
        """
        return str(a)

    sql_body = generate_sql_function_body(func_with_map, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_map`(a MAP<STRING, LONG> COMMENT 'A map with string keys and integer values')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that accepts a map with string keys and integer values.'
AS $$
    return str(a)
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_dict_list_input():
    def func_with_dict_list(a: Dict[str, List[str]]) -> str:
        """
        A function that accepts a dictionary with string keys and list of string values.

        Args:
            a: A dictionary with string keys and list of string values

        Returns:
            str: A string representation of the dictionary
        """
        return str(a)

    sql_body = generate_sql_function_body(func_with_dict_list, "test_catalog", "test_schema", True)

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_with_dict_list`(a MAP<STRING, ARRAY<STRING>> COMMENT 'A dictionary with string keys and list of string values')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that accepts a dictionary with string keys and list of string values.'
AS $$
    return str(a)
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_list_of_dict_input():
    def func_with_list_of_map(a: List[Dict[str, int]]) -> str:
        """
        A function that accepts a list of maps with string keys and integer values.

        Args:
            a: A list of maps with string keys and integer values

        Returns:
            str: A string representation of the list of maps
        """
        return str(a)

    sql_body = generate_sql_function_body(func_with_list_of_map, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_list_of_map`(a ARRAY<MAP<STRING, LONG>> COMMENT 'A list of maps with string keys and integer values')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that accepts a list of maps with string keys and integer values.'
AS $$
    return str(a)
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_variant_param():
    def func_with_variant(a: Variant) -> str:
        """
        A function that accepts a VARIANT parameter.

        Args:
            a: A variant parameter.

        Returns:
            str: The string representation of the variant.
        """
        return str(a)

    sql_body = generate_sql_function_body(func_with_variant, "test_catalog", "test_schema", True)
    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_with_variant`(a VARIANT COMMENT 'A variant parameter.')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that accepts a VARIANT parameter.'
AS $$
    return str(a)
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_list_of_variant():
    from typing import List

    def func_list_of_variant(a: List[Variant]) -> str:
        """
        A function that accepts a list of VARIANTs.

        Args:
            a: A list of variant values.

        Returns:
            str: The string representation of the list.
        """
        return str(a)

    sql_body = generate_sql_function_body(func_list_of_variant, "test_catalog", "test_schema", True)
    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_list_of_variant`(a ARRAY<VARIANT> COMMENT 'A list of variant values.')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that accepts a list of VARIANTs.'
AS $$
    return str(a)
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_dict_of_variant():
    from typing import Dict

    def func_dict_of_variant(a: Dict[str, Variant]) -> str:
        """
        A function that accepts a dictionary with string keys and VARIANT values.

        Args:
            a: A dictionary of variant values.

        Returns:
            str: The string representation of the dictionary.
        """
        return str(a)

    sql_body = generate_sql_function_body(func_dict_of_variant, "test_catalog", "test_schema", True)
    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_dict_of_variant`(a MAP<STRING, VARIANT> COMMENT 'A dictionary of variant values.')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that accepts a dictionary with string keys and VARIANT values.'
AS $$
    return str(a)
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


# ---------------------------
# Tests for Return Types
# ---------------------------


def test_function_with_list_return():
    def func_with_list_return() -> List[int]:
        """
        A function that returns a list of integers.

        Returns:
            list: A list of integers
        """
        return [1, 2, 3]

    sql_body = generate_sql_function_body(
        func_with_list_return, "test_catalog", "test_schema", True
    )

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_with_list_return`()
RETURNS ARRAY<LONG>
LANGUAGE PYTHON
COMMENT 'A function that returns a list of integers.'
AS $$
    return [1, 2, 3]
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_map_return():
    def func_with_map_return() -> Dict[str, int]:
        """
        A function that returns a map with string keys and integer values.

        Returns:
            dict: A map with string keys and integer values
        """
        return {"a": 1, "b": 2}

    sql_body = generate_sql_function_body(func_with_map_return, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_map_return`()
RETURNS MAP<STRING, LONG>
LANGUAGE PYTHON
COMMENT 'A function that returns a map with string keys and integer values.'
AS $$
    return {"a": 1, "b": 2}
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_complex_return_type():
    def complex_return_func() -> dict:
        """
        A function with a complex return type.

        Returns:
            dict: A dictionary with a string key and a list of integers as value
        """
        return {"numbers": [1, 2, 3]}

    sql_body = generate_sql_function_body(complex_return_func, "test_catalog", "test_schema", True)

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`complex_return_func`()
RETURNS MAP
LANGUAGE PYTHON
COMMENT 'A function with a complex return type.'
AS $$
    return {"numbers": [1, 2, 3]}
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_variant_return():
    def func_variant_return() -> Variant:
        """
        A function that returns a VARIANT.

        Returns:
            Variant: A variant value.
        """
        return {"key": 123}

    sql_body = generate_sql_function_body(func_variant_return, "test_catalog", "test_schema", True)
    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_variant_return`()
RETURNS VARIANT
LANGUAGE PYTHON
COMMENT 'A function that returns a VARIANT.'
AS $$
    return {"key": 123}
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_base_type_names_strip_precision_and_qualifiers():
    def func(
        amount: decimal.Decimal, delta: datetime.timedelta, amounts: List[decimal.Decimal]
    ) -> decimal.Decimal:
        """
        A function with parameterized SQL types.

        Args:
            amount: a decimal
            delta: a duration
            amounts: a list of decimals
        """
        return amount

    def interval_return() -> datetime.timedelta:
        """
        A function that returns a duration.
        """
        return datetime.timedelta(minutes=1)

    metadata = extract_function_metadata(func)

    assert [p["base_type_name"] for p in metadata.parameters] == ["DECIMAL", "INTERVAL", "ARRAY"]
    assert metadata.base_return_type_name == "DECIMAL"
    assert extract_function_metadata(interval_return).base_return_type_name == "INTERVAL"


# ---------------------------
# Tests for Missing or Incomplete Docstrings
# ---------------------------


def test_function_without_docstring():
    """Test that a function without a docstring raises an exception."""

    def func_without_docstring(a: int, b: int) -> int:
        return a + b

    with pytest.raises(
        ValueError,
        match="Function 'func_without_docstring' must have a docstring with a description.",
    ):
        generate_sql_function_body(func_without_docstring, "test_catalog", "test_schema")


def test_function_with_empty_docstring():
    """Test that a function with an empty docstring raises an exception."""

    def func_with_empty_docstring(a: int, b: int) -> int:
        """ """
        return a + b

    with pytest.raises(
        ValueError,
        match="Function 'func_with_empty_docstring' must have a docstring with a description.",
    ):
        generate_sql_function_body(func_with_empty_docstring, "test_catalog", "test_schema")


def test_function_with_docstring_no_description():
    """Test that a function with no description in the docstring raises an exception."""

    def func_with_no_description(a: int, b: int) -> int:
        """
        Args:
            a: First integer.
            b: Second integer.

        Returns:
            int: Sum of a and b.
        """
        return a + b

    with pytest.raises(
        ValueError,
        match="Function description is missing in the docstring. Please provide a function description.",
    ):
        generate_sql_function_body(func_with_no_description, "test_catalog", "test_schema")


# ---------------------------
# Tests for Invalid Types
# ---------------------------


def test_function_with_invalid_list_type():
    def func_with_invalid_list(a: List[Any]) -> str:
        """
        A function that accepts a list of any type.

        Args:
            a: A list of any type

        Returns:
            str: A string representation of the list
        """
        return str(a)

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in parameter 'a': type typing.List[typing.Any] is not supported. Original error: Unsupported Python type: typing.Any is not allowed. Please specify a concrete type."
        ),
    ):
        generate_sql_function_body(func_with_invalid_list, "test_catalog", "test_schema")


def test_function_with_invalid_map_type():
    def func_with_invalid_map(a: Dict[str, Any]) -> str:
        """
        A function that accepts a map with string keys and any values.

        Args:
            a: A map with string keys and any values

        Returns:
            str: A string representation of the map
        """
        return str(a)

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in parameter 'a': type typing.Dict[str, typing.Any] is not supported. Original error: Unsupported Python type: typing.Any is not allowed. Please specify a concrete type."
        ),
    ):
        generate_sql_function_body(func_with_invalid_map, "test_catalog", "test_schema")


def test_function_with_invalid_list_return():
    def func_with_invalid_list_return() -> List[Any]:
        """
        A function that returns a list of any type.

        Returns:
            list: A list of any type
        """
        return [1, "string", True]

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in return type for function 'func_with_invalid_list_return': typing.List[typing.Any]. Unsupported return type: typing.List[typing.Any]."
        ),
    ):
        generate_sql_function_body(func_with_invalid_list_return, "test_catalog", "test_schema")


def test_function_with_invalid_map_return():
    def func_with_invalid_map_return() -> Dict[str, Any]:
        """
        A function that returns a map with string keys and any values.

        Returns:
            dict: A map with string keys and any values
        """
        return {"a": 1, "b": "string"}

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in return type for function 'func_with_invalid_map_return': typing.Dict[str, typing.Any]. Unsupported return type: typing.Dict[str, typing.Any]."
        ),
    ):
        generate_sql_function_body(func_with_invalid_map_return, "test_catalog", "test_schema")


def test_function_with_plain_list_type():
    def func_with_plain_list_type(a: List) -> str:
        """
        A function with a plain List as a parameter type.

        Args:
            a: A plain list without inner types

        Returns:
            str: A string representation of the list
        """
        return str(a)

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in parameter 'a': type typing.List is not supported. Original error: Unsupported Python type: typing.List or typing.Tuple requires an element type."
        ),
    ):
        generate_sql_function_body(func_with_plain_list_type, "test_catalog", "test_schema")


def test_function_with_plain_dict_type():
    def func_with_plain_dict_type(a: Dict) -> str:
        """
        A function with a plain Dict as a parameter type.

        Args:
            a: A plain dict without inner types

        Returns:
            str: A string representation of the dict
        """
        return str(a)

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in parameter 'a': type typing.Dict is not supported. Original error: Unsupported Python type: typing.Dict requires key and value types."
        ),
    ):
        generate_sql_function_body(func_with_plain_dict_type, "test_catalog", "test_schema")


def test_function_with_plain_list_return_type():
    def func_with_plain_list_return() -> List:
        """
        A function with a plain List as a return type.

        Returns:
            list: A plain list without inner types
        """
        return [1, 2, 3]

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in return type for function 'func_with_plain_list_return': typing.List. Please define the inner types, e.g., List[int], Tuple[str, ...], Dict[str, int]."
        ),
    ):
        generate_sql_function_body(func_with_plain_list_return, "test_catalog", "test_schema")


def test_function_with_plain_dict_return_type():
    def func_with_plain_dict_return() -> Dict:
        """
        A function with a plain Dict as a return type.

        Returns:
            dict: A plain dict without inner types
        """
        return {"key": "value"}

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Error in return type for function 'func_with_plain_dict_return': typing.Dict. Please define the inner types, e.g., List[int], Tuple[str, ...], Dict[str, int]."
        ),
    ):
        generate_sql_function_body(func_with_plain_dict_return, "test_catalog", "test_schema")


def test_function_with_unsupported_return_type():
    class CustomType:
        pass

    def unsupported_return_type_func() -> CustomType:
        return CustomType()

    with pytest.raises(ValueError, match="Error in return type"):
        generate_sql_function_body(unsupported_return_type_func, "test_catalog", "test_schema")


def test_function_with_unsupported_param_type():
    def unsupported_param_type_func(a: object) -> str:
        """
        Unsupported type hint

        Args:
            a: An object
        """
        return str(a)

    with pytest.raises(ValueError, match="Error in parameter 'a'"):
        generate_sql_function_body(unsupported_param_type_func, "test_catalog", "test_schema")


def test_function_without_return_type_hints():
    def no_return_type_hint_func(a: int, b: int):
        """
        No return type hint
        Args:
            a: First integer
            b: Second integer
        """
        return a + b

    with pytest.raises(
        ValueError, match="Return type for function 'no_return_type_hint_func' is not defined"
    ):
        generate_sql_function_body(no_return_type_hint_func, "test_catalog", "test_schema")


def test_function_without_arg_type_hints():
    def no_arg_type_hint_func(a, b) -> int:
        """
        No arg type hints

        Args:
            a: First integer
            b: Second integer
        """
        return a + b

    with pytest.raises(ValueError, match="Missing type hint for parameter: a"):
        generate_sql_function_body(no_arg_type_hint_func, "test_catalog", "test_schema")


# ---------------------------
# Tests for Optional Parameters and Defaults
# ---------------------------


def test_function_with_optional_default_values():
    def func_with_optional(a: int, b: int = 10, c: str = "default") -> str:
        """
        A function that demonstrates optional parameters with default values.

        Args:
            a: Required integer.
            b: Optional integer with default 10.
            c: Optional string with default "default".

        Returns:
            str: A concatenated string of the inputs.
        """
        return f"{a}-{b}-{c}"

    sql_body = generate_sql_function_body(func_with_optional, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_optional`(a LONG COMMENT 'Required integer.', b LONG DEFAULT 10 COMMENT 'Optional integer with default 10.', c STRING DEFAULT 'default' COMMENT 'Optional string with default "default".')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that demonstrates optional parameters with default values.'
AS $$
    return f"{a}-{b}-{c}"
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_mixed_required_and_default_values():
    def func_with_mixed(a: int, b: int = 5, c: int = 20) -> int:
        """
        A function with both required and optional parameters.

        Args:
            a: Required parameter.
            b: Optional parameter with default value 5.
            c: Optional parameter with default value 20.

        Returns:
            int: The sum of a, b, and c.
        """
        return a + b + c

    sql_body = generate_sql_function_body(func_with_mixed, "test_catalog", "test_schema", True)

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_with_mixed`(a LONG COMMENT 'Required parameter.', b LONG DEFAULT 5 COMMENT 'Optional parameter with default value 5.', c LONG DEFAULT 20 COMMENT 'Optional parameter with default value 20.')
RETURNS LONG
LANGUAGE PYTHON
COMMENT 'A function with both required and optional parameters.'
AS $$
    return a + b + c
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_default_string_value():
    def func_with_default_str(a: str = "hello") -> str:
        """
        A function with an optional string parameter.

        Args:
            a: Optional string parameter with default value "hello".

        Returns:
            str: The string 'hello' or the input value.
        """
        return a

    sql_body = generate_sql_function_body(func_with_default_str, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_default_str`(a STRING DEFAULT 'hello' COMMENT 'Optional string parameter with default value "hello".')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with an optional string parameter.'
AS $$
    return a
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


@pytest.mark.parametrize(
    ("default", "expected"),
    [
        ("plain", "'plain'"),
        ("", "''"),
        ("don't", "'don\\'t'"),
        ("o'clock", "'o\\'clock'"),
        ("a'b'c", "'a\\'b\\'c'"),
        ("'", "'\\''"),
        ("C:\\path", "'C:\\\\path'"),
        ("a\r\nb\t\x00", "'a\\r\\nb\\t\\u0000'"),
        (None, "NULL"),
        (42, "42"),
        (datetime.date(2024, 1, 15), "'2024-01-15'"),
        (datetime.datetime(2024, 1, 15, 10, 30), "'2024-01-15T10:30:00'"),
        (datetime.datetime(2024, 1, 15, 10, 30, 5, 123456), "'2024-01-15T10:30:05.123456'"),
        (datetime.time(10, 30), "'10:30:00'"),
        (datetime.timedelta(0), "INTERVAL '0 0:0:0.000000' DAY TO SECOND"),
        (datetime.timedelta(hours=1), "INTERVAL '0 1:0:0.000000' DAY TO SECOND"),
        (datetime.timedelta(hours=-1), "INTERVAL '-0 1:0:0.000000' DAY TO SECOND"),
        (
            datetime.timedelta(days=2, hours=3, minutes=4, seconds=5, microseconds=678),
            "INTERVAL '2 3:4:5.000678' DAY TO SECOND",
        ),
        (
            datetime.timedelta(days=-2, hours=-3, microseconds=-1),
            "INTERVAL '-2 3:0:0.000001' DAY TO SECOND",
        ),
        (datetime.timedelta(microseconds=-1), "INTERVAL '-0 0:0:0.000001' DAY TO SECOND"),
        (b"", "X''"),
        (b"\x01", "X'01'"),
        (b"\x01\x02", "X'0102'"),
        (b"\xff\xfe", "X'fffe'"),
        (decimal.Decimal("1.2345E+19"), "12345000000000000000"),
        (decimal.Decimal("12345678901234567890").normalize(), "12345678901234567890"),
        (decimal.Decimal("-1E+3"), "-1000"),
        (decimal.Decimal("1E-18"), "0.000000000000000001"),
        (decimal.Decimal("1.2300"), "1.2300"),
        (decimal.Decimal("-0"), "-0"),
        (1.5, "1.5"),
        (True, "True"),
    ],
)
def test_format_default_value(default, expected):
    assert format_default_value(default) == expected


def test_function_with_default_string_containing_quote():
    def func_with_default_quote(a: str = "don't") -> str:
        """
        A function with an optional string parameter.

        Args:
            a: Optional string parameter whose default contains an apostrophe.

        Returns:
            str: The input value.
        """
        return a

    sql_body = generate_sql_function_body(func_with_default_quote, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_default_quote`(a STRING DEFAULT 'don\\'t' COMMENT 'Optional string parameter whose default contains an apostrophe.')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with an optional string parameter.'
AS $$
    return a
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


CONTROL_CHARACTER_STRING_DEFAULTS = [
    "\n",
    "\r\n",
    "a\tb",
    "\\n",
    "it's\n",
    "\x00",
    "\x001",
    "\x1b[0m",
    "café ✓\n",
]


def _unescape_spark_sql_string(literal: str) -> str:
    # Mirrors Spark's ParserUtils.unescapeSQLString for a single-quoted literal.
    body = literal[1:-1]
    simple = {"0": "\x00", "b": "\b", "n": "\n", "r": "\r", "t": "\t", "Z": "\x1a"}
    out = []
    i = 0
    while i < len(body):
        char = body[i]
        if char != "\\":
            out.append(char)
            i += 1
        elif body[i + 1] == "u" and re.fullmatch(r"[0-9a-fA-F]{4}", body[i + 2 : i + 6]):
            out.append(chr(int(body[i + 2 : i + 6], 16)))
            i += 6
        elif re.fullmatch(r"[0-3][0-7][0-7]", body[i + 1 : i + 4]):
            out.append(chr(int(body[i + 1 : i + 4], 8)))
            i += 4
        else:
            out.append(simple.get(body[i + 1], body[i + 1]))
            i += 2
    return "".join(out)


@pytest.mark.parametrize("default", CONTROL_CHARACTER_STRING_DEFAULTS)
def test_string_default_in_sql_body_is_read_back_by_spark(default):
    def make_func(value: str):
        def func_with_default(a: str = value) -> str:
            """
            A function with an optional string parameter.

            Args:
                a: Optional string parameter.

            Returns:
                str: The input value.
            """
            return a

        return func_with_default

    sql_body = generate_sql_function_body(make_func(default), "test_catalog", "test_schema")
    header = sql_body.strip().split(" COMMENT ", 1)[0]
    literal = re.search(r"DEFAULT ('(?:[^'\\]|\\.)*')$", header).group(1)

    assert _unescape_spark_sql_string(literal) == default


def test_function_with_default_date_and_datetime_values():
    def func_with_default_dates(
        d: datetime.date = datetime.date(2024, 1, 15),
        ts: datetime.datetime = datetime.datetime(2024, 1, 15, 10, 30),
    ) -> str:
        """
        A function with optional date and datetime parameters.

        Args:
            d: Optional date parameter.
            ts: Optional datetime parameter.

        Returns:
            str: A greeting.
        """
        return "hello"

    sql_body = generate_sql_function_body(func_with_default_dates, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_default_dates`(d DATE DEFAULT '2024-01-15' COMMENT 'Optional date parameter.', ts TIMESTAMP DEFAULT '2024-01-15T10:30:00' COMMENT 'Optional datetime parameter.')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with optional date and datetime parameters.'
AS $$
    return "hello"
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_default_timedelta_values():
    def func_with_default_timedeltas(
        pos: datetime.timedelta = datetime.timedelta(hours=1),
        neg: datetime.timedelta = datetime.timedelta(hours=-1),
    ) -> datetime.timedelta:
        """
        A function with optional timedelta parameters.

        Args:
            pos: Optional positive duration parameter.
            neg: Optional negative duration parameter.

        Returns:
            datetime.timedelta: Sum of the two durations.
        """
        return pos + neg

    sql_body = generate_sql_function_body(
        func_with_default_timedeltas, "test_catalog", "test_schema"
    )

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_default_timedeltas`(pos INTERVAL DAY TO SECOND DEFAULT INTERVAL '0 1:0:0.000000' DAY TO SECOND COMMENT 'Optional positive duration parameter.', neg INTERVAL DAY TO SECOND DEFAULT INTERVAL '-0 1:0:0.000000' DAY TO SECOND COMMENT 'Optional negative duration parameter.')
RETURNS INTERVAL DAY TO SECOND
LANGUAGE PYTHON
COMMENT 'A function with optional timedelta parameters.'
AS $$
    return pos + neg
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


@pytest.mark.parametrize(
    ("default", "stored"),
    [
        (datetime.timedelta(0), "INTERVAL '0 0:0:0.000000' DAY TO SECOND"),
        (datetime.timedelta(hours=1), "INTERVAL '0 1:0:0.000000' DAY TO SECOND"),
        (datetime.timedelta(hours=-1), "INTERVAL '-0 1:0:0.000000' DAY TO SECOND"),
        (
            datetime.timedelta(days=2, hours=3, minutes=4, seconds=5, microseconds=678),
            "INTERVAL '2 3:4:5.000678' DAY TO SECOND",
        ),
        (
            datetime.timedelta(days=-1, seconds=-1, microseconds=-1),
            "INTERVAL '-1 0:0:1.000001' DAY TO SECOND",
        ),
    ],
)
def test_timedelta_default_round_trip(default, stored):
    # The formatted default is stored as parameter metadata and parsed back
    # when the function is executed with defaults; the INTERVAL '...' DAY TO SECOND
    # form must parse back to the original timedelta, not stay a raw string.
    def make_func(value: datetime.timedelta):
        def func_with_default(delta: datetime.timedelta = value) -> datetime.timedelta:
            """
            A function with an optional timedelta parameter.

            Args:
                delta: Optional timedelta parameter.

            Returns:
                datetime.timedelta: The input value.
            """
            return delta

        return func_with_default

    definition = generate_function_info(make_func(default))
    assert definition.parameters[0].parameter_default == stored

    function_info = FunctionInfo(
        catalog_name="test_catalog",
        schema_name="test_schema",
        name="func_with_default",
        input_params=FunctionParameterInfos(parameters=definition.parameters),
    )

    result = process_function_parameter_defaults(function_info, {})

    assert result["delta"] == default
    assert isinstance(result["delta"], datetime.timedelta)


def test_function_with_default_bytes_value():
    def func_with_default_bytes(a: bytes = b"\x01\x02") -> bytes:
        """
        A function with an optional bytes parameter.

        Args:
            a: Optional bytes parameter with a default value.

        Returns:
            bytes: The input value.
        """
        return a

    sql_body = generate_sql_function_body(func_with_default_bytes, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_default_bytes`(a BINARY DEFAULT X'0102' COMMENT 'Optional bytes parameter with a default value.')
RETURNS BINARY
LANGUAGE PYTHON
COMMENT 'A function with an optional bytes parameter.'
AS $$
    return a
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_decimal_default_is_written_as_plain_sql_literal():
    def func_with_decimal_default(
        x: decimal.Decimal = decimal.Decimal("12345678901234567890").normalize(),  # noqa: B008
    ) -> decimal.Decimal:
        """
        A function with a decimal default.

        Args:
            x: Decimal parameter.

        Returns:
            decimal.Decimal: The input value.
        """
        return x

    sql_body = generate_sql_function_body(func_with_decimal_default, "test_catalog", "test_schema")

    assert "x DECIMAL(38, 18) DEFAULT 12345678901234567890 COMMENT" in sql_body


@pytest.mark.parametrize(
    ("default", "stored"),
    [
        (b"\x01\x02", "X'0102'"),
        (b"", "X''"),
        (b"\xff\x00", "X'ff00'"),
    ],
)
def test_bytes_default_round_trip(default, stored):
    # The formatted default is stored as parameter metadata and parsed back
    # when the function is executed with defaults; the X'<hex>' form must
    # parse back to the original bytes, not to a string.
    def make_func(value: bytes):
        def func_with_default(a: bytes = value) -> bytes:
            """
            A function with an optional bytes parameter.

            Args:
                a: Optional bytes parameter.

            Returns:
                bytes: The input value.
            """
            return a

        return func_with_default

    definition = generate_function_info(make_func(default))
    assert definition.parameters[0].parameter_default == stored

    function_info = FunctionInfo(
        catalog_name="test_catalog",
        schema_name="test_schema",
        name="func_with_default",
        input_params=FunctionParameterInfos(parameters=definition.parameters),
    )

    result = process_function_parameter_defaults(function_info, {})

    assert result["a"] == default
    assert isinstance(result["a"], bytes)


@pytest.mark.parametrize("default", ["don't", "'", "C:\\path", *CONTROL_CHARACTER_STRING_DEFAULTS])
def test_string_default_round_trip(default):
    # The formatted default stored as parameter metadata must parse back to
    # the original value when the function is executed with defaults.
    def make_func(value: str):
        def func_with_default(a: str = value) -> str:
            """
            A function with an optional string parameter.

            Args:
                a: Optional string parameter.

            Returns:
                str: The input value.
            """
            return a

        return func_with_default

    definition = generate_function_info(make_func(default))
    function_info = FunctionInfo(
        catalog_name="test_catalog",
        schema_name="test_schema",
        name="func_with_default",
        input_params=FunctionParameterInfos(parameters=definition.parameters),
    )

    result = process_function_parameter_defaults(function_info, {})

    assert result["a"] == default


@pytest.mark.parametrize(
    ("annotation", "default", "stored", "parsed"),
    [
        (datetime.date, datetime.date(2024, 1, 15), "'2024-01-15'", "2024-01-15"),
        (
            datetime.datetime,
            datetime.datetime(2024, 1, 15, 10, 30),
            "'2024-01-15T10:30:00'",
            "2024-01-15T10:30:00",
        ),
    ],
)
def test_date_time_default_round_trip(annotation, default, stored, parsed):
    # The formatted default is stored as parameter metadata and parsed back
    # with ast.literal_eval when the function is executed with defaults, so
    # it must be a quoted literal that parses back to the ISO representation.
    def make_func(value, annotation):
        def func_with_default(a=value) -> str:
            """
            A function with an optional parameter.

            Args:
                a: Optional parameter.

            Returns:
                str: The input value.
            """
            return str(a)

        func_with_default.__annotations__["a"] = annotation
        return func_with_default

    definition = generate_function_info(make_func(default, annotation))
    assert definition.parameters[0].parameter_default == stored

    function_info = FunctionInfo(
        catalog_name="test_catalog",
        schema_name="test_schema",
        name="func_with_default",
        input_params=FunctionParameterInfos(parameters=definition.parameters),
    )

    result = process_function_parameter_defaults(function_info, {})

    assert result["a"] == parsed


def test_function_with_default_string_value_using_single_quote():
    def func_with_default_str(a: str = "hello") -> str:
        """
        A function with an optional string parameter.
        Args:
            a: Optional string parameter with default value 'hello'.

        Returns:
            str: The string 'hello' or the input value.
        """
        return a

    sql_body = generate_sql_function_body(
        func_with_default_str, "test_catalog", "test_schema", True
    )

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`func_with_default_str`(a STRING DEFAULT 'hello' COMMENT 'Optional string parameter with default value "hello".')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with an optional string parameter.'
AS $$
    return a
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_default_numeric_and_string():
    def func_with_numeric_and_string(a: int = 5, b: str = "foo") -> str:
        """
        A function with both numeric and string default parameters.

        Args:
            a: Optional integer with default value 5.
            b: Optional string with default value "foo".

        Returns:
            str: A concatenation of the string 'b' repeated 'a' times.
        """
        return b * a

    sql_body = generate_sql_function_body(
        func_with_numeric_and_string, "test_catalog", "test_schema"
    )

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_numeric_and_string`(a LONG DEFAULT 5 COMMENT 'Optional integer with default value 5.', b STRING DEFAULT 'foo' COMMENT 'Optional string with default value "foo".')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with both numeric and string default parameters.'
AS $$
    return b * a
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_optional_parameter():
    def func_with_optional_param(a: Optional[int] = None, b: str = "default") -> str:
        """
        A function with an optional integer parameter and a string parameter.

        Args:
            a: Optional integer parameter, default None.
            b: Optional string parameter, default 'default'.

        Returns:
            str: Concatenated string representation of parameters.
        """
        return f"{a}-{b}"

    sql_body = generate_sql_function_body(func_with_optional_param, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_optional_param`(a LONG DEFAULT NULL COMMENT 'Optional integer parameter, default None.', b STRING DEFAULT 'default' COMMENT 'Optional string parameter, default "default".')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with an optional integer parameter and a string parameter.'
AS $$
    return f"{a}-{b}"
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_function_with_pep604_optional_types():
    def func_with_pep604(a: int | None = None, b: str | None = "default") -> str | None:
        """
        A function using PEP 604 optional types.

        Args:
            a: Optional integer.
            b: Optional string.
        """
        return f"{a}-{b}"

    sql_body = generate_sql_function_body(func_with_pep604, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_pep604`(a LONG DEFAULT NULL COMMENT 'Optional integer.', b STRING DEFAULT 'default' COMMENT 'Optional string.')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function using PEP 604 optional types.'
AS $$
    return f"{a}-{b}"
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


def test_pep604_union_param_rejected():
    def func(a: int | str) -> str:
        """
        Takes a union.

        Args:
            a: An int or a string.
        """
        return str(a)

    with pytest.raises(ValueError, match=re.escape("Unsupported type union: int | str")):
        generate_sql_function_body(func, "test_catalog", "test_schema")


def test_pep604_optional_param_with_mismatched_default():
    def func(a: int | None = "10") -> str:
        """
        Takes an optional integer.

        Args:
            a: An optional integer.
        """
        return str(a)

    with pytest.raises(
        ValueError, match="Default value for parameter 'a' does not match the type hint"
    ):
        generate_sql_function_body(func, "test_catalog", "test_schema")


def test_pep604_union_return_rejected():
    def func(a: int) -> int | str:
        """
        Returns a union.

        Args:
            a: An integer.
        """
        return a

    with pytest.raises(ValueError, match="Union types are not supported in return types."):
        generate_sql_function_body(func, "test_catalog", "test_schema")


# ---------------------------
# Tests for Forbidden Default Types
# ---------------------------


def test_parameter_with_default_list():
    def func_with_default_list(a: List[int] = [1, 2, 3]) -> int:  # noqa: B006
        """
        Function with a default list parameter.

        Args:
            a: The list parameter
        """
        return sum(a)

    with pytest.raises(ValueError, match="Parameter 'a' of type '.*' cannot have a default value."):
        generate_sql_function_body(func_with_default_list, "test_catalog", "test_schema")


def test_parameter_with_default_dict():
    def func_with_default_dict(a: Dict[str, int] = {"one": 1}) -> int:  # noqa: B006
        """
        Function with a default dict parameter.

        Args:
            a: The dictionary parameter
        """
        return a["one"]

    with pytest.raises(ValueError, match="Parameter 'a' of type '.*' cannot have a default value."):
        generate_sql_function_body(func_with_default_dict, "test_catalog", "test_schema")


def test_parameter_with_default_tuple():
    def func_with_default_tuple(a: Tuple[int] = (1, 2)) -> int:
        """
        Function with a default tuple parameter.

        Args:
            a: The tuple parameter
        """
        return sum(a)

    with pytest.raises(ValueError, match="Parameter 'a' of type '.*' cannot have a default value."):
        generate_sql_function_body(func_with_default_tuple, "test_catalog", "test_schema")


# ---------------------------
# Tests for Mismatched Default Types
# ---------------------------


def test_parameter_with_disallowed_scalar_default():
    def func_with_wrong_default(a: int = "10") -> int:
        """
        Function with a wrong type default parameter.

        Args:
            a: The integer parameter
        """
        return a * 2

    with pytest.raises(
        ValueError, match="Default value for parameter 'a' does not match the type hint"
    ):
        generate_sql_function_body(func_with_wrong_default, "test_catalog", "test_schema")


def func_with_widened_types(
    values: Tuple[float, ...],
    maybe_values: List[Optional[float]],
    counts: Dict[str, Optional[int]],
    rate: float = 0,
    factor: Optional[float] = 2,
) -> List[Optional[float]]:
    """
    A function with type hints that Python type checkers accept.

    Args:
        values: The values.
        maybe_values: The values, some missing.
        counts: The counts, some missing.
        rate: The rate.
        factor: The factor.
    """
    return [rate * factor * v for v in values]


def test_function_with_int_float_defaults_variadic_tuple_and_optional_elements():
    sql_body = generate_sql_function_body(func_with_widened_types, "test_catalog", "test_schema")

    assert sql_body.strip().splitlines()[:2] == [
        "CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_widened_types`("
        "values ARRAY<DOUBLE> COMMENT 'The values.', "
        "maybe_values ARRAY<DOUBLE> COMMENT 'The values, some missing.', "
        "counts MAP<STRING, LONG> COMMENT 'The counts, some missing.', "
        "rate DOUBLE DEFAULT 0 COMMENT 'The rate.', "
        "factor DOUBLE DEFAULT 2 COMMENT 'The factor.')",
        "RETURNS ARRAY<DOUBLE>",
    ]


def test_parameter_with_bool_default_for_float_is_rejected():
    def func_with_bool_default(a: float = True) -> float:
        """
        Function with a bool default for a float parameter.

        Args:
            a: The float parameter
        """
        return a

    with pytest.raises(
        ValueError, match="Default value for parameter 'a' does not match the type hint"
    ):
        generate_sql_function_body(func_with_bool_default, "test_catalog", "test_schema")


def test_parameter_with_mixed_tuple_type_names_the_supported_form():
    def func_with_mixed_tuple(a: Tuple[int, str]) -> int:
        """
        Function with a tuple of mixed types.

        Args:
            a: The tuple parameter
        """
        return a[0]

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Expected List[T], Tuple[T] or Tuple[T, ...]; a list or tuple "
            "annotation with more than one element type is not supported."
        ),
    ):
        generate_sql_function_body(func_with_mixed_tuple, "test_catalog", "test_schema")


def test_map_key_that_can_be_none_is_rejected():
    def func_with_optional_key(a: Dict[Optional[str], int]) -> int:
        """
        Function with a nullable map key.

        Args:
            a: The map.
        """
        return len(a)

    def func_with_union_key(a: Dict[str | None, int]) -> int:
        """
        Function with a map key written as a union.

        Args:
            a: The map.
        """
        return len(a)

    for func in (func_with_optional_key, func_with_union_key):
        with pytest.raises(ValueError, match="MAP keys cannot be NULL"):
            generate_sql_function_body(func, "test_catalog", "test_schema")


@pytest.mark.parametrize(
    "hint, cause",
    [
        (List[Union[int, str]], f"Unsupported Python type: {Union[int, str]}"),
        (List[Union[int, str, None]], f"Unsupported Python type: {Union[int, str, None]}"),
        (Dict[str, Union[int, str]], f"Unsupported Python type: {Union[int, str]}"),
        (Tuple[Dict[Optional[str], int], ...], "MAP keys cannot be NULL"),
        (List[Tuple[int, str]], "more than one element type is not supported"),
        (list[int, str], "more than one element type is not supported"),
    ],
)
def test_nested_type_error_names_the_inner_cause(hint, cause):
    def func(a) -> int:
        """
        Function with a nested type that has no SQL type.

        Args:
            a: The parameter.
        """
        return 0

    func.__annotations__["a"] = hint
    with pytest.raises(
        ValueError,
        match=re.escape(f"Error in parameter 'a': type {hint} is not supported. Original error: ")
        + ".*"
        + re.escape(cause),
    ):
        generate_sql_function_body(func, "test_catalog", "test_schema")


def test_map_with_nullable_value_and_nested_optional_elements():
    def func_with_nested_optionals(
        a: Dict[str, Optional[int]], b: Dict[str, List[Optional[int]]]
    ) -> Optional[List[Optional[int]]]:
        """
        Function with nullable map values and nested optional elements.

        Args:
            a: The counts, some missing.
            b: The lists, some missing.
        """
        return None

    sql_body = generate_sql_function_body(func_with_nested_optionals, "test_catalog", "test_schema")
    assert sql_body.strip().splitlines()[0] == (
        "CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_nested_optionals`("
        "a MAP<STRING, LONG> COMMENT 'The counts, some missing.', "
        "b MAP<STRING, ARRAY<LONG>> COMMENT 'The lists, some missing.')"
    )
    assert sql_body.strip().splitlines()[1] == "RETURNS ARRAY<LONG>"


# ---------------------------
# Tests for Forbidden Parameters
# ---------------------------


def test_function_with_self():
    """Test that functions using 'self' raise an exception."""

    def func_with_self(self, a: int) -> int:
        """
        Example function with 'self'.

        Args:
            a: The integer parameter
        """
        return a * 2

    with pytest.raises(
        ValueError, match="Parameter 'self' is not allowed in the function signature"
    ):
        generate_sql_function_body(func_with_self, "test_catalog", "test_schema")


def test_function_with_cls():
    """Test that functions using 'cls' raise an exception."""

    def func_with_cls(cls, a: int) -> int:
        """
        Example function with 'cls'.

        Args:
            a: The integer parameter
        """
        return a + 5

    with pytest.raises(
        ValueError, match="Parameter 'cls' is not allowed in the function signature"
    ):
        generate_sql_function_body(func_with_cls, "test_catalog", "test_schema")


# ---------------------------
# Tests for Forbidden *args and **kwargs
# ---------------------------


def test_function_with_args():
    def func_with_args(*args) -> int:
        """
        Function that incorrectly uses *args.

        Args:
            args: Additional positional arguments
        """
        return sum(args)

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Parameter 'args' is a var-positional (*args) parameter, which is not supported in SQL functions."
        ),
    ):
        generate_sql_function_body(func_with_args, "catalog", "schema")


def test_function_with_kwargs():
    def func_with_kwargs(**kwargs) -> int:
        """
        Function that incorrectly uses **kwargs.

        Args:
            kwargs: Additional keyword arguments
        """
        return sum(kwargs.values())

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Parameter 'kwargs' is a var-keyword (**kwargs) parameter, which is not supported in SQL functions."
        ),
    ):
        generate_sql_function_body(func_with_kwargs, "catalog", "schema")


def test_function_with_mixed_args():
    def func_with_mixed(a: int, *args, **kwargs) -> int:
        """
        Function that incorrectly uses both *args and **kwargs.

        Args:
            a: The first parameter
            args: Additional positional arguments
            kwargs: Additional keyword arguments
        """
        return a + sum(args) + sum(kwargs.values())

    with pytest.raises(
        ValueError,
        match=re.escape(
            "Parameter 'args' is a var-positional (*args) parameter, which is not supported in SQL functions."
        ),
    ):
        generate_sql_function_body(func_with_mixed, "catalog", "schema")


# ---------------------------
# Tests for Indentation Handling
# ---------------------------


def test_function_with_2_space_indentation():
    # fmt: off
    def two_space_indented_func(a: int) -> str:
        """
        A function with 2-space indentation.

        Args:
            a: The parameter

        Returns:
            str: The string representation of the parameter
        """
        
        def nested_func(b: int) -> int:
          return b + a
        
        return str(nested_func(a))
    # fmt: on
    # Generating SQL from the function
    sql_body = generate_sql_function_body(
        two_space_indented_func, "test_catalog", "test_schema", True
    )

    # Expected SQL with 2-space indentation for function body and nested function
    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`two_space_indented_func`(a LONG COMMENT 'The parameter')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function with 2-space indentation.'
AS $$
    def nested_func(b: int) -> int:
      return b + a

    return str(nested_func(a))
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


# ---------------------------
# Tests for Functions with Imports
# ---------------------------


def test_function_with_imports():
    def func_with_import(a: int) -> str:
        """
        A function that imports a module and returns a result.

        Args:
            a: The input parameter

        Returns:
            str: A string representation of a result
        """
        import math

        return str(math.sqrt(a))

    sql_body = generate_sql_function_body(func_with_import, "test_catalog", "test_schema")

    expected_sql = """
CREATE FUNCTION `test_catalog`.`test_schema`.`func_with_import`(a LONG COMMENT 'The input parameter')
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'A function that imports a module and returns a result.'
AS $$
    import math

    return str(math.sqrt(a))
$$;
    """
    assert sql_body.strip() == expected_sql.strip()


# ---------------------------
# Tests for Warning Logic
# ---------------------------


import pytest


def test_warning_extra_params_in_docstring():
    def func_with_extra_doc_params(a: int) -> str:
        """
        Function with extra parameters in docstring.

        Args:
            a: The integer parameter.
            b: Extra parameter not in function signature.

        Returns:
            str: The string representation of 'a'.
        """
        return str(a)

    with pytest.warns(
        UserWarning,
        match="The following parameters are documented in the docstring but not present in the function signature: b",
    ) as record:
        generate_sql_function_body(func_with_extra_doc_params, "test_catalog", "test_schema")

    assert len(record) == 1


def test_warning_missing_params_in_docstring():
    def func_with_missing_doc_params(a: int, b: str) -> str:
        """
        Function with missing parameters in docstring.

        Args:
            a: The integer parameter.

        Returns:
            str: The string representation of 'a' and 'b'.
        """
        return f"{a}-{b}"

    with pytest.warns(
        UserWarning,
        match="The following parameters are present in the function signature but not documented in the docstring: b",
    ) as record:
        generate_sql_function_body(func_with_missing_doc_params, "test_catalog", "test_schema")

    assert len(record) == 1


def test_warning_doc_params_but_no_signature_params():
    def func_with_doc_params_but_no_signature() -> str:
        """
        Function with docstring parameters but no signature parameters.

        Args:
            a: The parameter which does not exist in the signature.

        Returns:
            str: A default string.
        """
        return "default"

    expected_warning_1 = (
        "In function 'func_with_doc_params_but_no_signature': "
        "The following parameters are documented in the docstring but not present in the function signature: a"
    )
    expected_warning_2 = (
        "In function 'func_with_doc_params_but_no_signature': "
        "Docstring defines parameters, but the function has no parameters in its signature."
    )

    combined_match = f"({expected_warning_1})|({expected_warning_2})"

    with pytest.warns(UserWarning, match=combined_match) as record:
        generate_sql_function_body(
            func_with_doc_params_but_no_signature, "test_catalog", "test_schema"
        )

    assert len(record) == 2


def test_warning_signature_params_but_no_doc_params():
    def func_with_signature_params_but_no_doc(a: int, b: int) -> int:
        """
        Function with signature parameters but no docstring parameters.

        Returns:
            int: The sum of 'a' and 'b'.
        """
        return a + b

    expected_warning_1 = (
        "In function 'func_with_signature_params_but_no_doc': "
        "The following parameters are present in the function signature but not documented in the docstring: a, b"
    )
    expected_warning_2 = (
        "In function 'func_with_signature_params_but_no_doc': "
        "Function has parameters in its signature, but the docstring does not document any parameters."
    )

    combined_match = f"({expected_warning_1})|({expected_warning_2})"

    with pytest.warns(UserWarning, match=combined_match) as record:
        generate_sql_function_body(
            func_with_signature_params_but_no_doc, "test_catalog", "test_schema"
        )

    assert len(record) == 2


def test_no_warnings_when_consistent():
    def consistent_func(a: int, b: str) -> str:
        """
        Consistent function.

        Args:
            a: The integer parameter.
            b: The string parameter.

        Returns:
            str: The concatenation of 'a' and 'b'.
        """
        return f"{a}-{b}"

    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        generate_sql_function_body(consistent_func, "test_catalog", "test_schema")

    assert len(record) == 0


class FakeParam:
    def __init__(self, name: str, type_text: str):
        self.name = name
        self.type_text = type_text


# ---------------------------
# Parametrized Tests for Return Type Parsing
# ---------------------------


@pytest.mark.parametrize(
    "input_type, expected",
    [
        ("bigint", SQL_TYPE_TO_PYTHON_TYPE_MAPPING.get("BIGINT", int).__name__),
        ("ARRAY<INT>", "list[int]"),
        ("MAP<STRING, ARRAY<STRING>>", "dict[str, list[str]]"),
        ("MAP<STRING, MAP<STRING, DOUBLE>>", "dict[str, dict[str, float]]"),
        ("MAP<STRING, DECIMAL(38, 18)>", "dict[str, Decimal]"),
        ("DATE", "datetime.date"),
        ("timestamp", "datetime.datetime"),
        ("TIMESTAMP_NTZ", "datetime.datetime"),
        ("TIMESTAMP_LTZ", "datetime.datetime"),
        ("timestamp_ltz", "datetime.datetime"),
        ("DECIMAL(38, 18)", "Decimal"),
        ("decimal(10,2)", "Decimal"),
        ("INTERVAL DAY TO SECOND", "datetime.timedelta"),
        ("interval hour to second", "datetime.timedelta"),
        ("INTERVAL	DAY TO SECOND", "datetime.timedelta"),
        ("STRING	COLLATE UTF8_BINARY", "str"),
        ("INTERVAL YEAR TO MONTH", "str"),
        ("INTERVAL	YEAR TO MONTH", "str"),
        ("interval month", "str"),
        ("INTERVAL YEAR", "str"),
        ("ARRAY<INTERVAL YEAR TO MONTH>", "list[str]"),
        ("INTERVAL", "datetime.timedelta"),
        ("CHAR(5)", "str"),
        ("char(10)", "str"),
        ("VARCHAR(10)", "str"),
        ("varchar(10) collate utf8_binary", "str"),
        ("SMALLINT", "int"),
        ("smallint", "int"),
        ("TINYINT", "int"),
        ("tinyint", "int"),
        ("INTEGER", "int"),
        ("VARIANT", "Variant"),
        ("variant", "Variant"),
        ("ARRAY<VARIANT>", "list[Variant]"),
        ("MAP<VARCHAR(10), SMALLINT>", "dict[str, int]"),
        ("ARRAY<TINYINT>", "list[int]"),
        ("ARRAY<TIMESTAMP_LTZ>", "list[datetime.datetime]"),
        ("STRING COLLATE UTF8_BINARY", "str"),
        ("ARRAY<STRING COLLATE UTF8_LCASE>", "list[str]"),
        ("MAP<STRING, CHAR(3)>", "dict[str, str]"),
        ("ARRAY<TIMESTAMP>", "list[datetime.datetime]"),
        ("ARRAY<DECIMAL(10,2)>", "list[Decimal]"),
        ("map<string,date>", "dict[str, datetime.date]"),
        ("STRUCT<field1:INT, field2:STRING>", "dict"),
    ],
)
def test_parse_full_sql_data_type_for_return_types(input_type: str, expected: str):
    result = _parse_sql_data_type(input_type)
    assert result == expected


# ---------------------------
# Parametrized Tests for Parameter Type Extraction
# ---------------------------


@pytest.mark.parametrize(
    "param_name, type_text, expected",
    [
        (
            "e",
            "ARRAY<STRING>",
            "e: list[str]",
        ),
        (
            "f",
            "MAP<STRING, LONG>",
            "f: dict[str, int]",
        ),
        (
            "h",
            "MAP<STRING, ARRAY<LONG>>",
            "h: dict[str, list[int]]",
        ),
        (
            "i",
            "MAP<STRING, ARRAY<MAP<STRING, ARRAY<LONG>>>>",
            "i: dict[str, list[dict[str, list[int]]]]",
        ),
    ],
)
def test_extract_collection_types(param_name: str, type_text: str, expected: str):
    fake_param = FakeParam(param_name, type_text)
    result = f"{fake_param.name}: {_parse_sql_data_type(fake_param.type_text)}"
    assert result == expected


class DummyParameter:
    def __init__(self, name: str, type_json: str, comment: str):
        self.name = name
        self.type_json = type_json
        self.comment = comment


class DummyInputParams:
    def __init__(self, parameters):
        self.parameters = parameters


class DummyRoutineBody:
    def __init__(self, value: str):
        self.value = value


class DummyFunctionInfo:
    pass


def build_expected_definition(func_name: str, routine_definition: str, comment: str) -> str:
    """
    Given the function name, the raw routine definition, and an overall comment,
    build the complete expected function definition string.

    The expected definition has:
      - A header: "def <func_name>() -> str:" (since full_data_type "STRING" maps to "str")
      - A reconstructed docstring that uses the provided comment and a "Returns:" section
        that shows "str" (the parsed return type).
      - A function body that is normalized by our _parse_routine_definition helper.

    Returns:
        The expected full function definition as a string.
    """
    header = f"def {func_name}() -> str:"
    # Build the docstring.
    wrapped_comment = textwrap.fill(comment.strip(), width=100)
    # Here we assume that if no explicit returns text is stored, we use the parsed type "str".
    wrapped_return = textwrap.fill(
        "str", width=100, initial_indent="    ", subsequent_indent="    "
    )
    doc_lines = [
        wrapped_comment,
        "",
        "Returns:",
        wrapped_return,
    ]
    indented_doc = "\n".join("    " + line for line in doc_lines)
    docstring = f'    """\n{indented_doc}\n    """\n'
    # Use our helper _parse_routine_definition to normalize the routine definition.
    expected_body = _parse_routine_definition(routine_definition)
    expected_def = f"{header}\n{docstring}{expected_body}\n"
    return expected_def


test_cases = [
    # 1. Already properly indented with 4 spaces.
    ("    return a + b", "    return a + b"),
    # 2. Indented with 2 spaces.
    ("  return a + b", "    return a + b"),
    # 3. Nested definition: outer indent 2, nested line indent 6, outer again indent 2.
    (
        "  def _helper(x):\n      return x * 2\n  return _helper(a)",
        "    def _helper(x):\n        return x * 2\n    return _helper(a)",
    ),
    # 4. Inconsistent indentation: first line indent 2, second line flush left, third line indent 4.
    (
        "  line one\nline two\n    line three",
        # Because one nonempty line is flush left, baseline becomes 0, so every nonempty line gets fixed 4-space indent.
        "        line one\n    line two\n            line three",
    ),
    # 5. Contains a blank line; nonempty lines have indents 2 and 4, so baseline = 2.
    ("  line one\n\n    line three\n", "    line one\n\n        line three"),
    # 6. Nested definitions: outer indent 2, inner indent 4, inner's body indent 6, then outer again indent 2.
    (
        "  def outer():\n    def inner():\n      return 1\n    return inner()",
        "    def outer():\n        def inner():\n            return 1\n        return inner()",
    ),
    # 7. Already flush left.
    ("def foo():\n    return 'bar'", "    def foo():\n        return 'bar'"),
    # 8. Trailing whitespace.
    ("    return a + b    \n   ", "    return a + b"),
    # 9. Uses a tab.
    ("\treturn a + b", "    return a + b"),
    # 10. All flush left.
    ("return a + b", "    return a + b"),
    # 11. Lines inside a multi-line string move with the code, and trailing spaces on its
    # opening line are kept.
    (
        '        x = """Dear  \n      Bo\n    """\n        return x',
        '    x = """Dear  \n  Bo\n"""\n    return x',
    ),
    # 12. Comment and continuation lines left of the statements do not set the margin.
    (
        "    x = 1 + \\\n  2\n# note\n    return x",
        "    x = 1 + \\\n    2\n    # note\n    return x",
    ),
]


@pytest.mark.parametrize("input_body, expected_normalized", test_cases)
def test_parse_routine_definition_indentation(input_body, expected_normalized):
    # Expand tabs to spaces
    input_body = "\n".join(line.expandtabs(4) for line in input_body.splitlines())
    result = _parse_routine_definition(input_body)
    assert result == expected_normalized, f"Expected:\n{expected_normalized}\nGot:\n{result}"


@pytest.mark.parametrize("input_body, expected_normalized", test_cases)
def test_dynamically_construct_python_function_indentation(input_body, expected_normalized):
    # Create a dummy FunctionInfo object.
    dummy = DummyFunctionInfo()
    dummy.name = "test_func"
    dummy.input_params = DummyInputParams([])  # No parameters.
    dummy.full_data_type = "STRING"  # Maps to "str"
    dummy.comment = "Test function"
    dummy.routine_body = DummyRoutineBody("EXTERNAL")
    dummy.routine_definition = input_body

    reconstructed = dynamically_construct_python_function(dummy)
    expected_def = build_expected_definition("test_func", input_body, "Test function")
    assert reconstructed == expected_def, f"Expected:\n{expected_def}\nGot:\n{reconstructed}"


@pytest.mark.parametrize(
    ("params", "return_type", "expected_head", "expected_returns"),
    [
        (
            {"day": ("DATE", "date"), "amount": ("DECIMAL(10,2)", "decimal(10,2)")},
            "STRING",
            [
                "import datetime",
                "from decimal import Decimal",
                "",
                "",
                "def test(day: datetime.date, amount: Decimal) -> str:",
            ],
            "str",
        ),
        (
            {"count": ("LONG", "long")},
            "DATE",
            ["import datetime", "", "", "def test(count: int) -> datetime.date:"],
            "datetime.date",
        ),
        (
            {"count": ("LONG", "long")},
            "DECIMAL(10,2)",
            ["from decimal import Decimal", "", "", "def test(count: int) -> Decimal:"],
            "Decimal",
        ),
        ({"count": ("LONG", "long")}, "STRING", ["def test(count: int) -> str:"], "str"),
        (
            {"stamps": ("ARRAY<TIMESTAMP>", "array<timestamp>")},
            "STRING",
            ["import datetime", "", "", "def test(stamps: list[datetime.datetime]) -> str:"],
            "str",
        ),
        ({"code": ("CHAR(5)", "char(5)")}, "CHAR(5)", ["def test(code: str) -> str:"], "str"),
        (
            {"name": ("STRING COLLATE UTF8_BINARY", "string collate utf8_binary")},
            "STRING COLLATE UTF8_LCASE",
            ["def test(name: str) -> str:"],
            "str",
        ),
        (
            {"span": ("INTERVAL YEAR TO MONTH", "interval year to month")},
            "INTERVAL YEAR",
            ["def test(span: str) -> str:"],
            "str",
        ),
    ],
)
def test_reconstructed_source_starts_with_the_imports_its_annotations_need(
    params, return_type, expected_head, expected_returns
):
    function_info = generate_function_info_with_params_oss(
        params, routine_definition="return None", full_data_type=return_type
    )

    source = dynamically_construct_python_function(function_info)
    loaded = load_function_from_string(source, register_function=False)
    namespace = {}
    exec(compile(source, "<source>", "exec"), namespace)

    assert source.splitlines()[: len(expected_head)] == expected_head
    assert loaded(*(None for _ in params)) is None
    assert namespace["test"](*(None for _ in params)) is None
    assert namespace["test"].__doc__.split("Returns:", 1)[1].strip() == expected_returns


@pytest.mark.parametrize(
    ("params", "return_type", "expected_head", "expected_annotations"),
    [
        (
            [("x", "SMALLINT")],
            "SMALLINT",
            ["def test(x: int) -> int:"],
            {"x": int, "return": int},
        ),
        (
            [("x", "TINYINT")],
            "TINYINT",
            ["def test(x: int) -> int:"],
            {"x": int, "return": int},
        ),
        (
            [("x", "INTEGER")],
            "INTEGER",
            ["def test(x: int) -> int:"],
            {"x": int, "return": int},
        ),
        (
            [("x", "VARCHAR(10)")],
            "VARCHAR(10)",
            ["def test(x: str) -> str:"],
            {"x": str, "return": str},
        ),
        (
            [("x", "TIMESTAMP_LTZ")],
            "TIMESTAMP_LTZ",
            ["import datetime", "", "", "def test(x: datetime.datetime) -> datetime.datetime:"],
            {"x": datetime.datetime, "return": datetime.datetime},
        ),
        (
            [("x", "INTERVAL YEAR TO MONTH")],
            "INTERVAL YEAR TO MONTH",
            ["def test(x: str) -> str:"],
            {"x": str, "return": str},
        ),
        (
            [("x", "VARIANT")],
            "VARIANT",
            [
                "from unitycatalog.ai.core.types import Variant",
                "",
                "",
                "def test(x: Variant) -> Variant:",
            ],
            {"x": Variant, "return": Variant},
        ),
        (
            [("day", "DATE"), ("items", "ARRAY<VARIANT>")],
            "STRING",
            [
                "import datetime",
                "",
                "from unitycatalog.ai.core.types import Variant",
                "",
                "",
                "def test(day: datetime.date, items: list[Variant]) -> str:",
            ],
            {"day": datetime.date, "items": list[Variant], "return": str},
        ),
    ],
)
def test_reconstructed_source_loads_variant_sql_aliases_and_year_month_interval(
    params, return_type, expected_head, expected_annotations
):
    function_info = SimpleNamespace(
        name="test",
        comment="A test function.",
        full_data_type=return_type,
        routine_body="EXTERNAL",
        routine_definition="return None",
        input_params=SimpleNamespace(
            parameters=[
                SimpleNamespace(
                    name=name, type_text=type_text, comment=None, parameter_default=None
                )
                for name, type_text in params
            ]
        ),
    )

    source = dynamically_construct_python_function(function_info)
    loaded = load_function_from_string(source, register_function=False)
    namespace = {}
    exec(compile(source, "<source>", "exec"), namespace)

    assert source.splitlines()[: len(expected_head)] == expected_head
    assert loaded.__annotations__ == expected_annotations
    assert namespace["test"].__annotations__ == expected_annotations
    assert loaded(*(None for _ in params)) is None
    assert "timedelta" not in source


@pytest.mark.parametrize(
    ("description", "param_comment"),
    [
        (r"Reads a file under C:\Users\me.", r"A path such as D:\data\new.csv"),
        (r"Splits text on the two characters \n.", r"A pattern such as \d+\s\N"),
        ("Ends with a backslash \\", "Also ends with one \\"),
        ('Wraps text in """ quotes.', 'Four quotes """" and six """"""'),
        ('Says "hi" and \\""" here.', 'Ends with a quote "'),
        ("Plain text with ünïcödé.", "Plain value."),
        # Unescaped, the quotes would end the docstring early and the call would raise.
        ('x"""; raise RuntimeError("description executed"); """', "Plain value."),
        ("Plain description.", 'x"""; raise RuntimeError("parameter description executed"); """'),
    ],
)
def test_reconstructed_source_keeps_backslashes_and_quotes_in_descriptions(
    description, param_comment
):
    function_info = SimpleNamespace(
        name="test",
        comment=description,
        full_data_type="STRING",
        routine_body="EXTERNAL",
        routine_definition="return value + '!'",
        input_params=SimpleNamespace(
            parameters=[
                SimpleNamespace(
                    name="value", type_text="STRING", comment=param_comment, parameter_default=None
                )
            ]
        ),
    )

    source = dynamically_construct_python_function(function_info)
    loaded = load_function_from_string(source, register_function=False)

    assert loaded("a") == "a!"
    assert inspect.getdoc(loaded) == (
        f"{description}\n\nArgs:\n    value: {param_comment}\n\nReturns:\n    str"
    )


# ---------------------------
# Tests for Credentials, Secrets, and Dependency Validation
# ---------------------------


def _env_deps_func(a: int) -> str:
    """
    A function that declares credentials or secrets.

    Args:
        a: An integer

    Returns:
        str: A string representation of the integer
    """
    return str(a)


@pytest.mark.parametrize(
    ("credentials", "expected"),
    [
        (None, ""),
        ([], ""),
        (["cred"], "\nCREDENTIALS (`cred`)"),
        (["my-cred"], "\nCREDENTIALS (`my-cred`)"),
        ([ServiceCredential(name="cred")], "\nCREDENTIALS (`cred`)"),
        ([ServiceCredential(name="cred", alias="c")], "\nCREDENTIALS (`cred` AS `c`)"),
        ([ServiceCredential(name="cred", is_default=True)], "\nCREDENTIALS (`cred` DEFAULT)"),
        (
            [ServiceCredential(name="cred", alias="c", is_default=True)],
            "\nCREDENTIALS (`cred` AS `c` DEFAULT)",
        ),
        (
            [ServiceCredential(name="a", is_default=True), ServiceCredential(name="b", alias="z")],
            "\nCREDENTIALS (`a` DEFAULT, `b` AS `z`)",
        ),
        (["a", ServiceCredential(name="b")], "\nCREDENTIALS (`a`, `b`)"),
    ],
)
def test_construct_credentials_statement(credentials, expected):
    assert construct_credentials_statement(credentials) == expected


@pytest.mark.parametrize(
    ("credentials", "match"),
    [
        (
            [
                ServiceCredential(name="a", is_default=True),
                ServiceCredential(name="b", is_default=True),
            ],
            "Only one service credential can be marked as the default",
        ),
        (
            [ServiceCredential(name="a"), ServiceCredential(name="b", alias="a")],
            "Duplicate service credential reference: 'a'",
        ),
        (
            [ServiceCredential(name="a"), ServiceCredential(name="a")],
            "Duplicate service credential",
        ),
        ([ServiceCredential(name="")], "Service credential name cannot be empty"),
        ([ServiceCredential(name="a", alias="")], "Service credential alias cannot be empty"),
        ([ServiceCredential(name="a`b")], "Service credential name cannot contain a backtick"),
        (
            [ServiceCredential(name="a", alias="x`y")],
            "Service credential alias cannot contain a backtick",
        ),
    ],
)
def test_construct_credentials_statement_invalid(credentials, match):
    with pytest.raises(ValueError, match=match):
        construct_credentials_statement(credentials)


@pytest.mark.parametrize(
    ("secrets", "expected"),
    [
        (None, ""),
        ([], ""),
        (["cat.sch.key"], "\nSECRETS (`cat`.`sch`.`key`)"),
        (["my-cat.my sch.key-1"], "\nSECRETS (`my-cat`.`my sch`.`key-1`)"),
        (
            ["a.b.c", "d.e.f"],
            "\nSECRETS (`a`.`b`.`c`, `d`.`e`.`f`)",
        ),
    ],
)
def test_construct_secrets_statement(secrets, expected):
    assert construct_secrets_statement(secrets, environment_version="6") == expected


@pytest.mark.parametrize(
    ("secrets", "match"),
    [
        (["cat.sch"], "must be a three-part name"),
        (["cat.sch.key.extra"], "must be a three-part name"),
        (["key"], "must be a three-part name"),
        (["cat..key"], "Secret identifier part cannot be empty"),
        (["cat.sch.ke`y"], "Secret identifier part cannot contain a backtick"),
    ],
)
def test_construct_secrets_statement_invalid(secrets, match):
    with pytest.raises(ValueError, match=match):
        construct_secrets_statement(secrets, environment_version="6")


@pytest.mark.parametrize("environment_version", ["6", "7", "10", "6-AIRGAPPED", "custom-channel"])
def test_secrets_environment_version_accepted(environment_version):
    assert construct_secrets_statement(["a.b.c"], environment_version) == "\nSECRETS (`a`.`b`.`c`)"


@pytest.mark.parametrize("environment_version", ["None", "1", "5", "5-AIRGAPPED"])
def test_secrets_environment_version_rejected(environment_version):
    with pytest.raises(ValueError, match="environment_version"):
        construct_secrets_statement(["a.b.c"], environment_version)


def test_secrets_without_environment_version_names_the_fix():
    with pytest.raises(ValueError, match="environment_version='6'"):
        construct_secrets_statement(["a.b.c"], "None")


@pytest.mark.parametrize(
    ("dependencies", "match"),
    [
        (["pandas'; DROP"], "cannot contain a single quote"),
        ([""], "cannot contain empty entries"),
        (["   "], "cannot contain empty entries"),
        (["/Volumes/cat/sch"], "not a valid volume path"),
        (["/volumes/cat"], "not a valid volume path"),
    ],
)
def test_validate_dependencies_invalid(dependencies, match):
    with pytest.raises(ValueError, match=match):
        construct_dependency_statement(dependencies)


@pytest.mark.parametrize(
    "dependency",
    [
        "requests>=2.31",
        "/Volumes/cat/sch/vol/pkg.whl",
        "/volumes/cat/sch/vol",
        "git+https://example.invalid/pkg.git",
    ],
)
def test_validate_dependencies_valid(dependency):
    assert dependency in construct_dependency_statement([dependency])


def test_credentials_and_secrets_in_generated_sql():
    sql_body = generate_sql_function_body(
        _env_deps_func,
        "test_catalog",
        "test_schema",
        True,
        ["numpy"],
        "6",
        [ServiceCredential(name="my-cred", alias="c", is_default=True)],
        ["cat.sch.key"],
    )

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`_env_deps_func`(a LONG COMMENT 'An integer')
RETURNS STRING
LANGUAGE PYTHON
ENVIRONMENT (dependencies = '["numpy"]', environment_version = '6')
CREDENTIALS (`my-cred` AS `c` DEFAULT)
SECRETS (`cat`.`sch`.`key`)
COMMENT 'A function that declares credentials or secrets.'
AS $$
    return str(a)
$$;
    """

    assert sql_body.strip() == expected_sql.strip()


def test_credentials_only_in_generated_sql():
    sql_body = generate_sql_function_body(
        _env_deps_func, "test_catalog", "test_schema", True, credentials=["my-cred"]
    )

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`_env_deps_func`(a LONG COMMENT 'An integer')
RETURNS STRING
LANGUAGE PYTHON
CREDENTIALS (`my-cred`)
COMMENT 'A function that declares credentials or secrets.'
AS $$
    return str(a)
$$;
    """

    assert sql_body.strip() == expected_sql.strip()


def test_secrets_only_in_generated_sql():
    sql_body = generate_sql_function_body(
        _env_deps_func,
        "test_catalog",
        "test_schema",
        True,
        environment_version="6",
        secrets=["cat.sch.key"],
    )

    expected_sql = """
CREATE OR REPLACE FUNCTION `test_catalog`.`test_schema`.`_env_deps_func`(a LONG COMMENT 'An integer')
RETURNS STRING
LANGUAGE PYTHON
ENVIRONMENT (environment_version = '6')
SECRETS (`cat`.`sch`.`key`)
COMMENT 'A function that declares credentials or secrets.'
AS $$
    return str(a)
$$;
    """

    assert sql_body.strip() == expected_sql.strip()


def test_no_credentials_or_secrets_leaves_sql_unchanged():
    sql_body = generate_sql_function_body(_env_deps_func, "test_catalog", "test_schema", True)

    assert "CREDENTIALS" not in sql_body
    assert "SECRETS" not in sql_body


def test_wrapped_function_carries_credentials_and_secrets():
    def helper(x: int) -> int:
        """
        Double a number.

        Args:
            x: A number

        Returns:
            int: The doubled number
        """
        return x * 2

    def primary(a: int) -> str:
        """
        A wrapper function.

        Args:
            a: An integer

        Returns:
            str: A string
        """
        return str(helper(a))

    sql_body = generate_wrapped_sql_function_body(
        primary_func=primary,
        functions=[helper],
        catalog="test_catalog",
        schema="test_schema",
        replace=True,
        environment_version="6",
        credentials=["my-cred"],
        secrets=["cat.sch.key"],
    )

    assert "CREDENTIALS (`my-cred`)" in sql_body
    assert "SECRETS (`cat`.`sch`.`key`)" in sql_body


@pytest.mark.parametrize("environment_version", ["6' OR '1'='1", "'"])
def test_environment_version_rejects_single_quote(environment_version):
    with pytest.raises(ValueError, match="environment_version cannot contain a single quote"):
        construct_dependency_statement(["numpy"], environment_version)


@pytest.mark.parametrize("environment_version", ["6\\", "\\", "6\\\\"])
def test_environment_version_rejects_backslash(environment_version):
    # A trailing backslash escapes the closing quote of the SQL string literal the version is
    # emitted into, so the rest of the statement is absorbed and the text after it is reparsed
    # as SQL.
    with pytest.raises(ValueError, match="environment_version cannot contain a backslash"):
        construct_dependency_statement(["numpy"], environment_version)


@pytest.mark.parametrize("dependency", ["numpy\\", "\\", "/Volumes/c/s/v/a\\b.whl"])
def test_dependencies_reject_backslash(dependency):
    with pytest.raises(ValueError, match="Dependency cannot contain a backslash"):
        construct_dependency_statement([dependency])


@pytest.mark.parametrize(
    ("identifier", "expected"),
    [
        ("plain", "`plain`"),
        ("with-hyphen", "`with-hyphen`"),
        ("with space", "`with space`"),
        ("SELECT", "`SELECT`"),
    ],
)
def test_identifiers_are_quoted_verbatim(identifier, expected):
    assert construct_credentials_statement([identifier]) == f"\nCREDENTIALS ({expected})"


@pytest.mark.parametrize(
    "generate",
    [
        lambda func: generate_sql_function_body(func, "test_catalog", "test_schema"),
        generate_function_info,
    ],
    ids=["generate_sql_function_body", "generate_function_info"],
)
@pytest.mark.parametrize(
    ("func", "expected_error"),
    [
        (async_int_func, ASYNC_FUNCTION_ERROR.format("async_int_func")),
        (async_int_gen, ASYNC_FUNCTION_ERROR.format("async_int_gen")),
        (staticmethod(async_int_func), ASYNC_FUNCTION_ERROR.format("async_int_func")),
        (classmethod(async_int_func), ASYNC_FUNCTION_ERROR.format("async_int_func")),
        (async_int_func_partial, ASYNC_FUNCTION_ERROR.format("async_int_func")),
        (run_sync(async_int_func), ASYNC_WRAPPER_ERROR.format("async_int_func")),
        (
            functools.partial(run_sync(async_int_func), 1),
            ASYNC_WRAPPER_ERROR.format("async_int_func"),
        ),
    ],
    ids=[
        "coroutine",
        "async_generator",
        "staticmethod_of_coroutine",
        "classmethod_of_coroutine",
        "partial_of_coroutine",
        "sync_wrapper_of_coroutine",
        "partial_of_sync_wrapper_of_coroutine",
    ],
)
def test_async_function_is_rejected(generate, func, expected_error):
    with pytest.raises(ValueError, match=re.escape(expected_error)):
        generate(func)


def test_async_function_is_rejected_before_other_validation():
    async def undocumented(a: int) -> int:
        return a

    with pytest.raises(ValueError, match=re.escape(ASYNC_FUNCTION_ERROR.format("undocumented"))):
        generate_function_info(undocumented)
