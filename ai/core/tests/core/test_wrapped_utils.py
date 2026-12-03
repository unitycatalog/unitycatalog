import inspect
import re
import textwrap

import pydantic
import pytest
from packaging.version import parse

from unitycatalog.ai.core.utils.callable_utils import (
    extract_wrapped_functions,
    generate_wrapped_sql_function_body,
)
from unitycatalog.ai.core.utils.callable_utils_oss import generate_wrapped_function_info
from unitycatalog.ai.core.utils.execution_utils import load_function_from_string
from unitycatalog.ai.test_utils.function_utils import (
    ASYNC_FUNCTION_ERROR,
    TYPED_HELPERS,
    async_int_func,
    int_func_no_doc,
    int_func_with_doc,
    str_func_no_doc,
    str_func_with_doc,
    wrap_func_no_doc,
    wrap_func_with_doc,
    wrap_typed_helpers,
)

skip_pydantic_v1 = pytest.mark.skipif(
    parse(pydantic.VERSION) < parse("2.0"), reason="Test requires Pydantic 2.x"
)

# ---------------------------
# General Functionality
# ---------------------------


def test_extract_wrapped_functions():
    function_content_no_doc = extract_wrapped_functions([int_func_no_doc, str_func_no_doc])

    assert function_content_no_doc == (
        "def int_func_no_doc(a):\n    return a + 10\n\n"
        'def str_func_no_doc(b):\n    return f"str value: {b}"\n'
    )
    function_content_with_doc = extract_wrapped_functions([int_func_with_doc, str_func_with_doc])

    assert function_content_with_doc == (
        'def int_func_with_doc(a: \'int\') -> \'int\':\n    """\n    A function that takes an integer and returns an integer.\n\n    Args:\n        a: An integer.\n\n    Returns:\n        An integer.\n    """\n    return a + 10\n\n'
        'def str_func_with_doc(b: \'str\') -> \'str\':\n    """\n    A function that takes a string and returns a string.\n\n    Args:\n        b: A string.\n\n    Returns:\n        A string.\n    """\n    return f"str value: {b}"\n'
    )


def test_extract_wrapped_functions_keeps_multiline_string_in_nested_function():
    def render_letter(name):
        template = """Dear {name},
Thanks.
"""
        return template.format(name=name)

    assert extract_wrapped_functions([render_letter]) == (
        'def render_letter(name):\n    template = """Dear {name},\nThanks.\n"""\n'
        "    return template.format(name=name)\n"
    )


def test_extract_wrapped_functions_quotes_class_variable_annotations():
    class Point:
        x: int
        y: int = 0

    assert extract_wrapped_functions([Point]) == "class Point:\n    x: 'int'\n    y: 'int' = 0\n"


def test_extract_wrapped_functions_stores_lambda_that_does_not_parse_alone_as_before():
    helpers = sorted(
        [lambda x: x], key=id
    )  # fmt: skip

    assert extract_wrapped_functions(helpers) == "[lambda x: x], key=id\n"


def test_extract_wrapped_functions_quotes_annotations_of_helper_definitions():
    assert extract_wrapped_functions(TYPED_HELPERS) == textwrap.dedent("""\
        def doubled(func):
            def run(*args, **kwargs):
                return 2 * func(*args, **kwargs)

            run.__wrapped__ = func
            return run

        @doubled
        def typed_sum(
            values: 'List[int]',  # values: List[int]
            /,
            start: 'int' = len("ab"),
            *dates: 'datetime.date',
            scale: 'decimal.Decimal' = 1,
            **weights: 'Dict[str, int]',
        ) -> 'Optional[int]':
            def total(xs: List[int]) -> int:
                return sum(xs)

            return (total(values) + start) * scale

        async def async_typed_sum(values: 'List[int]', label: "'str'" = "é", start: 'int' = 0) -> 'int':
            return sum(values) + start

        class TypedCounter:
            seen: 'List[int]'
            start: 'int' = 0

            class Settings:
                scale: 'Optional[int]' = 2

                def factor(self) -> 'Optional[int]':
                    return self.scale

            def count(self, xs: 'List[int]') -> 'int':
                def is_positive(x: int) -> bool:
                    return x > 0

                return self.start + sum(filter(is_positive, xs)) * self.Settings().factor()
        """)


# --------------------------
# Tests for FunctionInfo-based wrapping utilities (UnityCatalog client)
# --------------------------


@skip_pydantic_v1
def test_generated_wrapped_function_info_no_doc():
    func_info = generate_wrapped_function_info(
        wrap_func_no_doc,
        [int_func_no_doc, str_func_no_doc],
    )
    assert func_info.callable_name == "wrap_func_no_doc"
    assert (
        func_info.routine_definition
        == """
def int_func_no_doc(a):
    return a + 10

def str_func_no_doc(b):
    return f"str value: {b}"

func1 = int_func_no_doc(a)
func2 = str_func_no_doc(b)

return f"{func1} {func2}"
""".strip()
    )
    assert func_info.data_type == "STRING"
    assert func_info.full_data_type == "STRING"
    func_param_info = [info.to_dict() for info in func_info.parameters]
    assert func_param_info[0]["name"] == "a"
    assert func_param_info[0]["type_name"] == "LONG"
    assert func_param_info[0]["type_text"] == "LONG"
    assert func_param_info[0]["comment"] == "An integer."
    assert func_param_info[1]["name"] == "b"
    assert func_param_info[1]["type_name"] == "STRING"
    assert func_param_info[1]["type_text"] == "STRING"
    assert func_param_info[1]["comment"] == "A string."
    assert func_info.comment == "A function that takes two arguments and returns a string."


@skip_pydantic_v1
def test_generated_wrapped_function_info_with_doc():
    func_info = generate_wrapped_function_info(
        wrap_func_with_doc,
        [int_func_with_doc, str_func_with_doc],
    )
    assert func_info.callable_name == "wrap_func_with_doc"
    assert (
        func_info.routine_definition
        == """
def int_func_with_doc(a: 'int') -> 'int':
    \"\"\"
A function that takes an integer and returns an integer.

Args:
    a: An integer.

Returns:
    An integer.
\"\"\"
    return a + 10

def str_func_with_doc(b: 'str') -> 'str':
    \"\"\"
A function that takes a string and returns a string.

Args:
    b: A string.

Returns:
    A string.
\"\"\"
    return f"str value: {b}"

func1 = int_func_with_doc(a)
func2 = str_func_with_doc(b)

return f"{func1} {func2}"
""".strip()
    )
    assert func_info.data_type == "STRING"
    assert func_info.full_data_type == "STRING"
    func_param_info = [info.to_dict() for info in func_info.parameters]
    assert func_param_info[0]["name"] == "a"
    assert func_param_info[0]["type_name"] == "LONG"
    assert func_param_info[0]["type_text"] == "LONG"
    assert func_param_info[0]["comment"] == "An integer."
    assert func_param_info[1]["name"] == "b"
    assert func_param_info[1]["type_name"] == "STRING"
    assert func_param_info[1]["type_name"] == "STRING"
    assert func_param_info[1]["comment"] == "A string."
    assert func_info.comment == "A function that takes two arguments and returns a string."


# --------------------------
# Tests for sql body-based wrapping utilities (Databricks client)
# --------------------------


def test_generate_wrapped_sql_function_body_no_doc():
    expected = textwrap.dedent("""\
        CREATE FUNCTION `test_catalog`.`test_schema`.`wrap_func_no_doc`(a LONG COMMENT 'An integer.', b STRING COMMENT 'A string.')
        RETURNS STRING
        LANGUAGE PYTHON
        COMMENT 'A function that takes two arguments and returns a string.'
        AS $$
            def int_func_no_doc(a):
                return a + 10

            def str_func_no_doc(b):
                return f"str value: {b}"

            func1 = int_func_no_doc(a)
            func2 = str_func_no_doc(b)

            return f"{func1} {func2}"
        $$;
    """).strip()

    wrapped_sql_body_no_doc = generate_wrapped_sql_function_body(
        wrap_func_no_doc, [int_func_no_doc, str_func_no_doc], "test_catalog", "test_schema"
    ).strip()

    assert wrapped_sql_body_no_doc == expected


def test_generate_wrapped_sql_function_body_with_doc():
    expected = textwrap.dedent("""\
        CREATE FUNCTION `test_catalog`.`test_schema`.`wrap_func_with_doc`(a LONG COMMENT 'An integer.', b STRING COMMENT 'A string.')
        RETURNS STRING
        LANGUAGE PYTHON
        COMMENT 'A function that takes two arguments and returns a string.'
        AS $$
            def int_func_with_doc(a: 'int') -> 'int':
                \"\"\"
            A function that takes an integer and returns an integer.

            Args:
                a: An integer.

            Returns:
                An integer.
            \"\"\"
                return a + 10

            def str_func_with_doc(b: 'str') -> 'str':
                \"\"\"
            A function that takes a string and returns a string.

            Args:
                b: A string.

            Returns:
                A string.
            \"\"\"
                return f"str value: {b}"

            func1 = int_func_with_doc(a)
            func2 = str_func_with_doc(b)

            return f"{func1} {func2}"
        $$;
    """).strip()

    wrapped_sql_body_with_doc = generate_wrapped_sql_function_body(
        wrap_func_with_doc, [int_func_with_doc, str_func_with_doc], "test_catalog", "test_schema"
    ).strip()

    assert wrapped_sql_body_with_doc == expected


@pytest.mark.parametrize(
    "generate",
    [
        generate_wrapped_function_info,
        lambda primary_func, functions: generate_wrapped_sql_function_body(
            primary_func, functions, "test_catalog", "test_schema"
        ),
    ],
    ids=["generate_wrapped_function_info", "generate_wrapped_sql_function_body"],
)
def test_wrapped_async_primary_function_is_rejected(generate):
    with pytest.raises(ValueError, match=re.escape(ASYNC_FUNCTION_ERROR.format("async_int_func"))):
        generate(async_int_func, [int_func_no_doc, str_func_no_doc])


def run_async_helper(a: int) -> int:
    """
    Runs an async helper from a regular function.

    Args:
        a: An integer.
    """
    import asyncio

    return asyncio.run(async_int_func(a))


def _run_stored_bodies(primary, helpers, *args):
    oss_body = generate_wrapped_function_info(primary, helpers).routine_definition
    sql_statement = generate_wrapped_sql_function_body(
        primary, helpers, "test_catalog", "test_schema"
    )
    sql_body = textwrap.dedent(sql_statement.split("AS $$\n", 1)[1].rsplit("\n$$", 1)[0])
    header = f"def {primary.__name__}({', '.join(inspect.signature(primary).parameters)}):\n"
    return [
        load_function_from_string(header + textwrap.indent(body, "    "), register_function=False)(
            *args
        )
        for body in (oss_body, sql_body)
    ]


def test_async_helper_run_by_regular_primary_is_stored_and_runs():
    assert _run_stored_bodies(run_async_helper, [async_int_func], 1) == [11, 11]


def test_helpers_with_annotations_are_stored_and_run():
    assert _run_stored_bodies(wrap_typed_helpers, TYPED_HELPERS, [1, 2, 3]) == [34, 34]
