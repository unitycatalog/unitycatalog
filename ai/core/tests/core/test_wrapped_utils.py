import importlib.util
import inspect
import numbers
import re
import sys
import textwrap
from datetime import date
from typing import Callable, List, Optional

import pydantic
import pytest
from packaging.version import parse

from unitycatalog.ai.core.utils.callable_utils import (
    _quote_annotations,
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
        'def int_func_with_doc(a: int) -> int:\n    """\n    A function that takes an integer and returns an integer.\n\n    Args:\n        a: An integer.\n\n    Returns:\n        An integer.\n    """\n    return a + 10\n\n'
        'def str_func_with_doc(b: str) -> str:\n    """\n    A function that takes a string and returns a string.\n\n    Args:\n        b: A string.\n\n    Returns:\n        A string.\n    """\n    return f"str value: {b}"\n'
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


@pytest.mark.skipif(
    sys.version_info >= (3, 14),
    reason="Python 3.14 evaluates annotations lazily, so only built-in names are quoted there",
)
def test_quote_annotations_quotes_names_that_are_not_bound_where_the_annotation_runs():
    source = textwrap.dedent("""\
        class Shape:
            sides: List[int]
            label: "Later" = ""
            Size = int
            import typing as t
            from typing import Any as A
            width: Size
            meta: t.Any
            extra: A
            if sides:
                area: Later
            try:
                pass
            except ValueError:
                def grow(self, by: Later, *more: Later, **options: Later) -> Shape:
                    scale: Later = 1
                    return self
            class Side:
                length: Size
                def shape(self) -> Shape:
                    return self
            match label:
                case "":
                    side: Side
                case _:
                    depth: Later
        """)

    assert _quote_annotations(source, {"List", "int"}) == (
        textwrap.dedent("""\
            class Shape:
                sides: List[int]
                label: "Later" = ""
                Size = int
                import typing as t
                from typing import Any as A
                width: Size
                meta: t.Any
                extra: A
                if sides:
                    area: 'Later'
                try:
                    pass
                except ValueError:
                    def grow(self, by: 'Later', *more: 'Later', **options: 'Later') -> 'Shape':
                        scale: Later = 1
                        return self
                class Side:
                    length: 'Size'
                    def shape(self) -> 'Shape':
                        return self
                match label:
                    case "":
                        side: Side
                    case _:
                        depth: 'Later'
            """),
        {"Shape"},
    )


@pytest.mark.skipif(
    sys.version_info >= (3, 14),
    reason="Python 3.14 evaluates annotations lazily, so only built-in names are quoted there",
)
@pytest.mark.skipif(sys.version_info < (3, 12), reason="Type parameters need Python 3.12")
def test_quote_annotations_keeps_type_parameters():
    source = textwrap.dedent("""\
        class Box[T]:
            item: T
            class Lid:
                cover: T
            def first[U](self, items: list[U], default: T) -> U | T | Later:
                return items[0]
        """)

    assert _quote_annotations(source, {"list"}) == (
        textwrap.dedent("""\
            class Box[T]:
                item: T
                class Lid:
                    cover: T
                def first[U](self, items: list[U], default: T) -> 'U | T | Later':
                    return items[0]
            """),
        {"Box"},
    )


@pytest.mark.skipif(
    sys.version_info >= (3, 14),
    reason="Python 3.14 evaluates annotations lazily, so only built-in names are quoted there",
)
def test_quote_annotations_keeps_names_bound_by_block_headers():
    source = textwrap.dedent("""\
        class Converters:
            for result_type, _ in [(int, 0)]:
                def convert(self, value) -> result_type:
                    return value
            else:
                def fallback(self) -> result_type:
                    return 0
            with open(path) as (handle, mode):
                def read(self) -> handle | mode:
                    return handle
            try:
                pass
            except ValueError as error:
                def report(self) -> error:
                    return error
            finally:
                def done(self) -> error:
                    return None
            match point:
                case [first, *rest]:
                    def head(self) -> first | rest:
                        return first
                case {"x": first, **rest} as whole:
                    def key(self) -> first | rest | whole:
                        return first
        """)

    # Python unbinds an `except` clause's name when the handler ends.
    assert _quote_annotations(source, set()) == (
        source.replace("def done(self) -> error:", "def done(self) -> 'error':"),
        {"Converters"},
    )


def test_quote_annotations_keeps_names_bound_by_walruses_in_annotations():
    # Python 3.14 rejects a walrus in an annotation when it compiles the source, so the source is
    # only parsed here.
    source = textwrap.dedent("""\
        def convert(value: (Kind := int)) -> Kind:
            return value
        def later() -> Kind:
            return 0
        """)

    assert _quote_annotations(source, {"int"}) == (source, {"convert", "Kind", "later"})


def test_quote_annotations_keeps_names_bound_by_walruses_in_class_statements():
    # Only parsed, since Python 3.14 rejects the walrus in the first annotation.
    source = textwrap.dedent("""\
        class Converters:
            bare: (BareKind := int)
            value: ValueKind = (ValueKind := int)
            match 0:
                case _ if (GuardKind := str) is int:
                    pass
                case _:
                    def from_later_case(self) -> GuardKind:
                        return 0
            try:
                raise ValueError
            except (HandlerKind := ValueError):
                def from_handler(self) -> HandlerKind:
                    return 0
            def from_annotations(self) -> BareKind | ValueKind | HandlerKind:
                return 0
        """)

    assert _quote_annotations(source, {"int", "str"}) == (source, {"Converters"})


@pytest.mark.skipif(sys.version_info < (3, 12), reason="Type aliases need Python 3.12")
def test_quote_annotations_keeps_type_alias_names():
    source = textwrap.dedent("""\
        class AliasHelper:
            type Value = int
            def identity(self, value: Value) -> Value:
                return value
        """)

    assert _quote_annotations(source, {"int"}) == (source, {"AliasHelper"})


def test_quote_annotations_keeps_source_that_does_not_parse():
    assert _quote_annotations("[lambda x: x], key=id\n", set()) == (
        "[lambda x: x], key=id\n",
        set(),
    )


square: Callable[[int], int] = lambda x: x * x


def test_extract_wrapped_functions_keeps_annotation_of_lambda_assignment():
    assert extract_wrapped_functions([square]) == "square: Callable[[int], int] = lambda x: x * x\n"


@pytest.mark.skipif(
    sys.version_info >= (3, 14),
    reason="Python 3.14 evaluates annotations lazily, so only built-in names are quoted there",
)
def test_extract_wrapped_functions_keeps_names_of_earlier_helpers_and_given_names():
    class Point:
        x: int

    def norm(p: Point, scale: Optional[float] = None) -> float:
        return p.x

    assert extract_wrapped_functions([Point, norm], {"Optional"}) == (
        "class Point:\n    x: int\n\n"
        "def norm(p: Point, scale: Optional[float] = None) -> float:\n    return p.x\n"
    )
    assert extract_wrapped_functions([norm, Point]) == (
        "def norm(p: 'Point', scale: 'Optional[float]' = None) -> float:\n    return p.x\n\n"
        "class Point:\n    x: int\n"
    )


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
def int_func_with_doc(a: int) -> int:
    \"\"\"
A function that takes an integer and returns an integer.

Args:
    a: An integer.

Returns:
    An integer.
\"\"\"
    return a + 10

def str_func_with_doc(b: str) -> str:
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
            def int_func_with_doc(a: int) -> int:
                \"\"\"
            A function that takes an integer and returns an integer.

            Args:
                a: An integer.

            Returns:
                An integer.
            \"\"\"
                return a + 10

            def str_func_with_doc(b: str) -> str:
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


@pytest.mark.skipif(
    sys.version_info >= (3, 14),
    reason="Python 3.14 evaluates annotations lazily, so only built-in names are quoted there",
)
def test_helpers_with_annotations_are_stored_after_leading_imports():
    assert generate_wrapped_function_info(
        wrap_typed_helpers, TYPED_HELPERS
    ).routine_definition == textwrap.dedent("""\
            import asyncio
            import collections.abc  # noqa: F401
            import datetime  # noqa: F401
            import decimal  # noqa: F401
            from typing import Dict, List, Optional  # noqa: F401

            def as_return_type(func):
                convert = func.__annotations__["return"]

                def run(*args, **kwargs):
                    return convert(func(*args, **kwargs))

                run.__wrapped__ = func
                return run

            @as_return_type
            def typed_sum(
                values: List[int],  # values: List[int]
                /,
                start: int = len("ab"),
                *dates: datetime.date,
                scale: decimal.Decimal = decimal.Decimal(2),
                **weights: Dict[
                    str,
                    int,
                ],
            ) -> decimal.Decimal:
                def total(xs: List[int]) -> int:
                    return sum(xs)

                return (total(values) + start) * scale

            async def async_typed_sum(values: List[int], label: "str" = "é", tally: 'Counter' = None) -> int:
                return sum(values)

            class TypedCounter:
                seen: List[int]
                start: int = 0

                class Settings:
                    scale: Optional[int] = 2

                    def factor(self) -> Optional[int]:
                        return self.scale

                if Settings.scale:
                    tally: 'Counter'

                    def count(self, xs: List[int]) -> 'Counter':
                        def is_positive(x: int) -> bool:
                            return x > 0

                        return Counter(filter(is_positive, xs))

                def total(self, xs: collections.abc.Iterable[int]) -> int:
                    return self.start + sum(self.count(xs).elements()) * self.Settings().factor()

            sums = int(typed_sum(values)) + asyncio.run(async_typed_sum(values))
            from collections import Counter  # noqa: F401

            return sums + TypedCounter().total(values)""")


def test_helpers_with_annotations_are_stored_and_run():
    assert _run_stored_bodies(wrap_typed_helpers, TYPED_HELPERS, [1, 2, 3]) == [34, 34]


class DatedNote:
    date: date


def year_of_dated_note(year: int) -> int:
    """
    Returns the year of a helper whose bare annotation uses a type imported after the helper.

    Args:
        year: The year.
    """
    note = DatedNote()
    from datetime import date

    note.date = date(year, 1, 1)
    return note.date.year


def test_bare_class_annotation_named_like_its_type_is_quoted_and_runs():
    # A bare annotation binds nothing, so `date` is still unbound when the class body runs.
    assert _run_stored_bodies(year_of_dated_note, [DatedNote], 2026) == [2026, 2026]


precision = int


def halve(x: numbers.Real, digits: precision) -> float:
    return round(x / 2, digits)


def halve_after_import(a: float, precision: int) -> float:
    """
    Halves a number after importing the module its helper's annotation uses.

    Args:
        a: The number.
        precision: The number of digits to round to.
    """
    import numbers  # noqa: F401

    return halve(a, precision)


# fmt: off
def halve_after_statement(a: float, precision: int) -> float:
    """
    Halves a number with an import that shares its line with another statement.

    Args:
        a: The number.
        precision: The number of digits to round to.
    """
    import numbers; real = isinstance(a, numbers.Real)  # noqa: I001
    return halve(a, precision) if real else 0.0


def halve_after_semicolon(a: float, precision: int) -> float:
    """
    Halves a number after an import that ends with a semicolon.

    Args:
        a: The number.
        precision: The number of digits to round to.
    """
    import numbers;  # noqa: E703, F401, I001

    return halve(a, precision)
# fmt: on


@pytest.mark.skipif(
    sys.version_info >= (3, 14),
    reason="Python 3.14 evaluates annotations lazily, so only built-in names are quoted there",
)
@pytest.mark.parametrize(
    ("primary", "expected_body"),
    [
        (
            halve_after_import,
            "import numbers  # noqa: F401\n\n"
            "def halve(x: numbers.Real, digits: precision) -> float:\n"
            "    return round(x / 2, digits)\n\n"
            "return halve(a, precision)",
        ),
        (
            halve_after_statement,
            "def halve(x: 'numbers.Real', digits: precision) -> float:\n"
            "    return round(x / 2, digits)\n\n"
            "import numbers; real = isinstance(a, numbers.Real)  # noqa: I001\n"
            "return halve(a, precision) if real else 0.0",
        ),
        (
            halve_after_semicolon,
            "import numbers;  # noqa: E703, F401, I001\n\n"
            "def halve(x: numbers.Real, digits: precision) -> float:\n"
            "    return round(x / 2, digits)\n\n"
            "return halve(a, precision)",
        ),
    ],
)
def test_helpers_are_stored_after_imports_that_end_their_line(primary, expected_body):
    body = generate_wrapped_function_info(primary, [halve]).routine_definition

    assert body == expected_body
    assert _run_stored_bodies(primary, [halve], 5, 1) == [2.5, 2.5]


def total(xs: List[int]) -> int:
    return sum(xs)


def hints_of_helper(a: int) -> str:
    """
    Returns the type hints of a helper annotated with a type this function imports.

    Args:
        a: An unused integer.
    """
    import typing
    from typing import List  # noqa: F401

    return str(typing.get_type_hints(total))


def test_get_type_hints_of_helper_returns_types_imported_at_start_of_primary():
    expected = "{'xs': typing.List[int], 'return': <class 'int'>}"

    assert _run_stored_bodies(hints_of_helper, [total], 0) == [expected, expected]


def converts_to_return_type(func):
    convert = func.__annotations__["return"]
    return lambda *args: convert(func(*args))


class BoundNameConverter:
    from contextlib import nullcontext

    with nullcontext(int) as with_type:
        pass
    if len("a"):
        if_type = int
    for loop_type in (int,):  # noqa: B007
        pass
    else:

        @converts_to_return_type
        def from_loop_else(self, value) -> loop_type:
            return value

    try:
        try_type = int
    except ValueError:
        pass
    else:

        @converts_to_return_type
        def from_try_else(self, value) -> try_type:
            return value

    @converts_to_return_type
    def from_with(self, value) -> with_type:
        return value

    @converts_to_return_type
    def from_if(self, value) -> if_type:
        return value

    @converts_to_return_type
    def from_loop(self, value) -> loop_type:
        return value

    if if_header_type := int:

        @converts_to_return_type
        def from_if_header(self, value) -> if_header_type:
            return value

    while while_header_type := int:

        @converts_to_return_type
        def from_while_header(self, value) -> while_header_type:
            return value

        break
    match match_subject_type := int:
        case _:

            @converts_to_return_type
            def from_match_subject(self, value) -> match_subject_type:
                return value

    match 0:
        case _ if match_guard_type := int:

            @converts_to_return_type
            def from_match_guard(self, value) -> match_guard_type:
                return value

    annotated: type(annotated) = 0

    @converts_to_return_type
    def from_lambda(self, value) -> (lambda t: t)(int):
        return value

    @converts_to_return_type
    def from_comprehension(self, value) -> [t for t in (int,)][0]:
        return value


def convert_with_bound_names(text: str) -> list:
    """
    Converts text with methods whose return annotations use names bound in the class body.

    Args:
        text: The text to convert.
    """
    c = BoundNameConverter()
    methods = (c.from_loop_else, c.from_try_else, c.from_with, c.from_if, c.from_loop)
    headers = (c.from_if_header, c.from_while_header, c.from_match_subject, c.from_match_guard)
    annotated = BoundNameConverter.__annotations__["annotated"]
    return [
        method(text)
        for method in (*methods, *headers, c.from_lambda, c.from_comprehension, annotated)
    ]


def test_annotations_using_names_bound_in_the_class_stay_real_types():
    helpers = [converts_to_return_type, BoundNameConverter]

    # No annotation is quoted.
    assert (
        "'"
        not in generate_wrapped_function_info(convert_with_bound_names, helpers).routine_definition
    )
    assert _run_stored_bodies(convert_with_bound_names, helpers, "7") == [[7] * 12] * 2


def reads_annotation_types(func):
    func.seen = {key: type(value).__name__ for key, value in func.__annotations__.items()}
    return func


class WalrusAndDeferredConverter((ConverterBase := object)):
    from_base_of_class: ConverterBase = None

    from_lambda_default = staticmethod(lambda value=(LambdaDefaultKind := int): value)

    class Base((BaseKind := object)):
        pass

    @[reads_annotation_types, (DecoratorKind := int)][0]
    def from_decorator(self) -> DecoratorKind:
        pass

    @reads_annotation_types
    def from_default(self, value=(DefaultKind := int)) -> DefaultKind:
        pass

    @reads_annotation_types
    def from_base(self) -> BaseKind:
        pass

    @reads_annotation_types
    def from_walrus_in_lambda_default(self) -> LambdaDefaultKind:
        pass

    @reads_annotation_types
    def lambda_body(self) -> lambda: Later:
        pass

    @reads_annotation_types
    def generator_body(self) -> (kind for kind in [1] if Later):
        pass

    class Later:
        pass


def walrus_and_deferred_annotation_types() -> list:
    """
    Returns the types of annotations that use names bound by walruses or read only later.
    """
    c = WalrusAndDeferredConverter
    methods = (c.from_decorator, c.from_default, c.from_base)
    deferred = (c.from_walrus_in_lambda_default, c.lambda_body, c.generator_body)
    annotations = c.__annotations__["from_base_of_class"]
    return [method.seen["return"] for method in (*methods, *deferred)] + [
        type(annotations).__name__
    ]


def test_annotations_using_walrus_names_or_deferred_names_stay_real_values():
    helpers = [reads_annotation_types, WalrusAndDeferredConverter]

    # No annotation is quoted.
    assert (
        "'"
        not in generate_wrapped_function_info(
            walrus_and_deferred_annotation_types, helpers
        ).routine_definition
    )
    expected = ["type"] * 4 + ["function", "generator", "type"]
    assert _run_stored_bodies(walrus_and_deferred_annotation_types, helpers) == [expected] * 2


def returns_as_is(func):
    return func


class FallThroughGuardConverter:
    match 0:
        case _ if (GuardKind := str) is int:
            pass
        case _:

            @returns_as_is
            def from_later_case(self, value) -> GuardKind:
                return value

    value: ValueKind = (ValueKind := int)

    @returns_as_is
    def from_annotated_value(self, value) -> ValueKind:
        return value


def fall_through_guard_annotation_types() -> list:
    """
    Returns the types of annotations that use names bound by a failed guard or an assigned walrus.
    """
    c = FallThroughGuardConverter
    annotations = [c.from_later_case.__annotations__["return"]]
    annotations += [c.from_annotated_value.__annotations__["return"], c.__annotations__["value"]]
    return [type(annotation).__name__ for annotation in annotations]


def test_annotations_using_names_from_failed_guards_or_assigned_walruses_stay_real_types():
    helpers = [returns_as_is, FallThroughGuardConverter]

    assert (
        "'"
        not in generate_wrapped_function_info(
            fall_through_guard_annotation_types, helpers
        ).routine_definition
    )
    assert _run_stored_bodies(fall_through_guard_annotation_types, helpers) == [["type"] * 3] * 2


CLASS_BODY_MODULE = """\
def reads(func):
    return func


class C:
{body}


def return_type() -> str:
    \"\"\"
    Returns the type name of the return annotation of C.m.
    \"\"\"
    return type(C.m.__annotations__["return"]).__name__
"""


@pytest.mark.parametrize(
    "body",
    [
        # A walrus in a quoted annotation never runs, so the later annotation still needs `Kind`.
        pytest.param(
            """\
    x0: ((Kind := type), Kind)[1]

    @reads
    def m(self, v) -> Kind:
        return v""",
            marks=pytest.mark.skipif(
                sys.version_info >= (3, 14), reason="A walrus in an annotation is a SyntaxError"
            ),
            id="walrus_in_class_annotation",
        ),
        # The next iteration of the loop runs the body with `Kind` bound.
        pytest.param(
            """\
    for index in range(2):
        if index:
            @reads
            def m(self, v) -> Kind:
                return v
        Kind = int""",
            id="bound_later_in_loop_body",
        ),
        # Python 3.14 evaluates the annotation when it is first read, after `Kind` is bound.
        pytest.param(
            """\
    @reads
    def m(self, v) -> Kind:
        return v

    Kind = int""",
            marks=pytest.mark.skipif(
                sys.version_info < (3, 14), reason="Python 3.14 evaluates annotations lazily"
            ),
            id="bound_later_in_class_body",
        ),
    ],
)
def test_class_body_annotations_keep_their_real_type(body, tmp_path, monkeypatch):
    path = tmp_path / "class_body_helpers.py"
    path.write_text(CLASS_BODY_MODULE.format(body=body))
    spec = importlib.util.spec_from_file_location("class_body_helpers", path)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "class_body_helpers", module)
    spec.loader.exec_module(module)

    assert module.return_type() == "type"
    assert _run_stored_bodies(module.return_type, [module.reads, module.C]) == ["type", "type"]


def list_length(values: list[int]) -> int:
    return len(values)


def shadows_list(values: list) -> int:
    """
    Calls a helper annotated with `list`, and then assigns `list`.

    Args:
        values: The values to count.
    """
    result = list_length(values)
    list = [1]  # noqa: A001
    return result + len(list)


def shadows_list_in_handler(values: list) -> int:
    """
    Calls a helper annotated with `list`, and then names an `except` clause `list`.

    Args:
        values: The values to count.
    """
    result = list_length(values)
    try:
        raise ValueError
    except ValueError as list:  # noqa: A001
        return result + len(str(list)) + 1


def shadows_list_with_annotation(values: list) -> int:
    """
    Calls a helper annotated with `list`, and declares `list` without a value.

    Args:
        values: The values to count.
    """
    result = list_length(values)
    list: type  # noqa: A001
    return result + 1


def shadows_list_with_del(values: list) -> int:
    """
    Calls a helper annotated with `list`, and deletes `list` on a path that does not run.

    Args:
        values: The values to count.
    """
    result = list_length(values)
    if not values:
        del list  # noqa: F821
    return result + 1


def shadows_list_in_comprehension(values: list) -> int:
    """
    Calls a helper annotated with `list`, and then assigns `list` with a walrus in a comprehension.

    Args:
        values: The values to count.
    """
    result = list_length(values)
    _ = [(list := [1]) for _ in [0]]  # noqa: A001
    return result + len(list)


def shadows_list_in_except_type(values: list) -> int:
    """
    Calls a helper annotated with `list`, and then assigns `list` with a walrus in an `except` type.

    Args:
        values: The values to count.
    """
    result = list_length(values)
    try:
        raise ValueError
    except (list := ValueError):  # noqa: A001, B030
        pass
    return result + 1


@pytest.mark.parametrize(
    "primary",
    [
        shadows_list,
        shadows_list_in_handler,
        shadows_list_with_annotation,
        shadows_list_with_del,
        shadows_list_in_comprehension,
        shadows_list_in_except_type,
    ],
)
def test_built_in_names_that_the_primary_makes_local_are_quoted(primary):
    body = generate_wrapped_function_info(primary, [list_length]).routine_definition

    assert "def list_length(values: 'list[int]') -> int:" in body
    assert _run_stored_bodies(primary, [list_length], [1, 2]) == [3, 3]


def declares_list_global(values: list) -> int:
    """
    Calls a helper annotated with `list` from a body that declares `list` global.

    Args:
        values: The values to count.
    """
    global list
    if not values:
        list = None  # noqa: A001
    return list_length(values)


def test_built_in_names_that_the_primary_declares_global_are_quoted():
    body = generate_wrapped_function_info(declares_list_global, [list_length]).routine_definition

    assert "def list_length(values: 'list[int]') -> int:" in body
    assert _run_stored_bodies(declares_list_global, [list_length], [1, 2]) == [2, 2]


def title_case(text: str) -> str:
    return text.title()


def full_name(name: str) -> str:
    return title_case(name)


def word_score(word: str) -> int:
    return len(word)


def ranked(words: list) -> list:
    return sorted(words, key=word_score)


def as_money(amount: float) -> str:
    return f"""{format(amount, ".2f")}
    each"""


def total_of(values: list) -> int:
    return sum(values)


def parameter_named_like_helper(name: str, title_case: str) -> str:
    """Has a parameter named like a helper that another helper calls."""
    return f"{title_case} {full_name(name)}"


def variable_named_like_helper(text: str) -> str:
    """Assigns a variable named like a helper that another helper calls."""
    import json

    found = []
    word_score = 0
    for word in ranked(text.split()):
        word_score += len(ranked([word]))
        found.append(f"{word_score}{word}")
    return json.dumps(found)


def parameter_named_like_built_in(amount: float, format: str) -> str:
    """Has a parameter named like a built-in that a helper calls."""
    return f"{as_money(amount)} {format}"


def variable_named_like_built_in(text: str) -> int:
    """Assigns a variable named like a built-in that a helper calls."""
    sum = 0
    for number in text.split():
        sum += total_of([int(number)])
    return sum


def import_named_like_helper(text: str) -> str:
    """Imports a name that is also the name of a helper."""
    from html import escape as title_case

    return title_case(full_name(text))


NAME_CLASHES = [
    (parameter_named_like_helper, [title_case, full_name], ("ann lee", "Dr"), "Dr Ann Lee"),
    (
        variable_named_like_helper,
        [word_score, ranked],
        ("ccc a bb",),
        '["1a", "2bb", "3ccc"]',
    ),
    (
        parameter_named_like_built_in,
        [as_money],
        (3.0, "USD"),
        "3.00\n    each USD",
    ),
    (variable_named_like_built_in, [total_of], ("1 2 3",), 6),
    (import_named_like_helper, [title_case, full_name], ("a & b",), "A &amp; B"),
]


@pytest.mark.parametrize(
    ("primary", "helpers", "args", "expected"),
    NAME_CLASHES,
    ids=[primary.__name__ for primary, *_ in NAME_CLASHES],
)
def test_names_of_the_primary_do_not_replace_names_that_helpers_use(
    primary, helpers, args, expected
):
    assert primary(*args) == expected
    assert _run_stored_bodies(primary, helpers, *args) == [expected, expected]


def test_helpers_whose_names_clash_are_defined_in_a_function_of_their_own():
    assert generate_wrapped_function_info(
        parameter_named_like_built_in, [as_money]
    ).routine_definition == (
        "def _define_helpers():\n"
        "    from builtins import format\n"
        "    def as_money(amount: float) -> str:\n"
        '        return f"""{format(amount, ".2f")}\n'
        'each"""\n'
        "    return as_money\n"
        "\n"
        "as_money = _define_helpers()\n"
        "\n"
        'return f"{as_money(amount)} {format}"'
    )


def pow_of_module(x: int) -> float:
    return pow(x, 2)


def imports_name_of_built_in_late(x: int) -> str:
    """Imports a name that hides a built-in after its first statement."""
    kind = type(x).__name__
    from math import pow

    return f"{kind} {pow_of_module(x)} {pow(x, 1)}"


def test_helpers_use_the_name_that_a_later_import_of_the_primary_binds():
    expected = "int 9.0 3.0"
    assert _run_stored_bodies(imports_name_of_built_in_late, [pow_of_module], 3) == [expected] * 2
