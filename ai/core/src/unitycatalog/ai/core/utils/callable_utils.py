import ast
import builtins
import datetime
import functools
import inspect
import itertools
import json
import keyword
import math
import re
import symtable
import sys
import unicodedata
import warnings
from dataclasses import dataclass
from decimal import Decimal
from textwrap import fill
from types import UnionType
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
    Set,
    Union,
    get_args,
    get_origin,
    get_type_hints,
)

from unitycatalog.ai.core.utils.code_layout import (
    PRIMARY_INDENT,
    classify_lines,
    dedent_code,
    shift_stored_body,
    to_databricks_body,
)
from unitycatalog.ai.core.utils.docstring_utils import DocstringInfo, parse_docstring
from unitycatalog.ai.core.utils.execution_utils import load_function_from_string
from unitycatalog.ai.core.utils.json_argument_utils import _parameter_type, convert_json_argument
from unitycatalog.ai.core.utils.type_utils import (
    SQL_TYPE_TO_PYTHON_TYPE_MAPPING,
    convert_timedelta_to_interval_str,
    python_type_to_sql_type,
)

FORBIDDEN_PARAMS = ["self", "cls"]
WRAPPED_INDENT = " " * 6
# Mirrors the server-side minimum environment version that ships the `databricks.secrets`
# module. Unity Catalog is the authority on this value; it is duplicated here only to fail
# fast with an actionable message instead of after a round trip.
SECRETS_MIN_ENVIRONMENT_VERSION = 6


class FunctionBodyExtractor(ast.NodeVisitor):
    """
    AST NodeVisitor class to extract the body of a function.

    This class traverses the abstract syntax tree (AST) of a Python function
    to extract its body as a dedented string and determine the indentation unit used.

    Attributes:
        func_name (str): The name of the function to extract.
        source_code (str): The source code of the function.
        function_body (str): The extracted function body.
        indent_unit (int): The number of spaces used for indentation.
        found (bool): Flag indicating whether the function has been found.
    """

    def __init__(self, func_name: str, source_code: str):
        self.func_name = func_name
        self.source_code = source_code
        self.function_body = ""
        self.indent_unit = 4
        self.found = False

    def visit_FunctionDef(self, node: ast.FunctionDef):
        if not self.found and node.name == self.func_name:
            self.found = True
            self.extract_body(node)

    def extract_body(self, node: ast.FunctionDef):
        body = node.body
        # Skip the docstring
        if (
            body
            and isinstance(body[0], ast.Expr)
            and isinstance(body[0].value, ast.Constant)
            and isinstance(body[0].value.value, str)
        ):
            body = body[1:]

        if not body:
            return

        source_lines = self.source_code.splitlines(keepends=True)
        start_lineno = body[0].lineno
        while start_lineno > 1 and source_lines[start_lineno - 2].strip() == "\\":
            start_lineno -= 1
        end_lineno = body[-1].end_lineno

        function_body_lines = source_lines[start_lineno - 1 : end_lineno]

        self.function_body = dedent_code("".join(function_body_lines)).rstrip("\n")

        indents = [stmt.col_offset for stmt in body if stmt.col_offset is not None]
        if indents:
            self.indent_unit = min(indents)


@dataclass
class FunctionMetadata:
    """
    Dataclass to store metadata of a Python function.

    Attributes:
        func_name: The name of the function.
        signature: The signature of the function.
        type_hints: Type hints of the function parameters and return type.
        sql_return_type: The SQL return type corresponding to the function's return type.
        base_return_type_name: The base name of the SQL return type.
        docstring_info: Parsed information from the function's docstring.
        parameters: List of parameter information dictionaries containing name, type, and nullable metadata.
        function_body: The extracted body of the function.
        indent_unit: The number of spaces used for indentation in the function body.
    """

    func_name: str
    signature: inspect.Signature
    type_hints: Dict[str, Any]
    sql_return_type: str
    base_return_type_name: str
    docstring_info: DocstringInfo
    parameters: List[Dict[str, Any]]
    function_body: str
    indent_unit: int


@dataclass
class SQLMetadata:
    """
    Dataclass to store the sql body generation metadata.

    Attributes:
        sql_params: List of SQL parameter definitions.
        func_comment: Comment describing the function.
        indented_body: The indented body of the Python function.
    """

    sql_params: List[str]
    func_comment: str
    indented_body: str


@dataclass(frozen=True)
class ServiceCredential:
    """
    Dataclass to declare a Unity Catalog service credential on a function.

    A credential is exposed to the function body through
    `databricks.service_credentials.credential_retriever.CredentialRetriever`, keyed by
    `alias` when one is given and by `name` otherwise. The credential marked as the default
    is the one `CredentialRetriever` returns when called without a name.

    Attributes:
        name: The name of the service credential in Unity Catalog.
        alias: An optional alias to refer to the credential by within the function body.
        is_default: Whether this is the default credential for the function. At most one
            credential in a function may be the default.
    """

    name: str
    alias: Optional[str] = None
    is_default: bool = False


def _reject_async_function(func: Callable[..., Any]) -> None:
    """
    Raises a ValueError if the function, or the function it wraps, is defined with `async def`.

    Unity Catalog runs a stored function body as the body of a regular `def`, so a coroutine
    or async generator function cannot be stored.

    Args:
        func: The function to check.
    """
    named = func.func if isinstance(func, functools.partial) else func
    original = inspect.unwrap(named)
    if not (inspect.iscoroutinefunction(original) or inspect.isasyncgenfunction(original)):
        return
    if original is named:
        problem, target = "is an async function", "it"
    else:
        problem, target = "wraps an async function", "the wrapped function"
    name = getattr(named, "__name__", repr(func))
    raise ValueError(
        f"Function '{name}' {problem}. Async functions are not supported in Unity "
        f"Catalog. Define {target} with a regular 'def' instead of 'async def'."
    )


def extract_function_body(func: Callable[..., Any]) -> tuple[str, int]:
    """
    Extracts the body of a function as a string without the signature or docstring,
    dedents it with `dedent_code`, and returns the indentation unit used in the function.
    Lines inside multi-line string literals are left as written, and `to_databricks_body`
    ignores the indentation unit for a body that has such lines.

    Args:
        func: The function from which to extract the body.

    Returns:
        A tuple containing the dedented function body and the indentation unit.

    """
    source_lines, _ = inspect.getsourcelines(func)
    dedented_source = dedent_code("".join(source_lines))
    func_name = func.__name__

    extractor = FunctionBodyExtractor(func_name, dedented_source)
    parsed_source = ast.parse(dedented_source)
    extractor.visit(parsed_source)

    return extractor.function_body, extractor.indent_unit


_FUNCTION_DEFINITIONS = (ast.FunctionDef, ast.AsyncFunctionDef)


# Expressions with a scope of their own. Only their walruses bind names in the scope around them.
_EXPRESSION_SCOPES = (ast.Lambda, ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)


def _bound_names(statement: ast.stmt) -> set[str]:
    """
    Returns the names that `statement` may bind in the scope it runs in, including in the blocks
    of an `if`, `for`, `while`, `try`, `with` or `match` statement. A name bound only on some
    paths counts: quoting it would change a helper that works when that path runs, and does not
    help when it does not. An `except` clause's name does not count, since Python unbinds it
    when the handler ends.
    """
    if isinstance(statement, (*_FUNCTION_DEFINITIONS, ast.ClassDef)):
        return {statement.name} | _definition_walrus_names(statement)
    if isinstance(statement, ast.Import):
        return {alias.asname or alias.name.partition(".")[0] for alias in statement.names}
    if isinstance(statement, ast.ImportFrom):
        return {alias.asname or alias.name for alias in statement.names}
    if isinstance(statement, ast.AnnAssign) and statement.value is None:
        return _walrus_names(statement.annotation)
    names = set()
    nodes = list(ast.iter_child_nodes(statement))
    while nodes:
        node = nodes.pop()
        if isinstance(node, ast.stmt):
            names |= _bound_names(node)
        elif isinstance(node, ast.excepthandler):
            nodes += [*node.body, *([node.type] if node.type else [])]
        elif isinstance(node, ast.pattern):
            names |= _capture_names(node)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            names.add(node.id)
        elif isinstance(node, _EXPRESSION_SCOPES):
            names |= _walrus_names(node)
        else:
            nodes += ast.iter_child_nodes(node)
    return names


def _local_names(statements: list[ast.stmt]) -> set[str]:
    """
    Returns the names that a function body with `statements` makes local: those it binds,
    including `except` clause names, annotation targets without a value and `del` targets, and
    those it declares `global` or `nonlocal`. A helper annotation that reads a declared name
    before the declaration is a SyntaxError, so it has to be quoted too.
    """
    names = set()
    declared = set()
    nodes = list(statements)
    while nodes:
        node = nodes.pop()
        if isinstance(node, (*_FUNCTION_DEFINITIONS, ast.ClassDef, ast.Import, ast.ImportFrom)):
            names |= _bound_names(node)
        elif isinstance(node, (ast.Global, ast.Nonlocal)):
            declared.update(node.names)
        elif isinstance(node, ast.excepthandler):
            names |= {node.name} if node.name else set()
            nodes += [*node.body, *([node.type] if node.type else [])]
        elif isinstance(node, ast.pattern):
            names |= _capture_names(node)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            names.add(node.id)
        elif isinstance(node, _EXPRESSION_SCOPES):
            names |= _walrus_names(node)
        else:
            nodes += ast.iter_child_nodes(node)
    return names | declared


def _stored_names(target: Optional[ast.expr]) -> set[str]:
    if target is None:
        return set()
    return {
        node.id
        for node in ast.walk(target)
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)
    }


def _walrus_names(node: Optional[ast.AST]) -> set[str]:
    """
    Returns the names that the walruses in `node` bind in the scope it runs in. A walrus in a
    comprehension binds there too, but of a lambda only the defaults run there.
    """
    if node is None:
        return set()
    if isinstance(node, ast.Lambda):
        return set().union(*map(_walrus_names, _defaults(node.args)))
    if isinstance(node, ast.NamedExpr):
        return _stored_names(node.target) | _walrus_names(node.value)
    return set().union(*map(_walrus_names, ast.iter_child_nodes(node)))


def _parameters(args: ast.arguments) -> list[ast.arg]:
    parameters = [*args.posonlyargs, *args.args, args.vararg, *args.kwonlyargs, args.kwarg]
    return [parameter for parameter in parameters if parameter]


def _defaults(args: ast.arguments) -> list[ast.expr]:
    return [*args.defaults, *filter(None, args.kw_defaults)]


def _definition_walrus_names(definition: ast.stmt) -> set[str]:
    """
    Returns the names that the walruses in a definition's decorators, defaults, annotations or
    base classes bind. Python runs these before the definition's annotations.
    """
    if isinstance(definition, ast.ClassDef):
        parts = [*definition.decorator_list, *definition.bases, *definition.keywords]
    else:
        annotations = [parameter.annotation for parameter in _parameters(definition.args)]
        parts = [
            *definition.decorator_list,
            *_defaults(definition.args),
            *annotations,
            definition.returns,
        ]
    return set().union(*map(_walrus_names, parts))


def _header_expressions(statement: ast.stmt) -> list[ast.expr]:
    if isinstance(statement, (ast.If, ast.While)):
        return [statement.test]
    if isinstance(statement, (ast.For, ast.AsyncFor)):
        return [statement.iter]
    if isinstance(statement, (ast.With, ast.AsyncWith)):
        return [item.context_expr for item in statement.items]
    if isinstance(statement, ast.Match):
        return [statement.subject]
    return []


def _header_names(statement: ast.stmt) -> set[str]:
    """
    Returns the names that the header of an `if`, `while`, `for`, `with` or `match` statement
    binds before its blocks run: its walruses, and the targets of a `for` or `with`.
    """
    names = set().union(*map(_walrus_names, _header_expressions(statement)))
    if isinstance(statement, (ast.For, ast.AsyncFor)):
        return names | _stored_names(statement.target)
    if isinstance(statement, (ast.With, ast.AsyncWith)):
        return names | {
            name for item in statement.items for name in _stored_names(item.optional_vars)
        }
    return names


def _capture_names(pattern: ast.pattern) -> set[str]:
    """
    Returns the names that a case pattern binds before the case body runs: those of `MatchAs`
    and `MatchStar` (`name`) and of `MatchMapping` (`rest`), each of which can be None.
    """
    fields = (
        getattr(node, field, None) for node in ast.walk(pattern) for field in ("name", "rest")
    )
    return {value for value in fields if isinstance(value, str)}


def _type_parameter_names(definition: ast.stmt) -> set[str]:
    return {parameter.name for parameter in getattr(definition, "type_params", [])}


def _free_names(node: ast.AST) -> set[str]:
    """
    Returns the names that `node` reads from the scope it runs in when it is evaluated. A lambda
    reads only its defaults then, and a generator expression only its first iterable.
    """
    if isinstance(node, ast.Name):
        return {node.id} if isinstance(node.ctx, ast.Load) else set()
    if isinstance(node, ast.Lambda):
        return _free_names_of(_defaults(node.args))
    if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
        # The first iterable is evaluated in the scope around the comprehension.
        first, *rest = node.generators
        if isinstance(node, ast.GeneratorExp):
            return _free_names(first.iter)
        local = _stored_names(first.target)
        inner = _free_names_of(first.ifs) - local
        for generator in rest:
            inner |= _free_names(generator.iter) - local
            local |= _stored_names(generator.target)
            inner |= _free_names_of(generator.ifs) - local
        results = [node.key, node.value] if isinstance(node, ast.DictComp) else [node.elt]
        return _free_names(first.iter) | inner | (_free_names_of(results) - local)
    return _free_names_of(ast.iter_child_nodes(node))


def _free_names_of(nodes: Iterable[ast.AST]) -> set[str]:
    return set().union(*map(_free_names, nodes))


def _uses_missing_name(annotation: Optional[ast.expr], names: set[str]) -> bool:
    if annotation is None:
        return False
    missing = _free_names(annotation) - names
    if sys.version_info >= (3, 14):
        # Annotations are evaluated when they are first read, so only a built-in that the body
        # rebinds (and so would be read from the body) needs quoting.
        missing &= set(dir(builtins))
    return bool(missing)


def _target_names(statement: ast.AnnAssign) -> set[str]:
    """
    Returns the names that an annotated assignment binds before its annotation runs: its target
    when it has a value, and the walruses in its value. A bare annotation binds nothing.
    """
    bound = _stored_names(statement.target) if statement.value is not None else set()
    return bound | _walrus_names(statement.value)


def _statement_names(statement: ast.stmt, names: set[str], in_class: bool) -> set[str]:
    """
    Returns the names that `statement` binds. The walruses in a class-body annotation count only
    when Python evaluates that annotation: a quoted annotation never runs, so its walruses bind
    nothing. `names` are the names bound before the statement.
    """
    if not isinstance(statement, ast.AnnAssign):
        return _bound_names(statement)
    bound = _target_names(statement)
    if in_class and _uses_missing_name(
        statement.annotation, names | bound | _walrus_names(statement.annotation)
    ):
        return bound
    return bound | _walrus_names(statement.annotation)


def _annotations_to_quote(
    statements: list[ast.stmt], names: set[str], function_names: set[str], in_class: bool
) -> list[ast.expr]:
    """
    Returns the annotations that Python evaluates when `statements` run and that use a name that
    is not bound at that point: the parameter and return annotations of functions, and in a class
    body also the variable annotations. Annotations inside function bodies only run when the
    function is called, so they are not returned.

    Args:
        statements: The statements of one block.
        names: The names bound before the first statement in the scope the block runs in.
        function_names: The names a class body in the block can use. A class body sees the names
            of the function around it but not those of a class around it.
        in_class: Whether the block runs in a class body.
    """
    found = []
    for statement in statements:
        if isinstance(statement, _FUNCTION_DEFINITIONS):
            parameters = _parameters(statement.args)
            annotations = [parameter.annotation for parameter in parameters] + [statement.returns]
            visible = names | _type_parameter_names(statement) | _definition_walrus_names(statement)
            found += [a for a in annotations if _uses_missing_name(a, visible)]
        elif isinstance(statement, ast.ClassDef):
            if in_class:
                outer = function_names | _type_parameter_names(statement)
            else:
                outer = (
                    names | _definition_walrus_names(statement) | _type_parameter_names(statement)
                )
            found += _annotations_to_quote(statement.body, outer, outer, in_class=True)
        elif isinstance(statement, ast.AnnAssign):
            if in_class and _uses_missing_name(
                statement.annotation,
                names | _target_names(statement) | _walrus_names(statement.annotation),
            ):
                found.append(statement.annotation)
        else:
            # Each block with the names that may be bound before it runs besides `names`: those of
            # the header, an `except` clause's name, or a case pattern's captures and guard. The blocks
            # of a `try`, `for` or `while` statement run one after another, so each also sees the
            # names the blocks before it may bind, and a `for` target counts in the `else` block.
            header = _header_names(statement)
            if isinstance(statement, (ast.For, ast.AsyncFor, ast.While)):
                # A later statement of the body binds its names before the next iteration runs the body.
                header |= set().union(*map(_bound_names, statement.body))
            blocks = [(statement.body, header)] if hasattr(statement, "body") else []
            blocks += [
                (
                    handler.body,
                    ({handler.name} if handler.name else set()) | _walrus_names(handler.type),
                )
                for handler in getattr(statement, "handlers", [])
            ]
            blocks += [(getattr(statement, field, []), header) for field in ("orelse", "finalbody")]
            # A guard's walrus stays bound when the guard fails, so later cases see it too.
            guards = set()
            for case in getattr(statement, "cases", []):
                case_names = _capture_names(case.pattern) | _walrus_names(case.guard)
                blocks.append((case.body, header | guards | case_names))
                guards |= case_names
            sequential = not isinstance(statement, (ast.If, ast.Match))
            earlier = set()
            for block, bound in blocks:
                found += _annotations_to_quote(
                    block, names | bound | earlier, function_names, in_class
                )
                if sequential:
                    earlier |= {
                        name
                        for child in block
                        for name in _statement_names(child, names | bound, in_class)
                    }
        names = names | _statement_names(statement, names, in_class)
    return found


def _quote_annotations(source: str, names: set[str]) -> tuple[str, set[str]]:
    """
    Turns the annotations that are evaluated when the helper defined in `source` is defined, and
    that use a name missing from `names`, into string literals, as `from __future__ import
    annotations` would, and keeps the rest of the source as written.

    Args:
        source: The dedented source of a wrapped callable.
        names: The names bound where the helper is defined.

    Returns:
        The source with those annotations quoted and the names the source binds, or `source`
        itself and no names if it does not parse on its own.
    """
    try:
        statements = ast.parse(source).body
    except SyntaxError:
        return source, set()
    annotations = _annotations_to_quote(statements, names, names, in_class=False)
    # AST column offsets count UTF-8 bytes, so the source is edited as bytes.
    code = source.encode()
    line_starts = [0, *itertools.accumulate(map(len, code.splitlines(keepends=True)))]
    for annotation in sorted(annotations, key=lambda a: (a.lineno, a.col_offset), reverse=True):
        start = line_starts[annotation.lineno - 1] + annotation.col_offset
        end = line_starts[annotation.end_lineno - 1] + annotation.end_col_offset
        code = code[:start] + repr(ast.unparse(annotation)).encode() + code[end:]
    return code.decode(), {name for statement in statements for name in _bound_names(statement)}


def extract_wrapped_functions(
    functions: list[Callable[..., Any]],
    names: Iterable[str] = (),
    local_names: Iterable[str] = (),
) -> str:
    """
    Extracts the contents of callables that will be wrapped for the purposes of in-lining their
    definitions into a wrapper function that will be registered to UC. An annotation that is
    evaluated when a callable is defined and that uses a name that is not a built-in, not in
    `names` and not defined by an earlier callable is turned into a string literal, and the rest
    of the source is kept as written.

    Args:
        functions: List of callables to extract.
        names: The names bound where the callables are defined.
        local_names: The names that the function the callables are defined in assigns. A
            built-in among them is local there, and unbound until it is assigned, unless it is
            also in `names`.
    Returns:
        The extracted code as a string, prepared for in-lining into the primary function's body.
    """

    if not all(callable(func) for func in functions):
        raise ValueError(
            "Unable to process functions. Ensure that all functions are valid callables."
        )

    available = (set(vars(builtins)) - set(local_names)) | set(names)
    sources = []
    for func in functions:
        src, _ = inspect.getsourcelines(func)
        source, bound = _quote_annotations(dedent_code("".join(src)), available)
        sources.append(source)
        available |= bound
    return "\n".join(sources)


def _leading_imports(body: str) -> list[ast.stmt]:
    """
    Returns the import statements that start `body`, up to the last one that ends its line.
    """
    try:
        statements = ast.parse(body).body
    except SyntaxError:
        return []
    imports = list(
        itertools.takewhile(
            lambda statement: isinstance(statement, (ast.Import, ast.ImportFrom)), statements
        )
    )
    lines = body.encode().split(b"\n")

    def ends_line(statement: ast.stmt) -> bool:
        # A semicolon with nothing after it, as in `import decimal;`, still ends the line.
        rest = lines[statement.end_lineno - 1][statement.end_col_offset :].strip()
        return rest.removeprefix(b";").strip()[:1] in (b"", b"#")

    ends = [count for count, statement in enumerate(imports, start=1) if ends_line(statement)]
    return imports[: ends[-1]] if ends else []


def inline_wrapped_functions(
    functions: list[Callable[..., Any]], primary_metadata: FunctionMetadata
) -> str:
    """
    Returns the primary function's body with the definitions of `functions` in-lined after the
    imports that start it, so that the helpers can use the names those imports bind and the
    primary function's parameters.

    Args:
        functions: List of callables to in-line.
        primary_metadata: The metadata of the primary function.
    """
    body = primary_metadata.function_body
    imports = _leading_imports(body)
    imported = {name for statement in imports for name in _bound_names(statement)}
    try:
        assigned = _local_names(ast.parse(body).body)
    except SyntaxError:
        assigned = set()
    helpers = extract_wrapped_functions(
        functions, {*primary_metadata.signature.parameters, *imported}, assigned
    )
    if not imports:
        return helpers + "\n" + body
    lines = body.split("\n")
    end = imports[-1].end_lineno
    rest = "\n".join(lines[end:]).lstrip("\n")
    return "\n".join(lines[:end]) + "\n\n" + helpers + "\n" + rest


def validate_type_hint(hint: Any) -> str:
    """
    Validates and returns the SQL type for a given type hint.

    Handles `typing.Optional` by extracting the underlying type and ensures that
    `typing.Any` is not used.

    Args:
        hint: The type hint to validate.

    Returns:
        The corresponding SQL type.
    """
    if get_origin(hint) in (Union, UnionType):
        non_none_types = [t for t in get_args(hint) if t is not type(None)]
        if len(non_none_types) == 1:
            return python_type_to_sql_type(non_none_types[0])
        else:
            raise ValueError(f"Unsupported type union: {hint}")
    if hint is Any:
        raise ValueError(
            "Unsupported Python type: typing.Any is not allowed. Please specify a concrete type."
        )
    return python_type_to_sql_type(hint)


def generate_type_hint_error_message(param_name: str, param_hint: Any, exception: Exception) -> str:
    """
    Generate the error message for a parameter whose type hint cannot be converted to a SQL type.

    Args:
        param_name: The name of the parameter with the type hint issue.
        param_hint: The unsupported type hint.
        exception: The original exception raised, which names the cause.

    Returns:
        str: The error message.
    """
    return (
        f"Error in parameter '{param_name}': type {param_hint} is not supported. "
        f"Original error: {exception}"
    )


# Escapes for SQL string literals that Spark SQL and Python's ast.literal_eval
# both decode back to the original character. Spark reads both \' and '' as an
# escaped quote, but ast.literal_eval reads 'it''s' as two adjacent strings, so
# a quote is written as \'. Control characters are escaped because a raw newline,
# carriage return or NUL makes the stored default unparseable with ast.literal_eval.
_SQL_STRING_ESCAPES = {
    **{code: f"\\u{code:04x}" for code in range(0x20)},
    ord("\t"): "\\t",
    ord("\n"): "\\n",
    ord("\r"): "\\r",
    ord("\\"): "\\\\",
    ord("'"): "\\'",
}


def format_default_value(default: Any) -> str:
    """
    Formats the default value for SQL.

    Args:
        default (Any): The default value to format.

    Returns:
        str: The formatted default value suitable for SQL.

    Examples:
        >>> format_default_value(None)
        'NULL'
        >>> format_default_value("default")
        "'default'"
        >>> format_default_value("don't")
        "'don\\\\'t'"
        >>> format_default_value(42)
        '42'
        >>> format_default_value(datetime.date(2024, 1, 15))
        "'2024-01-15'"
        >>> format_default_value(datetime.datetime(2024, 1, 15, 10, 30))
        "'2024-01-15T10:30:00'"
        >>> format_default_value(datetime.timedelta(hours=1))
        "INTERVAL '0 1:0:0.000000' DAY TO SECOND"
        >>> format_default_value(b"\\x01\\x02")
        "X'0102'"
        >>> format_default_value(Decimal("1.2345E+19"))
        '12345000000000000000'
    """

    if default is None:
        return "NULL"
    elif isinstance(default, str):
        return f"'{default.translate(_SQL_STRING_ESCAPES)}'"
    elif isinstance(default, (datetime.date, datetime.time)):
        # Date/time defaults are string literals in SQL (datetime is a date
        # subclass, so one check covers both). Unquoted, a date renders as
        # arithmetic (2024-01-15 is 2024 - 1 - 15) and a datetime does not
        # parse as a timestamp at all, so quote the ISO representation.
        return f"'{default.isoformat()}'"
    elif isinstance(default, datetime.timedelta):
        # Timedelta defaults map to INTERVAL DAY TO SECOND; str(timedelta)
        # renders unquoted text such as '1:00:00' which is not valid SQL.
        return convert_timedelta_to_interval_str(default)
    elif isinstance(default, bytes):
        # Bytes defaults are binary literals in SQL, written in hex form.
        # The Python repr (b'...') is not valid SQL; Spark SQL binary
        # literals use the X'<hex>' form.
        return f"X'{default.hex()}'"
    elif isinstance(default, Decimal):
        # str(Decimal) can use exponent form (1.2345E+19), which Spark parses as
        # DOUBLE and rounds before the cast to DECIMAL. Fixed-point keeps every digit.
        return format(default, "f")
    else:
        return str(default)


def is_collection_type(type_hint: Any) -> bool:
    """
    Checks if the type hint represents a collection type (list, tuple, dict).

    Args:
        type_hint: The type hint to check.

    Returns:
        True if the type hint is a collection type, False otherwise.
    """

    origin = get_origin(type_hint)
    return origin in (list, tuple, dict) or type_hint in (list, tuple, dict)


def unwrap_function(func: Callable[..., Any]) -> Callable[..., Any]:
    """Unwraps staticmethod or classmethod to get the actual function."""
    if isinstance(func, (staticmethod, classmethod)):
        func = func.__func__
    return func


def is_valid_default_value(default: Any, type_hint: Any) -> bool:
    """
    Checks if the default value matches the type hint for scalar types.

    Handles Optional types by checking against each type in the Union.

    Note:
        This function is required for compatibility with Python 3.9 and lower
        due to the inability to use isinstance with subscripted generic types.
        It can be removed and type hint checks can be done directly with
        isinstance(default, type_hint) when the minimum supported Python version is 3.10+.

    Args:
        default (Any): The default value to validate.
        type_hint (Any): The type hint to validate against.

    Returns:
        bool: True if the default value is valid, False otherwise.
    """

    origin = get_origin(type_hint)
    args = get_args(type_hint)

    if default is None:
        if origin in (Union, UnionType) and type(None) in args:
            return True
        elif type_hint is type(None):
            return True
        else:
            return False
    else:
        if origin in (Union, UnionType):
            return any(
                is_valid_default_value(default, arg) for arg in args if arg is not type(None)
            )
        elif isinstance(type_hint, type):
            # Type checkers accept an int where a float is expected, such as `rate: float = 0`.
            if type_hint is float and type(default) is int:
                return True
            return isinstance(default, type_hint)
        else:
            return False


def process_parameter(
    param_name: str,
    param: inspect.Parameter,
    type_hints: dict[str, Any],
    docstring_info: DocstringInfo,
) -> str:
    """
    Processes a single parameter and returns its SQL definition.

    This function validates the parameter's type hint, handles default values,
    and formats the SQL parameter string accordingly.

    Args:
        param_name: The name of the parameter.
        param: The parameter object.
        type_hints: The type hints dictionary for the function.
        docstring_info: Parsed docstring information.

    Returns:
        The SQL definition string for the parameter.
    """

    if param_name in FORBIDDEN_PARAMS:
        raise ValueError(f"Parameter '{param_name}' is not allowed in the function signature.")

    if param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
        kind = (
            "var-positional (*args)"
            if param.kind == inspect.Parameter.VAR_POSITIONAL
            else "var-keyword (**kwargs)"
        )
        raise ValueError(
            f"Parameter '{param_name}' is a {kind} parameter, which is not supported in SQL functions."
        )

    if param_name not in type_hints:
        raise ValueError(f"Missing type hint for parameter: {param_name}.")

    param_hint = type_hints[param_name]

    try:
        sql_type = validate_type_hint(param_hint)
    except ValueError as e:
        error_message = generate_type_hint_error_message(param_name, param_hint, e)
        raise ValueError(error_message) from e

    param_comment = docstring_info.params.get(param_name, f"Parameter {param_name}").replace(
        "'", '"'
    )

    if param.default is not inspect.Parameter.empty:
        if is_collection_type(param_hint):
            raise ValueError(
                f"Parameter '{param_name}' of type '{param_hint}' cannot have a default value."
            )
        if not is_valid_default_value(param.default, param_hint):
            raise ValueError(
                f"Default value for parameter '{param_name}' does not match the type hint '{param_hint}'."
            )
        default_value = format_default_value(param.default)
        return f"{param_name} {sql_type} DEFAULT {default_value} COMMENT '{param_comment}'"
    else:
        return f"{param_name} {sql_type} COMMENT '{param_comment}'"


def _quote_identifier(identifier: str, context: str) -> str:
    """
    Backtick-quote a SQL identifier so that names containing hyphens or reserved words parse.

    Args:
        identifier: The identifier to quote.
        context: A description of what the identifier is, used in error messages.

    Returns:
        str: The backtick-quoted identifier.

    Raises:
        ValueError: If the identifier is empty or contains a backtick.
    """
    if not identifier or not identifier.strip():
        raise ValueError(f"{context} cannot be empty.")
    if "`" in identifier:
        raise ValueError(f"{context} cannot contain a backtick: {identifier!r}.")
    return f"`{identifier}`"


def _validate_dependencies(dependencies: list[str]) -> None:
    """
    Validate function dependencies before they are embedded in the ENVIRONMENT clause.

    The dependency list is emitted as a single-quoted SQL string literal, so a dependency
    containing a single quote or a backslash would corrupt the statement. Volume paths are
    checked for the `/Volumes/<catalog>/<schema>/<volume>` shape that Unity Catalog resolves
    to a volume securable.

    Args:
        dependencies: The list of dependencies to validate.

    Raises:
        ValueError: If a dependency is empty, contains a single quote or a backslash, or is a
            malformed volume path.
    """
    for dependency in dependencies:
        stripped = dependency.strip() if dependency else ""
        if not stripped:
            raise ValueError("Dependencies cannot contain empty entries.")
        for character, name in (("'", "a single quote"), ("\\", "a backslash")):
            if character in dependency:
                raise ValueError(
                    f"Dependency cannot contain {name}: {dependency!r}. The dependency list is "
                    "carried in a SQL string literal that such a character would corrupt."
                )
        if stripped.lower().startswith("/volumes/"):
            segments = [segment for segment in stripped.split("/") if segment]
            if len(segments) < 4:
                raise ValueError(
                    f"Volume dependency {dependency!r} is not a valid volume path. Expected at "
                    "least '/Volumes/<catalog>/<schema>/<volume>'."
                )


def _validate_environment_version(environment_version: str) -> None:
    """
    Validate the environment version before it is embedded in the ENVIRONMENT clause.

    The version is emitted inside a single-quoted SQL string literal. A single quote would close
    that literal, and a trailing backslash would escape the closing quote so that the rest of the
    statement is absorbed into the string and the text after it is reparsed as SQL.

    Args:
        environment_version: The environment version to validate.

    Raises:
        ValueError: If the version contains a single quote or a backslash.
    """
    for character, name in (("'", "a single quote"), ("\\", "a backslash")):
        if character in environment_version:
            raise ValueError(
                f"environment_version cannot contain {name}: {environment_version!r}. It is "
                "emitted inside a single-quoted SQL string literal."
            )


def construct_dependency_statement(
    dependencies: Optional[list[str]] = None, environment_version: str = "None"
) -> str:
    """
    Constructs the dependency statement for the SQL function.

    Args:
        dependencies: An optional list of PyPI dependencies for the function to utilize in the execution environment
        environment_version: The version of the environment to use for the function. Defaults to "None".

    Returns:
        str: The constructed dependency statement.
    """
    _validate_environment_version(environment_version)
    if dependencies:
        _validate_dependencies(dependencies)
        dependencies_json = json.dumps(dependencies)
        return f"\nENVIRONMENT (dependencies = '{dependencies_json}', environment_version = '{environment_version}')"
    elif environment_version != "None":
        return f"\nENVIRONMENT (environment_version = '{environment_version}')"
    else:
        return ""


def construct_credentials_statement(
    credentials: Optional[list[Union[str, ServiceCredential]]] = None,
) -> str:
    """
    Constructs the CREDENTIALS clause for the SQL function.

    Args:
        credentials: An optional list of service credentials to make available to the function.
            A plain string is shorthand for `ServiceCredential(name=...)`.

    Returns:
        str: The constructed CREDENTIALS clause, or an empty string if no credentials are given.

    Raises:
        ValueError: If more than one credential is marked as the default, or if two credentials
            resolve to the same name within the function body.
    """
    if not credentials:
        return ""

    specs = []
    referenced_names = set()
    default_names = []
    for credential in credentials:
        if isinstance(credential, str):
            credential = ServiceCredential(name=credential)

        spec = _quote_identifier(credential.name, "Service credential name")
        if credential.alias is not None:
            spec += f" AS {_quote_identifier(credential.alias, 'Service credential alias')}"
        if credential.is_default:
            spec += " DEFAULT"
            default_names.append(credential.name)

        # The name a credential is reachable by inside the function body, which is what must
        # be unique; two different credentials aliased to the same thing are ambiguous.
        referenced_name = credential.alias or credential.name
        if referenced_name in referenced_names:
            raise ValueError(
                f"Duplicate service credential reference: {referenced_name!r}. Each credential "
                "must have a distinct name or alias within a function."
            )
        referenced_names.add(referenced_name)
        specs.append(spec)

    if len(default_names) > 1:
        raise ValueError(
            "Only one service credential can be marked as the default, but "
            f"{len(default_names)} were: {default_names}."
        )

    return f"\nCREDENTIALS ({', '.join(specs)})"


def _validate_secrets_environment_version(environment_version: str) -> None:
    """
    Validate that the environment version supports secrets.

    Unity Catalog rejects a function that declares secrets on an environment version below
    `SECRETS_MIN_ENVIRONMENT_VERSION`, and the version the server picks implicitly is currently
    below that minimum, so an explicit version is required. A version that does not parse as a
    number (a named channel, for example) is left to the server to judge rather than rejected
    here.

    Args:
        environment_version: The environment version declared for the function.

    Raises:
        ValueError: If the version is absent or is a number below the minimum.
    """
    if environment_version == "None":
        raise ValueError(
            "Declaring secrets requires an explicit environment_version of at least "
            f"'{SECRETS_MIN_ENVIRONMENT_VERSION}'. Pass "
            f"environment_version='{SECRETS_MIN_ENVIRONMENT_VERSION}' when creating the function."
        )

    major_version = environment_version.split("-", 1)[0]
    if major_version.isdigit() and int(major_version) < SECRETS_MIN_ENVIRONMENT_VERSION:
        raise ValueError(
            f"Declaring secrets requires an environment_version of at least "
            f"'{SECRETS_MIN_ENVIRONMENT_VERSION}', but {environment_version!r} was given."
        )


def construct_secrets_statement(
    secrets: Optional[list[str]] = None, environment_version: str = "None"
) -> str:
    """
    Constructs the SECRETS clause for the SQL function.

    Args:
        secrets: An optional list of Unity Catalog secrets to make available to the function,
            each a three-part name of the form "catalog.schema.key".
        environment_version: The environment version declared for the function. Secrets require
            an explicit version of at least `SECRETS_MIN_ENVIRONMENT_VERSION`.

    Returns:
        str: The constructed SECRETS clause, or an empty string if no secrets are given.

    Raises:
        ValueError: If a secret is not a three-part name, or if the environment version is
            absent or below the minimum that supports secrets.
    """
    if not secrets:
        return ""

    _validate_secrets_environment_version(environment_version)

    specs = []
    for secret in secrets:
        parts = secret.split(".")
        if len(parts) != 3:
            raise ValueError(
                f"Secret {secret!r} must be a three-part name of the form 'catalog.schema.key'."
            )
        specs.append(".".join(_quote_identifier(part, "Secret identifier part") for part in parts))

    return f"\nSECRETS ({', '.join(specs)})"


def assemble_sql_body(
    catalog: str,
    schema: str,
    func_name: str,
    sql_params: list[str],
    sql_return_type: str,
    func_comment: str,
    indented_body: str,
    replace: bool,
    dependencies: Optional[list[str]] = None,
    environment_version: str = "None",
    credentials: Optional[list[Union[str, ServiceCredential]]] = None,
    secrets: Optional[list[str]] = None,
) -> str:
    """
    Assembles the final SQL function body.

    Constructs the SQL statement for creating or replacing a function in Unity Catalog.

    Args:
        catalog: The catalog name.
        schema: The schema name.
        func_name: The name of the function.
        sql_params: List of SQL parameter definitions.
        sql_return_type: The SQL return type of the function.
        func_comment: Comment describing the function.
        indented_body: The indented body of the Python function.
        replace: Whether to include the 'OR REPLACE' clause.
        dependencies: An optional list of PyPI dependencies for the function to utilize in the execution environment
        environment_version: The version of the environment to use for the function. Defaults to "None".
        credentials: An optional list of service credentials to make available to the function.
        secrets: An optional list of Unity Catalog secrets to make available to the function.

    Returns:
        The assembled SQL function creation statement.
    """

    replace_command = "CREATE OR REPLACE" if replace else "CREATE"
    """Assembles the final SQL function body."""
    sql_params_str = ", ".join(sql_params)
    environment_str = construct_dependency_statement(dependencies, environment_version)
    credentials_str = construct_credentials_statement(credentials)
    secrets_str = construct_secrets_statement(secrets, environment_version)
    sql_body = f"""
{replace_command} FUNCTION `{catalog}`.`{schema}`.`{func_name}`({sql_params_str})
RETURNS {sql_return_type}
LANGUAGE PYTHON{environment_str}{credentials_str}{secrets_str}
COMMENT '{func_comment}'
AS $$
{indented_body}
$$;
    """
    return sql_body


def _base_type_name(sql_type: str) -> str:
    """Returns the base type name, e.g. DECIMAL for DECIMAL(38, 18) and ARRAY for ARRAY<LONG>."""
    return re.split(r"[<(\s]", sql_type, maxsplit=1)[0]


def extract_function_metadata(func: Callable[..., Any]) -> FunctionMetadata:
    """
    Extracts metadata from a Python function necessary for SQL function generation.

    This includes the function's signature, type hints, docstring information,
    parameters, and the function body.

    Args:
        func: The Python function to extract metadata from.

    Returns:
        FunctionMetadata: An object containing all extracted metadata.
    """

    func = unwrap_function(func)
    _reject_async_function(func)
    func_name = func.__name__
    signature = inspect.signature(func)
    type_hints = get_type_hints(func)

    sql_return_type = validate_return_type(func_name, type_hints)

    base_return_type_name = _base_type_name(sql_return_type)

    docstring = inspect.getdoc(func)
    if not docstring:
        raise ValueError(f"Function '{func_name}' must have a docstring with a description.")
    docstring_info = parse_docstring(docstring)

    params_in_signature = set(signature.parameters.keys()) - set(FORBIDDEN_PARAMS)
    check_docstring_signature_consistency(docstring_info.params, params_in_signature, func_name)

    parameters = []
    position = 0
    for param_name, param in signature.parameters.items():
        if param_name in FORBIDDEN_PARAMS:
            raise ValueError(f"Parameter '{param_name}' is not allowed in the function signature.")

        if param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            kind = (
                "var-positional (*args)"
                if param.kind == inspect.Parameter.VAR_POSITIONAL
                else "var-keyword (**kwargs)"
            )
            raise ValueError(
                f"Parameter '{param_name}' is a {kind} parameter, which is not supported in SQL functions."
            )

        if param_name not in type_hints:
            raise ValueError(f"Missing type hint for parameter: {param_name}.")

        param_hint = type_hints[param_name]

        try:
            sql_type = validate_type_hint(param_hint)
        except ValueError as e:
            error_message = generate_type_hint_error_message(param_name, param_hint, e)
            raise ValueError(error_message) from e

        base_type_name = _base_type_name(sql_type)

        param_comment = docstring_info.params.get(param_name)
        if param_comment:
            param_comment = param_comment.replace("'", '"')

        parameter_default = None
        if param.default is not inspect.Parameter.empty:
            if is_collection_type(param_hint):
                raise ValueError(
                    f"Parameter '{param_name}' of type '{param_hint}' cannot have a default value."
                )
            if not is_valid_default_value(param.default, param_hint):
                raise ValueError(
                    f"Default value for parameter '{param_name}' does not match the type hint '{param_hint}'."
                )
            parameter_default = format_default_value(param.default)

        param_info = {
            "name": param_name,
            "sql_type": sql_type,
            "base_type_name": base_type_name,
            "comment": param_comment,
            "parameter_default": parameter_default,
            "param": param,  # Original inspect.Parameter object
            "position": position,
        }
        parameters.append(param_info)
        position += 1

    function_body, indent_unit = extract_function_body(func)

    return FunctionMetadata(
        func_name=func_name,
        signature=signature,
        type_hints=type_hints,
        sql_return_type=sql_return_type,
        base_return_type_name=base_return_type_name,
        docstring_info=docstring_info,
        parameters=parameters,
        function_body=function_body,
        indent_unit=indent_unit,
    )


def generate_sql_function_body(
    func: Callable[..., Any],
    catalog: str,
    schema: str,
    replace: bool = False,
    dependencies: Optional[list[str]] = None,
    environment_version: str = "None",
    credentials: Optional[list[Union[str, ServiceCredential]]] = None,
    secrets: Optional[list[str]] = None,
) -> str:
    """
    Generate SQL body for creating the function in Unity Catalog.

    Args:
        func: The Python callable function to convert into a UDF.
        catalog: The catalog name.
        schema: The schema name.
        replace: Whether to replace the function if it already exists. Defaults to False.
        dependencies: An optional list of PyPI dependencies for the function to utilize in the execution environment
        environment_version: The version of the environment to use for the function. Defaults to "None".
        credentials: An optional list of service credentials to make available to the function.
        secrets: An optional list of Unity Catalog secrets to make available to the function.

    Returns:
        SQL statement for creating the UDF.
    """

    metadata = extract_function_metadata(func)

    sql_metadata = create_sql_metadata(metadata)

    sql_body = assemble_sql_body(
        catalog,
        schema,
        metadata.func_name,
        sql_metadata.sql_params,
        metadata.sql_return_type,
        sql_metadata.func_comment,
        sql_metadata.indented_body,
        replace,
        dependencies,
        environment_version,
        credentials,
        secrets,
    )

    return sql_body


def generate_wrapped_sql_function_body(
    primary_func: Callable[..., Any],
    functions: list[Callable[..., Any]],
    catalog: str,
    schema: str,
    replace: bool = False,
    dependencies: Optional[list[str]] = None,
    environment_version: str = "None",
    credentials: Optional[list[Union[str, ServiceCredential]]] = None,
    secrets: Optional[list[str]] = None,
) -> str:
    """
    Generate SQL body for creating the function in Unity Catalog.

    Args:
        primary_func: The primary Python callable function to convert into a UDF.
        functions: List of additional functions to be wrapped.
        catalog: The catalog name.
        schema: The schema name.
        replace: Whether to include the 'OR REPLACE' clause.
        dependencies: An optional list of PyPI dependencies for the function to utilize in the execution environment
        environment_version: The version of the environment to use for the function. Defaults to "None".
        credentials: An optional list of service credentials to make available to the function.
        secrets: An optional list of Unity Catalog secrets to make available to the function.

    Returns:
        SQL statement for creating the UDF.
    """

    primary_metadata = extract_function_metadata(primary_func)
    primary_metadata.function_body = inline_wrapped_functions(functions, primary_metadata)

    sql_metadata = create_sql_metadata(primary_metadata)

    sql_body = assemble_sql_body(
        catalog,
        schema,
        primary_metadata.func_name,
        sql_metadata.sql_params,
        primary_metadata.sql_return_type,
        sql_metadata.func_comment,
        sql_metadata.indented_body,
        replace,
        dependencies,
        environment_version,
        credentials,
        secrets,
    )

    return sql_body


def create_sql_metadata(function_metadata: FunctionMetadata) -> SQLMetadata:
    """
    Create SQL body for creating the function in Unity Catalog.

    Args:
        function_metadata: The metadata of the function.

    Returns:
        SQLMetadata object containing the metadata for sql body creation.
    """
    sql_params = []
    for param_info in function_metadata.parameters:
        sql_param_parts = [param_info["name"], param_info["sql_type"]]
        if param_info["parameter_default"] is not None:
            sql_param_parts.append(f"DEFAULT {param_info['parameter_default']}")
        if param_info["comment"]:
            sql_param_parts.append(f"COMMENT '{param_info['comment']}'")
        sql_param = " ".join(sql_param_parts)
        sql_params.append(sql_param)

    indented_body = to_databricks_body(
        function_metadata.function_body, function_metadata.indent_unit
    )

    func_comment = function_metadata.docstring_info.description.replace("'", '"')

    return SQLMetadata(sql_params, func_comment, indented_body)


def validate_return_type(func_name: str, type_hints: dict[str, Any]) -> str:
    """
    Validates and returns the SQL return type for the function.

    Ensures that the return type is properly specified and supported for SQL conversion.

    Args:
        func_name: The name of the function.
        type_hints: The type hints of the function.

    Returns:
        The corresponding SQL return type.
    """

    if "return" not in type_hints:
        raise ValueError(
            f"Return type for function '{func_name}' is not defined. Please provide a return type."
        )

    return_type_hint = type_hints["return"]
    if return_type_hint is None or return_type_hint is type(None):
        return "NULL"
    try:
        sql_return_type = validate_type_hint(return_type_hint)
    except ValueError as e:
        base_msg = f"Error in return type for function '{func_name}': {return_type_hint}."
        origin = get_origin(return_type_hint)
        args = get_args(return_type_hint)

        if (origin in (list, tuple, dict) and not args) or (
            return_type_hint in (list, tuple, dict)
        ):
            base_msg += (
                " Please define the inner types, e.g., List[int], Tuple[str, ...], Dict[str, int]."
            )
        elif origin in (Union, UnionType) or return_type_hint is Union:
            base_msg += " Union types are not supported in return types."
        elif return_type_hint is Any:
            base_msg += " 'Any' type is not supported. Please specify a concrete return type."
        else:
            base_msg += f" Unsupported return type: {return_type_hint}."

        raise ValueError(base_msg) from e
    return sql_return_type


def check_docstring_signature_consistency(
    doc_params: Optional[dict[str, str]], signature_params: Set[str], func_name: str
) -> None:
    """
    Checks for inconsistencies between docstring parameters and function signature parameters.
    Issues warnings if there are mismatches.

    Args:
        doc_params (Optional[dict[str, str]]): Parameters documented in the docstring.
        signature_params (Set[str]): Parameters present in the function signature.
        func_name (str): The name of the function being checked.

    Returns:
        None
    """
    params_in_doc = set(doc_params.keys() or {})

    if extra_in_doc := params_in_doc - signature_params:
        warnings.warn(
            f"In function '{func_name}': The following parameters are documented in the docstring but not present in the function signature: {', '.join(sorted(extra_in_doc))}",
            UserWarning,
            stacklevel=2,
        )

    if extra_in_signature := signature_params - params_in_doc:
        warnings.warn(
            f"In function '{func_name}': The following parameters are present in the function signature but not documented in the docstring: {', '.join(sorted(extra_in_signature))}",
            UserWarning,
            stacklevel=2,
        )

    if doc_params and not signature_params:
        warnings.warn(
            f"In function '{func_name}': Docstring defines parameters, but the function has no parameters in its signature.",
            UserWarning,
            stacklevel=2,
        )

    if not doc_params and signature_params:
        warnings.warn(
            f"In function '{func_name}': Function has parameters in its signature, but the docstring does not document any parameters.",
            UserWarning,
            stacklevel=2,
        )


def _split_generic_types(s: str) -> list[str]:
    """
    Split a generic type string into its components, ignoring commas inside nested generics
    and type parameters. For example, "STRING, MAP<STRING, INT>, DECIMAL(38, 18)" becomes
    ["STRING", "MAP<STRING, INT>", "DECIMAL(38, 18)"].
    """
    parts = []
    current_chars = []
    depth = 0
    for ch in s:
        if ch in "<(":
            depth += 1
        elif ch in ">)":
            depth -= 1

        if ch == "," and depth == 0:
            parts.append("".join(current_chars).strip())
            current_chars = []
        else:
            current_chars.append(ch)
    if current_chars:
        parts.append("".join(current_chars).strip())
    return parts


def _python_type_annotation(python_type: type) -> str:
    """
    Returns the annotation of a Python type in a reconstructed function. Types of the `datetime`
    module are qualified while `Decimal` and `Variant` are not, so the definition needs only
    `import datetime`, `from decimal import Decimal` and `from unitycatalog.ai.core.types import Variant`.
    """
    if python_type.__module__ == "datetime":
        return f"datetime.{python_type.__name__}"
    return python_type.__name__


# SQL type-text aliases whose canonical key is in SQL_TYPE_TO_PYTHON_TYPE_MAPPING.
_SQL_TYPE_ALIASES = {
    "INTEGER": "INT",
    "SMALLINT": "SHORT",
    "TINYINT": "BYTE",
    "TIMESTAMP_LTZ": "TIMESTAMP",
    "VARCHAR": "STRING",
}


def _parse_sql_data_type(type_str: str) -> str:
    """
    Convert a full SQL type string (e.g. "MAP<STRING, ARRAY<STRING>>")
    into a Python type annotation string (e.g. "dict[str, list[str]]").
    """
    type_str = type_str.strip()

    if "<" not in type_str:
        upper_type = type_str.upper()
        base_type = _base_type_name(upper_type)
        base_type = _SQL_TYPE_ALIASES.get(base_type, base_type)
        # Year-month intervals have no Python stdlib type; annotate them as `str` rather than
        # `datetime.timedelta`, which only represents day-time intervals.
        if base_type == "INTERVAL" and re.search(r"\b(YEAR|MONTH)\b", upper_type):
            return "str"
        mapped = SQL_TYPE_TO_PYTHON_TYPE_MAPPING.get(base_type)
        if mapped is None:
            return type_str.lower()
        return _python_type_annotation(mapped[0] if isinstance(mapped, tuple) else mapped)

    outer, inner = type_str.split("<", 1)
    outer = outer.strip().upper()
    inner = inner.rsplit(">", 1)[0].strip()

    parts = _split_generic_types(inner)

    # recurse
    parsed_parts = [_parse_sql_data_type(part) for part in parts]

    # NB: For Python tuples, we map both tuple and list to the SQL ARRAY type.
    # Since we can't disambiguate between them in the SQL type string, we assume that
    # the collection container type is list for simplicity's sake, which is the first
    # mapping entry in SQL_TYPE_TO_PYTHON_TYPE_MAPPING for ARRAY types.
    if outer == "ARRAY":
        return f"list[{parsed_parts[0]}]"
    elif outer == "MAP":
        return f"dict[{parsed_parts[0]}, {parsed_parts[1]}]"
    elif outer == "STRUCT":
        return "dict"
    else:
        return f"{outer.lower()}[{', '.join(parsed_parts)}]"


def _reconstruct_docstring(function_info: "FunctionInfo", max_width: int = 100) -> str:
    """
    Reconstruct a Google-style docstring from a FunctionInfo object.

    This function rebuilds:
      - The function description from function_info.comment.
      - An "Args:" section from each parameter's comment.
      - A "Returns:" section using the return type (from full_data_type).

    Each section is word-wrapped to a maximum width of `max_width` characters,
    wrapping only at full words.

    Returns:
        A string representing the reconstructed docstring (with triple quotes and proper indentation).
    """
    doc_lines = []

    # Overall function description.
    if hasattr(function_info, "comment") and function_info.comment:
        description = function_info.comment.strip()
        wrapped_description = fill(description, width=max_width)
        doc_lines.append(wrapped_description)

    # Build the Args: section.
    if function_info.input_params and function_info.input_params.parameters:
        doc_lines.append("")  # Blank line.
        doc_lines.append("Args:")
        for param in function_info.input_params.parameters:
            param_comment = (getattr(param, "comment", None) or "").strip()
            arg_comment = f": {param_comment}" if param_comment else ""
            arg_line = param.name + arg_comment
            wrapped_arg = fill(
                arg_line,
                width=max_width,
                initial_indent=PRIMARY_INDENT,
                subsequent_indent=WRAPPED_INDENT + PRIMARY_INDENT,
            )
            doc_lines.append(wrapped_arg)

    # Build the Returns: section.
    return_type_str = _parse_sql_data_type(function_info.full_data_type)
    doc_lines.append("")
    doc_lines.append("Returns:")
    wrapped_return = fill(
        return_type_str,
        width=max_width,
        initial_indent=PRIMARY_INDENT,
        subsequent_indent=WRAPPED_INDENT + PRIMARY_INDENT,
    )
    doc_lines.append(wrapped_return)

    if not doc_lines:
        return ""

    indented_doc = "\n".join(PRIMARY_INDENT + line for line in doc_lines)
    escaped_doc = indented_doc.replace("\\", "\\\\").replace('"""', '\\"\\"\\"')
    return f'    """\n{escaped_doc}\n    """\n'


def _parse_routine_definition(routine_definition: str) -> str:
    """
    Normalize the indentation of a function body to a standard 4-space indent.

    This function processes a raw routine definition string by:
      1. Moving it with `shift_stored_body` so that its statements start at 4 spaces. Lines
         that continue a multi-line string literal move by the same number of columns, which
         restores their values. The remaining steps keep those lines as they are.
      2. Determining the "standard" indent (i.e. the minimum nonzero indent, past those 4
         spaces, among the lines that start a statement).
      3. Calculating an indent factor as max(1, 4 // indent_standard) to scale the original
         indentation to a 4-space baseline.
      4. For each nonempty line outside a string literal, computing the new indent level as:
             new_indent = (original indent) * indent_factor
         and reformatting the line with that indent after the 4 spaces.

    NB:
      - The methodology assumes that the smallest nonzero indent past the 4-space margin among
        the lines that start a statement represents the "unit" of indentation in the original
        text.
      - If such an indent is found, the indent_factor scales all indentations so that a unit
        smaller than 4 spaces becomes 4 spaces. For example, if the original unit is 2 spaces,
        the factor will be 2 (i.e. 4 // 2), converting a 2-space indent to 4 spaces and a
        6-space indent to 12 spaces. A unit of 4 spaces or more gives a factor of 1.
      - If no nonzero indent is found (i.e. baseline is 0), the indent_factor defaults to 1,
        and every nonempty line outside a string literal is given a fixed indent of 4 spaces.
      - This approach preserves the relative indentation of nested blocks while standardizing
        the overall appearance of the function body.

    Args:
        routine_definition (str): The raw routine definition string with its original indentation.

    Returns:
        str: The normalized function body, where each nonempty line outside a string literal is reindented
        based on a 4-space standard.
    """
    shifted = shift_stored_body(routine_definition.rstrip())
    string_lines, statement_lines = classify_lines(shifted)
    lines = shifted.split("\n")

    def indent_past_primary(line: str) -> int:
        return len(line) - len(line.lstrip()) - len(PRIMARY_INDENT)

    indent_standard = min(
        [
            indent_past_primary(lines[index])
            for index in statement_lines
            if indent_past_primary(lines[index]) > 0
        ],
        default=0,
    )
    indent_factor = max(1, 4 // indent_standard) if indent_standard > 0 else 1
    normalized_lines = []
    for index, line in enumerate(lines):
        if index in string_lines:
            normalized_lines.append(line)
        elif line.strip():
            indent_level = indent_past_primary(line) * indent_factor
            normalized_lines.append(PRIMARY_INDENT + " " * indent_level + line.lstrip())
        else:
            normalized_lines.append("")
    return "\n".join(normalized_lines)


def _signature_imports(annotations: list[str], defaults: list[str]) -> str:
    """
    Returns the import statements that the annotations and defaults of a signature need. Only
    the annotations can need the package's `Variant`, so a default's text does not add it.
    """
    annotation_text = " ".join(annotations)
    source_text = " ".join([*annotations, *defaults])
    stdlib_imports = []
    if "datetime." in source_text:
        stdlib_imports.append("import datetime")
    if "Decimal" in source_text:
        stdlib_imports.append("from decimal import Decimal")
    package_imports = []
    if re.search(r"\bVariant\b", annotation_text):
        package_imports.append("from unitycatalog.ai.core.types import Variant")
    groups = ["\n".join(group) for group in (stdlib_imports, package_imports) if group]
    return "\n\n".join(groups) + "\n" if groups else ""


def _signature_defaults(
    function_info: "FunctionInfo", params: list[Any], param_types: list[str]
) -> list[Optional[str]]:
    """
    Returns the Python source of each parameter's default, or None where the signature gets no
    default. A default that is a SQL expression, such as current_date(), has no Python value, so
    that parameter and every parameter before it get no default, which keeps the signature valid.
    """
    # Imported here since function_processing_utils imports this module.
    from unitycatalog.ai.core.utils.function_processing_utils import (
        is_literal_default,
        process_function_parameter_defaults,
    )

    try:
        values = process_function_parameter_defaults(function_info)
        defaults = [
            _default_source(param, param_type, values[param.name])
            if param.parameter_default is not None
            and is_literal_default(param.parameter_default, values[param.name])
            else None
            for param, param_type in zip(params, param_types, strict=True)
        ]
    except (TypeError, RecursionError, MemoryError):
        # An unreadable or unrenderable default, such as an unhashable MAP key, gives no default.
        return [None] * len(params)
    last_required = max((i for i, default in enumerate(defaults) if default is None), default=0)
    return [None] * last_required + defaults[last_required:]


# Python 3.11 and later also accept the basic ISO 8601 forms, such as 20240115 or a time of
# 103000, and a fraction of any length up to 6 digits, while 3.10 reads only the extended forms
# with a fraction of 3 or 6 digits, so only those give the same signature on every version.
_ISO_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_ISO_DATETIME_RE = re.compile(
    r"\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.(\d{3}|\d{6}))?)?(Z|[+-]\d{2}:\d{2})?)?"
)

# Annotations of values that a parsed literal never holds: it reads a DECIMAL element as a float
# and a DATE or TIMESTAMP element as a string.
_NON_LITERAL_TYPE_RE = re.compile(r"\bDecimal\b|\bdatetime\.")


def _has_non_finite(value: Any) -> bool:
    if isinstance(value, complex):
        return not (math.isfinite(value.real) and math.isfinite(value.imag))
    if isinstance(value, float):
        return not math.isfinite(value)
    if isinstance(value, (list, tuple, set)):
        return any(_has_non_finite(v) for v in value)
    if isinstance(value, dict):
        return any(_has_non_finite(k) or _has_non_finite(v) for k, v in value.items())
    return False


def _default_source(param: Any, param_type: str, value: Any) -> Optional[str]:
    """
    Returns the Python source of a parsed default, converted the way execution converts it, or
    None when the signature should have no default for it.
    """
    # repr of inf or nan is not valid source.
    if _has_non_finite(value):
        return None
    is_container = isinstance(value, (list, tuple, set, dict))
    if is_container and value and _NON_LITERAL_TYPE_RE.search(param_type):
        # The parsed elements do not match the annotated element type.
        return None
    if isinstance(value, str) and (
        (param_type == "datetime.date" and not _ISO_DATE_RE.fullmatch(value))
        or (param_type == "datetime.datetime" and not _ISO_DATETIME_RE.fullmatch(value))
    ):
        return None
    try:
        converted = convert_json_argument(param.name, value, _parameter_type(param))
    except (ValueError, TypeError):
        return None
    if is_container and converted != value:
        # Execution would change elements, such as a DATE string in a STRUCT, that the literal
        # cannot hold with the signature's imports.
        return None
    return repr(converted)


_GENERATED_NAME_PREFIX = "_uc_"

# Reserved dunder names that the namespace a function runs in defines itself: the local runner
# sets `__file__`, and `exec` adds `__builtins__`. A body that reads one of them means that
# metadata, not the function, so `_self_reference_alias` leaves them alone. The other metadata
# names that a namespace defines (`__name__`, `__doc__`, ...) are builtins-module attributes and
# are skipped for that reason.
_NAMESPACE_DEFINED_DUNDER_NAMES = frozenset({"__builtins__", "__file__"})

# Dunder names that a generated definition must not take. `__debug__` is a SyntaxError as a def
# name. The others are module metadata or module hooks that Python or this library reads from the
# namespace the function is defined in: `_ExecNamespace` copies `__builtins__`, `__name__`,
# `__package__` and `__spec__`, the subprocess runner sets `__file__` and finds the function with
# `getattr` on its module (which `__dict__` and `__class__` would answer instead), and a caller's
# namespace uses `__annotations__`, `__doc__` and the rest. A function bound to one of them
# would break the namespace or the runner. Any other dunder name is a valid Python name, and a
# body that calls itself by it keeps working only while the name is unchanged.
_RESERVED_DUNDER_NAMES = frozenset(
    {
        "__debug__",
        "__builtins__",
        "__name__",
        "__package__",
        "__spec__",
        "__loader__",
        "__doc__",
        "__file__",
        "__cached__",
        "__path__",
        "__all__",
        "__annotations__",
        "__dict__",
        "__class__",
        "__getattr__",
        "__dir__",
    }
)


def generated_function_name(name: str) -> str:
    """
    Returns the Python symbol name for a catalog function, from the name alone.

    A catalog name that Python cannot use as written in a ``def`` statement gets an ``_uc_``
    prefix, for example ``_uc_return``. That covers a keyword such as ``return`` or ``class``,
    a name that is not an identifier (``my-func`` becomes ``_uc_my_func``), one of the dunder names
    in ``_RESERVED_DUNDER_NAMES`` (``__debug__``, ``__builtins__``, ``__file__``,
    ``__annotations__`` and other module metadata), and a name that changes under NFKC normalization
    (``ﬁ`` becomes ``_uc_fi``), which Python would bind as a different name. Soft keywords such
    as ``match`` and ``type`` are valid names and stay as they are. Any other name is returned
    unchanged.

    The catalog name itself is unchanged: it stays the lookup key in ``func_cache`` and the name
    callers pass to ``execute_function``. Only the generated definition uses the prefixed name,
    so ``get_function_source`` emits ``def _uc_return(...)`` and ``get_function_as_callable``
    binds ``_uc_return`` in the namespace it registers the function in. Whether a builtin name
    also needs the prefix depends on the function body; see ``_python_symbol``.
    """
    if (
        keyword.iskeyword(name)
        or not name.isidentifier()
        or unicodedata.normalize("NFKC", name) != name
        or name in _RESERVED_DUNDER_NAMES
    ):
        normalized = unicodedata.normalize("NFKC", name)
        safe = "".join(ch if ("_" + ch).isidentifier() else "_" for ch in normalized)
        return _GENERATED_NAME_PREFIX + safe
    return name


def _global_symbols(probe: str, name: str) -> List["symtable.Symbol"]:
    """
    Returns the symbols named `name` that are global in the function defined by the source
    `probe`, in its body, its nested functions, lambdas, comprehensions or class bodies.
    Parameters, locals, closures over locals and attributes do not count. A source that does not
    compile has none.
    """
    try:
        pending = list(symtable.symtable(probe, "<uc>", "exec").get_children())
    except (SyntaxError, ValueError):
        return []
    found = []
    while pending:
        table = pending.pop()
        try:
            symbol = table.lookup(name)
            if symbol.is_global():
                found.append(symbol)
        except KeyError:
            pass
        pending.extend(table.get_children())
    return found


def _binds_locally(probe: str, name: str) -> bool:
    """
    Returns whether the function defined by the source `probe` binds `name` as a local or a
    parameter in its own scope. A source that does not compile binds nothing.
    """
    try:
        table = symtable.symtable(probe, "<uc>", "exec").get_children()[0]
        return table.lookup(name).is_local()
    except (SyntaxError, ValueError, KeyError):
        return False


def _probe_source(param_names: List[str], shifted_body: str) -> str:
    return f"def _p({', '.join(param_names)}):\n{shifted_body}\n"


def _python_symbol(
    name: str,
    param_names: List[str],
    routine_definition: str,
    shifted_body: Optional[str] = None,
) -> str:
    """
    Returns the Python symbol that both generators write in `def <symbol>(...)`.

    It is `generated_function_name(name)` and, when that leaves the name as it is, the name with
    an ``_uc_`` prefix if the name is a builtin that the body reads as a global. Without the
    prefix, a function ``sum`` whose body calls ``sum(...)`` would call itself instead of the
    builtin. The builtin wins over a body that meant to recurse on its own builtin name, and a
    function whose body does not read the builtin keeps its name. Only the body counts, not the
    annotations, defaults or imports of the signature. `shifted_body` is the stored body already
    laid out by `shift_stored_body`, to save laying it out twice.
    """
    symbol = generated_function_name(name)
    if symbol != name or name not in vars(builtins):
        return symbol
    if shifted_body is None:
        shifted_body = shift_stored_body(routine_definition)
    reads_builtin = bool(_global_symbols(_probe_source(param_names, shifted_body), name))
    return _GENERATED_NAME_PREFIX + name if reads_builtin else name


def _self_reference_alias(
    name: str,
    symbol: str,
    param_names: List[str],
    routine_definition: str,
    shifted_body: Optional[str] = None,
) -> str:
    """
    Returns the statement that keeps a function able to call itself by its catalog name after
    `_python_symbol` renamed it, or an empty string when none is needed.

    A body that recurses on a name that is a plain identifier, such as the reserved dunder
    ``__all__`` or the NFKC form ``fi`` of ``ﬁ``, would find nothing under that name once the def
    is ``_uc_<name>``. The statement ``<name> = globals().get(<name>, <symbol>)`` at the start of
    the body binds the name inside the function, to the namespace's own value when the namespace
    has one, and to the function otherwise. A body that reads a name that the namespace binds
    therefore keeps reading it, and a recursive call reaches the function, while the
    module-level name stays unbound and the module metadata is left alone. It is added only when
    the body reads the name as a global and does not declare it ``global``, and when the body
    binds neither the symbol nor ``globals`` itself, since the statement reads both. It is never
    added for a builtin name, where the builtin wins (see ``_python_symbol``), or for a name that
    the namespace defines itself (``_NAMESPACE_DEFINED_DUNDER_NAMES``), where the namespace's
    value wins.
    """
    alias = unicodedata.normalize("NFKC", name)
    if (
        symbol == name
        or alias == symbol
        or not alias.isidentifier()
        or keyword.iskeyword(alias)
        or alias in vars(builtins)
        or alias in _NAMESPACE_DEFINED_DUNDER_NAMES
    ):
        return ""
    if shifted_body is None:
        shifted_body = shift_stored_body(routine_definition)
    probe = _probe_source(param_names, shifted_body)
    uses = _global_symbols(probe, alias)
    if (
        not uses
        or any(use.is_declared_global() for use in uses)
        or _binds_locally(probe, symbol)
        or _binds_locally(probe, "globals")
    ):
        return ""
    return f"{PRIMARY_INDENT}{alias} = globals().get({alias!r}, {symbol})\n"


def defined_function_name(source: str) -> str:
    """
    Returns the name of the first top-level function that `source` defines. That is the Python
    symbol the generators wrote, so a loader can find the function without recomputing the name.

    Raises:
        ValueError: If `source` is not valid Python, or defines no function.
    """
    try:
        module_ast = ast.parse(source)
    except SyntaxError as e:
        raise ValueError("Invalid Python source code") from e

    for node in module_ast.body:
        if isinstance(node, ast.FunctionDef):
            return node.name
    raise ValueError("No function definition found in the provided source code.")


_CATALOG_NAME_ATTRIBUTE = "_uc_catalog_name"


def load_function_info_as_callable(
    function_info: "FunctionInfo", register_function: bool = True, namespace: Optional[dict] = None
) -> Callable[..., Any]:
    """
    Rebuilds the Python callable of `function_info` with `load_function_from_string`, and
    records the catalog name on it.

    Two catalog names can share one Python symbol (``my-func`` and ``my@func`` are both
    ``_uc_my_func``, and a function named ``sum`` that reads the builtin is ``_uc_sum``, as
    is a function that is named ``_uc_sum``). Registering the second in the `namespace` of the
    first would silently replace it and change what its other callers compute, so this raises
    a ``ValueError`` instead. Loading the same catalog name again, for example from another
    catalog or schema, replaces the earlier callable as it always did.
    """
    source = dynamically_construct_python_function(function_info)
    if register_function and namespace is not None:
        symbol = defined_function_name(source)
        holder = getattr(namespace.get(symbol), _CATALOG_NAME_ATTRIBUTE, None)
        if holder is not None and holder != function_info.name:
            raise ValueError(
                f"Cannot register function '{function_info.name}' as '{symbol}': the namespace "
                f"already holds the function '{holder}' under that name."
            )
    func = load_function_from_string(
        source, register_function=register_function, namespace=namespace
    )
    setattr(func, _CATALOG_NAME_ATTRIBUTE, function_info.name)
    return func


def dynamically_construct_python_function(
    function_info: "FunctionInfo",
) -> str:
    """
    Construct a Python function from the given FunctionInfo object.

    Note: This function will not recreate the original docstring of the function.

    Args:
        function_info: The FunctionInfo object containing the function metadata.

    Returns:
        The re-constructed function definition as a string, preceded by the imports that its
        annotations need.
    """
    if isinstance(function_info.routine_body, str):
        function_type = function_info.routine_body
    else:
        function_type = function_info.routine_body.value

    if function_type != "EXTERNAL":
        raise NotImplementedError(
            f"routine_body {function_type} is not supported. Only 'EXTERNAL' Python body extraction is supported."
        )

    params = (function_info.input_params and function_info.input_params.parameters) or []
    param_types = [_parse_sql_data_type(param.type_text) for param in params]
    defaults = _signature_defaults(function_info, params, param_types)
    param_names = [
        f"{param.name}: {param_type}" + (f" = {default}" if default is not None else "")
        for param, param_type, default in zip(params, param_types, defaults, strict=True)
    ]
    return_type = _parse_sql_data_type(function_info.full_data_type)
    symbol = _python_symbol(
        function_info.name,
        [param.name for param in params],
        function_info.routine_definition,
    )
    function_head = f"{symbol}({', '.join(param_names)}) -> {return_type}"
    func_def = _signature_imports([*param_types, return_type], [*filter(None, defaults)])
    if func_def:
        func_def += "\n\n"
    func_def += f"def {function_head}:\n"

    docstring = _reconstruct_docstring(function_info)
    if docstring:
        func_def += docstring

    func_def += _self_reference_alias(
        function_info.name,
        symbol,
        [param.name for param in params],
        function_info.routine_definition,
    )
    adjusted_body = _parse_routine_definition(function_info.routine_definition)
    func_def += adjusted_body + "\n"

    return func_def


def get_callable_definition(function_info: "FunctionInfo") -> str:
    """
    Construct a Python function from the given FunctionInfo without docstring, comments, or types.
    This funciton is purely used for local or sandboxed function execution encapsulated within a call to
    `execute_function` and is not intended to be used for retrieving a callable definition.
    Use `get_python_callable` instead if you want the original callable definition.

    Args:
        function_info: The FunctionInfo object containing the function metadata.

    Returns:
        The minimal re-constructed function definition.
    """

    if isinstance(function_info.routine_body, str):
        function_type = function_info.routine_body
    else:
        function_type = function_info.routine_body.value

    if function_type != "EXTERNAL":
        raise NotImplementedError(
            f"routine_body {function_type} is not supported. Only 'EXTERNAL' Python body extraction is supported."
        )
    param_names = []
    if function_info.input_params and function_info.input_params.parameters:
        param_names = [param.name for param in function_info.input_params.parameters]
    body = shift_stored_body(function_info.routine_definition)
    symbol = _python_symbol(
        function_info.name, param_names, function_info.routine_definition, shifted_body=body
    )
    alias = _self_reference_alias(
        function_info.name,
        symbol,
        param_names,
        function_info.routine_definition,
        shifted_body=body,
    )
    function_head = f"{symbol}({', '.join(param_names)})"
    return f"def {function_head}:\n{alias}{body}\n"
