import re
from dataclasses import dataclass
from enum import Enum
from typing import Optional

PLACEHOLDER = "..."

_RST_PARAM_PATTERN = re.compile(
    r"^:(?:param|parameter|arg|argument|key|keyword)\s+([^:\s][^:]*):(.*)$"
)
_RST_RETURN_PATTERN = re.compile(r"^:returns?:(.*)$")
_RST_IGNORED_DIRECTIVE_PATTERN = re.compile(
    r"^:(?:type\s+[^:\s][^:]*|rtype|raises?(?:\s+[^:\s][^:]*)?|except(?:ion)?(?:\s+[^:\s][^:]*)?):"
)
_RST_FIELD_PATTERN = re.compile(r"^:[^:\s`][^:`]*:(?:\s|$)")
# Google section headings, as Sphinx Napoleon names them, whose bodies hold neither parameters nor
# the return value.
_GOOGLE_SKIPPED_SECTION_PATTERN = re.compile(
    r"^(?:Attention|Attributes|Caution|Danger|Error|Examples?|Hint|Important|Methods|Notes?|Raises?"
    r"|Receives?|References|See Also|Tip|Todo|Warn|Warnings?|Warns|Yields?):"
)
# Google section headings whose bodies describe parameters, as `Args:` does.
_GOOGLE_PARAM_SECTION_PATTERN = re.compile(r"^(?:Keyword Arg(?:ument)?s|Other Parameters):")


@dataclass
class DocstringInfo:
    """Dataclass to store parsed docstring information."""

    description: str
    params: Optional[dict[str, Optional[str]]]
    returns: Optional[str]


class State(Enum):
    DESCRIPTION = "DESCRIPTION"
    ARGS = "ARGS"
    RETURNS = "RETURNS"
    END = "END"


def parse_docstring(docstring: str) -> DocstringInfo:
    """
    Parses the docstring to extract the function description, parameter comments,
    and return value description.
    Handles both reStructuredText and Google-style docstrings.
    Args:
        docstring: The docstring to parse.
    Returns:
        DocstringInfo: A dataclass containing the parsed information.
    Raises:
        ValueError: If the docstring is empty or missing a function description.
    """

    if not docstring or not docstring.strip():
        raise ValueError(
            "Docstring is empty. Please provide a docstring with a function description."
        )

    sections = _split_docstring_sections(docstring)
    description = _parse_description(sections["description"])
    params = _parse_params(sections["args"])
    returns = _parse_returns(sections["returns"])

    return DocstringInfo(description=description, params=params, returns=returns)


def _split_docstring_sections(docstring: str) -> dict[str, list[str]]:
    """Splits the docstring into sections: description, args, and returns."""
    lines = docstring.strip().splitlines()
    sections: dict[str, list[str]] = {"description": [], "args": [], "returns": []}
    current_section: Optional[str] = "description"
    google_heading_indent: Optional[int] = None
    # Indentation of the first line in the body of the current Google section.
    google_body_indent: Optional[int] = None
    field_indent: Optional[int] = None
    # Indentation of the docstring body, as `inspect.cleandoc` computes it.
    base_indent = min((len(x) - len(x.lstrip()) for x in lines[1:] if x.strip()), default=0)
    section_titles = {"Args:": "args", "Arguments:": "args", "Returns:": "returns"}

    for line in lines:
        stripped_line = line.strip()
        indent = len(line) - len(line.lstrip())
        matched_section = False
        # Inside a Google section, a heading indented like the entries of its body, or deeper, is
        # an entry or the text of one.
        in_google_body = (
            google_heading_indent is not None
            and indent > google_heading_indent
            and (google_body_indent is None or indent >= google_body_indent)
        )
        for title, section in section_titles.items():
            if not in_google_body and stripped_line.startswith(title):
                current_section = section
                content = stripped_line[len(title) :].strip()
                if content:
                    sections[current_section].append(content)
                matched_section = True
                break
        if matched_section:
            google_heading_indent, google_body_indent = indent, None
            continue
        if google_heading_indent is not None:
            if not in_google_body:
                is_param_section = _GOOGLE_PARAM_SECTION_PATTERN.match(stripped_line) is not None
                if is_param_section or _GOOGLE_SKIPPED_SECTION_PATTERN.match(stripped_line):
                    current_section = "args" if is_param_section else None
                    google_heading_indent, google_body_indent = indent, None
                    continue
            if google_body_indent is None and stripped_line:
                google_body_indent = indent
            if current_section is not None:
                sections[current_section].append(line)
            continue

        # A field ends at a line indented no deeper than it; later text is description.
        is_field = _RST_FIELD_PATTERN.match(stripped_line) is not None
        if field_indent is not None and stripped_line and indent <= field_indent and not is_field:
            current_section, field_indent = "description", None
        if field_indent is None and indent > base_indent:
            # An indented block in the description, such as a literal block, holds no fields.
            sections["description"].append(line)
            continue

        if param_match := _RST_PARAM_PATTERN.match(stripped_line):
            current_section, field_indent = "args", indent
            leading_ws = line[:indent]
            param_name = param_match.group(1).split()[-1]
            desc = param_match.group(2).strip()
            formatted = (
                f"{leading_ws}{param_name}: {desc}" if desc else f"{leading_ws}{param_name}:"
            )
            sections["args"].append(formatted)
            continue

        if return_match := _RST_RETURN_PATTERN.match(stripped_line):
            current_section, field_indent = "returns", indent
            content = return_match.group(1).strip()
            if content:
                sections["returns"].append(content)
            continue

        # Skip metadata fields, and any other field inside a field list, with their bodies.
        if _RST_IGNORED_DIRECTIVE_PATTERN.match(stripped_line) or (
            field_indent is not None and is_field
        ):
            current_section, field_indent = None, indent
            continue

        if current_section is not None:
            sections[current_section].append(line)
    return sections


def _parse_description(lines: list[str]) -> str:
    description_lines = [line.strip() for line in lines if line.strip()]
    description = " ".join(description_lines).strip()
    if not description:
        raise ValueError(
            "Function description is missing in the docstring. Please provide a function description."
        )
    return description


def _parse_params(lines: list[str]) -> dict[str, Optional[str]]:
    parsed_params = {}
    if not lines:
        return parsed_params

    param_indent = None
    current_param = None
    param_description_lines = []

    for line in lines:
        if not line.strip():
            continue

        stripped_line = line.lstrip()
        indent = len(line) - len(stripped_line)

        if param_indent is None:
            param_indent = indent

        if indent < param_indent:
            current_param, param_description_lines = _finalize_current_param(
                parsed_params, current_param, param_description_lines
            )
            continue

        if ":" in stripped_line:
            param_part, desc_part = stripped_line.split(":", 1)
            param_name = _extract_param_name(param_part.strip())

            if indent == param_indent:
                current_param, param_description_lines = _finalize_current_param(
                    parsed_params, current_param, param_description_lines
                )
                current_param = param_name
                param_description_lines = [desc_part.strip()] if desc_part.strip() else []
            else:
                if current_param:
                    param_description_lines.append(stripped_line)
        else:
            if current_param:
                param_description_lines.append(stripped_line)

    _finalize_current_param(parsed_params, current_param, param_description_lines)
    return parsed_params


def _parse_returns(lines: list[str]) -> Optional[str]:
    if not lines:
        return None
    return_description = " ".join(line.strip() for line in lines if line.strip()).strip()
    if return_description == PLACEHOLDER:
        return PLACEHOLDER
    return return_description if return_description else None


def _finalize_current_param(
    parsed_params: dict, current_param: Optional[str], param_description_lines: list[str]
) -> tuple[Optional[str], list[str]]:
    if current_param is not None:
        description = " ".join(param_description_lines).strip()
        parsed_params[current_param] = description if description else None
    return None, []


def _extract_param_name(param_part: str) -> str:
    if "(" in param_part and param_part.endswith(")"):
        return param_part.split("(", 1)[0].strip()
    return param_part
