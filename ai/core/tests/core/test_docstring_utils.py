import pytest

from unitycatalog.ai.core.utils.docstring_utils import DocstringInfo, parse_docstring


def test_parse_docstring_empty():
    with pytest.raises(ValueError, match="Docstring is empty"):
        parse_docstring("")


def test_parse_docstring_missing_description():
    docstring = """
    Args:
        x: The input value.
    Returns:
        int: The input value incremented by one.
    """
    with pytest.raises(ValueError, match="Function description is missing"):
        parse_docstring(docstring)


def test_parse_docstring_single_line_single_param():
    docstring = """
    Add one to the input.

    Args:
        x: The input value.
    Returns:
        int: The input value incremented by one.
    """
    expected = DocstringInfo(
        description="Add one to the input.",
        params={"x": "The input value."},
        returns="int: The input value incremented by one.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_multiple_params():
    docstring = """
    Calculate the area of a rectangle.

    Args:
        width: The width of the rectangle.
        height: The height of the rectangle.
    Returns:
        float: The area of the rectangle.
    """
    expected = DocstringInfo(
        description="Calculate the area of a rectangle.",
        params={"width": "The width of the rectangle.", "height": "The height of the rectangle."},
        returns="float: The area of the rectangle.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_multi_line_param_description_with_colon():
    docstring = """
    Add one to the input.

    Args:
        x: The input value.
            For example: 4
    Returns:
        int: The input value incremented by one.
    """
    expected = DocstringInfo(
        description="Add one to the input.",
        params={"x": "The input value. For example: 4"},
        returns="int: The input value incremented by one.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_no_params():
    docstring = """
    Get the current timestamp.

    Returns:
        str: The current timestamp in ISO format.
    """
    expected = DocstringInfo(
        description="Get the current timestamp.",
        params={},
        returns="str: The current timestamp in ISO format.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_google_style():
    docstring = """
    Calculate the sum of two numbers.

    Args:
        a (int): The first number.
        b (int): The second number.

    Returns:
        int: The sum of a and b.
    """
    expected = DocstringInfo(
        description="Calculate the sum of two numbers.",
        params={"a": "The first number.", "b": "The second number."},
        returns="int: The sum of a and b.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_malformed_missing_sections():
    docstring = """
    Just a simple description without parameters or return information.
    """
    expected = DocstringInfo(
        description="Just a simple description without parameters or return information.",
        params={},
        returns=None,
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_parameters_without_descriptions():
    docstring = """
    Process data.

    Args:
        data:
        config:
    Returns:
        bool: Success status.
    """
    expected = DocstringInfo(
        description="Process data.",
        params={"data": None, "config": None},
        returns="bool: Success status.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_returns_without_description():
    docstring = """
    Check if the user is active.

    Args:
        user_id: The ID of the user.

    Returns:
        bool:
    """
    expected = DocstringInfo(
        description="Check if the user is active.",
        params={"user_id": "The ID of the user."},
        returns="bool:",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_extra_colons_in_description():
    docstring = """
    Add one to the input.

    Args:
        x: The input value.
            Note: This should be an integer.
    Returns:
        int: The input value incremented by one.
    """
    expected = DocstringInfo(
        description="Add one to the input.",
        params={"x": "The input value. Note: This should be an integer."},
        returns="int: The input value incremented by one.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_multiple_colons_in_description():
    docstring = """
    Configure the server.

    Args:
        config: Server configuration.
            Details: Should include IP, port, and protocol.
            Example: ip=127.0.0.1, port=8080, protocol=http
    Returns:
        None:
    """
    expected = DocstringInfo(
        description="Configure the server.",
        params={
            "config": "Server configuration. Details: Should include IP, port, and protocol. Example: ip=127.0.0.1, port=8080, protocol=http"
        },
        returns="None:",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_improper_newline_formatting():
    docstring = """
    Concat some values.

    Args:

        x: The input value.

        y: Another input value.



        z: Another input value.

    Returns:
        str: The input values concatenated.
    
    """
    expected = DocstringInfo(
        description="Concat some values.",
        params={
            "x": "The input value.",
            "y": "Another input value.",
            "z": "Another input value.",
        },
        returns="str: The input values concatenated.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_generic_placeholder():
    docstring = """
    Concat some values.
    Args:
        x: The input value.
        y: Another input value.
        z: ...
    Returns: ...
    """
    expected = DocstringInfo(
        description="Concat some values.",
        params={
            "x": "The input value.",
            "y": "Another input value.",
            "z": "...",
        },
        returns="...",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_multiline_description():
    docstring = """


    Concat some values.

    
    This function concatenates the input values.


    And does some other things.
    Args:
        x: The input value.
        y: Another input value.
    Returns:
        str: The input values concatenated.
    """
    expected = DocstringInfo(
        description="Concat some values. This function concatenates the input values. And does some other things.",
        params={
            "x": "The input value.",
            "y": "Another input value.",
        },
        returns="str: The input values concatenated.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_single_line_invalid_structured_comments():
    docstring = """
    Concat some values.
    
    Args: x: The input value.
    Returns: str: The input values concatenated.
    """
    expected = DocstringInfo(
        description="Concat some values.",
        params={
            "x": "The input value.",
        },
        returns="str: The input values concatenated.",
    )
    result = parse_docstring(docstring)
    assert result == expected


@pytest.mark.parametrize(
    "heading",
    [
        "Attention",
        "Attributes",
        "Caution",
        "Danger",
        "Error",
        "Example",
        "Examples",
        "Hint",
        "Important",
        "Methods",
        "Note",
        "Notes",
        "Raise",
        "Raises",
        "Receive",
        "Receives",
        "References",
        "See Also",
        "Tip",
        "Todo",
        "Warn",
        "Warning",
        "Warnings",
        "Warns",
        "Yield",
        "Yields",
    ],
)
def test_parse_docstring_google_section_after_args_adds_no_params(heading):
    docstring = f"""
    Divide two numbers.

    Args:
        a: The dividend.
        b: The divisor.

    {heading}:
        ValueError: If b is zero.
        b: 0
    """
    expected = DocstringInfo(
        description="Divide two numbers.",
        params={"a": "The dividend.", "b": "The divisor."},
        returns=None,
    )
    assert parse_docstring(docstring) == expected


def test_parse_docstring_google_sections_around_returns():
    docstring = """
    Divide two numbers.

    Args:
        a: The dividend.

    Raises:
        ValueError: If b is zero.

    Returns:
        float: The quotient.

    Example:
        >>> divide(1, 2)
        0.5
    """
    expected = DocstringInfo(
        description="Divide two numbers.",
        params={"a": "The dividend."},
        returns="float: The quotient.",
    )
    assert parse_docstring(docstring) == expected


def test_parse_docstring_google_heading_inside_param_description():
    docstring = """
    Divide two numbers.

    Args:
        a: The dividend.
            Raises: an error when it is negative.
        b: The divisor.
    """
    expected = DocstringInfo(
        description="Divide two numbers.",
        params={
            "a": "The dividend. Raises: an error when it is negative.",
            "b": "The divisor.",
        },
        returns=None,
    )
    assert parse_docstring(docstring) == expected


@pytest.mark.parametrize("heading", ["Keyword Args", "Keyword Arguments", "Other Parameters"])
@pytest.mark.parametrize(
    ("section_before", "returns"),
    [
        ("", None),
        ("Note:\n        Division is exact.", None),
        ("Raises:\n        ValueError: If b is zero.", None),
        ("Returns:\n        The quotient.", "The quotient."),
    ],
)
def test_parse_docstring_google_parameter_sections_are_params(heading, section_before, returns):
    docstring = f"""
    Divide two numbers.

    Args:
        a: The dividend.

    {section_before}

    {heading}:
        b: The divisor.
    """
    expected = DocstringInfo(
        description="Divide two numbers.",
        params={"a": "The dividend.", "b": "The divisor."},
        returns=returns,
    )
    assert parse_docstring(docstring) == expected


def test_parse_docstring_google_parameter_section_without_args():
    docstring = """
    Divide two numbers.

    Returns:
        The quotient.

    Keyword Args:
        b: The divisor.
    """
    expected = DocstringInfo(
        description="Divide two numbers.",
        params={"b": "The divisor."},
        returns="The quotient.",
    )
    assert parse_docstring(docstring) == expected


def test_parse_docstring_google_params_named_like_sections():
    docstring = """
    Send a message.

    Args:
        note: The text to send.
        Example: A sample reply.
        raises (bool): Whether to raise on failure.
        Yields: The number of retries.
        Returns: The reply address.

    Note:
        note: unused
    """
    expected = DocstringInfo(
        description="Send a message.",
        params={
            "note": "The text to send.",
            "Example": "A sample reply.",
            "raises": "Whether to raise on failure.",
            "Yields": "The number of retries.",
            "Returns": "The reply address.",
        },
        returns=None,
    )
    assert parse_docstring(docstring) == expected


def test_parse_docstring_google_nested_args_in_param_description():
    docstring = """
    Call a function.

    Args:
        a: The function, documented with
            Args:
                x: Its input.
            Note: it must be pure.
        b: The input.

    Returns: float
    """
    expected = DocstringInfo(
        description="Call a function.",
        params={
            "a": "The function, documented with Args: x: Its input. Note: it must be pure.",
            "b": "The input.",
        },
        returns="float",
    )
    assert parse_docstring(docstring) == expected


def test_parse_docstring_google_misindented_returns():
    docstring = """
    Divide two numbers.

    Args:
        a: The dividend.

      Returns:
        The quotient.
    """
    expected = DocstringInfo(
        description="Divide two numbers.",
        params={"a": "The dividend."},
        returns="The quotient.",
    )
    assert parse_docstring(docstring) == expected


def test_parse_docstring_google_example_before_args():
    docstring = """
    Divide two numbers.

    Example:
        divide(1, 2)

    Args:
        a: The dividend.
    """
    expected = DocstringInfo(
        description="Divide two numbers. Example: divide(1, 2)",
        params={"a": "The dividend."},
        returns=None,
    )
    assert parse_docstring(docstring) == expected


def test_parse_docstring_rst_style():
    docstring = """
    Calculate the sum of two numbers.

    :param a: The first number.
    :type a: int
    :param b: The second number.
    :type b: int
    :returns: The sum of a and b.
    :rtype: int
    """
    expected = DocstringInfo(
        description="Calculate the sum of two numbers.",
        params={"a": "The first number.", "b": "The second number."},
        returns="The sum of a and b.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_rst_typed_params_and_return():
    docstring = """
    Configure and compute a value.

    :param int count: Number of items.
    :param dict[str, int] config: Mapping of option names to values.
    :return: The computed score.
    :raises ValueError: If count is negative.
    """
    expected = DocstringInfo(
        description="Configure and compute a value.",
        params={
            "count": "Number of items.",
            "config": "Mapping of option names to values.",
        },
        returns="The computed score.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_rst_multiline_directives():
    docstring = """
    Add two inputs together.

    :param x: The first value.
        For example: 4
    :type x: int or
        float
    :param y:
        The second value
        spanning two lines.
    :returns:
        The combined result
        of x and y.
    :rtype: float
    """
    expected = DocstringInfo(
        description="Add two inputs together.",
        params={
            "x": "The first value. For example: 4",
            "y": "The second value spanning two lines.",
        },
        returns="The combined result of x and y.",
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_rst_empty_param_and_type_only():
    docstring = """
    Process data.

    :type data: dict
    :param data:
    :param config: Configuration map.
    :rtype: bool
    """
    expected = DocstringInfo(
        description="Process data.",
        params={"data": None, "config": "Configuration map."},
        returns=None,
    )
    result = parse_docstring(docstring)
    assert result == expected


def test_parse_docstring_rst_missing_description():
    docstring = """
    :param x: The input value.
    :returns: The output value.
    """
    with pytest.raises(ValueError, match="Function description is missing"):
        parse_docstring(docstring)


@pytest.mark.parametrize(
    ("docstring", "expected"),
    [
        (
            # A field-like line inside a Google section stays part of the description.
            """
            Repeat a word.

            Args:
                word: The word. Example usage:
                    :rtype: int
                count: Number of repetitions.

            Returns:
                The repeated word.
            """,
            DocstringInfo(
                description="Repeat a word.",
                params={
                    "word": "The word. Example usage: :rtype: int",
                    "count": "Number of repetitions.",
                },
                returns="The repeated word.",
            ),
        ),
        (
            # Text after a metadata field and its indented body is kept.
            """
            Double a value.

            :type x: int or
                float

            Only positive inputs are supported.

            :param x: Input value.
            :rtype: int

            Results are cached.
            """,
            DocstringInfo(
                description=(
                    "Double a value. Only positive inputs are supported. Results are cached."
                ),
                params={"x": "Input value."},
                returns=None,
            ),
        ),
        (
            # Other fields inside a field list are skipped.
            """
            Echo a mode.

            :keyword mode: The mode.
            :kwtype mode: str
            :meta private:
            """,
            DocstringInfo(description="Echo a mode.", params={"mode": "The mode."}, returns=None),
        ),
        (
            """
            Compute a value.

            :parameter a: First.
            :arg b: Second.
            :argument c: Third.
            :key d: Fourth.
            :raise: Whenever.
            :except KeyError: Sometimes.
            :exception ValueError: Rarely.
            :returns: The value.
            """,
            DocstringInfo(
                description="Compute a value.",
                params={"a": "First.", "b": "Second.", "c": "Third.", "d": "Fourth."},
                returns="The value.",
            ),
        ),
        (
            # Field-like lines in an indented block of the description stay description.
            """
            Render this template::

                :param example: Example value.

            Args:
                text: Template text.
            """,
            DocstringInfo(
                description="Render this template:: :param example: Example value.",
                params={"text": "Template text."},
                returns=None,
            ),
        ),
    ],
)
def test_parse_docstring_rst_field_boundaries(docstring, expected):
    assert parse_docstring(docstring) == expected
