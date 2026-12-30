package io.unitycatalog.cli.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.FunctionInfo;
import io.unitycatalog.client.model.FunctionParameterInfo;
import io.unitycatalog.client.model.FunctionParameterInfos;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class PythonInvokerTest {

  private static final String PYTHON_ENGINE =
      Paths.get(System.getProperty("user.dir"), "etc", "data", "function", "python_engine.py")
          .toString();

  static Stream<Arguments> routineDefinitions() {
    return Stream.of(
        // As stored by the REST API, the Python client and unitycatalog-ai.
        Arguments.of("real newlines", "b = a + 1\nreturn b", "5", "6"),
        // As written in the CLI examples: --def "b = a + 1\nreturn b".
        Arguments.of("backslash-n separators", "b = a + 1\\nreturn b", "5", "6"),
        Arguments.of(
            "backslash-n inside a string literal", "s = \"x\\ny\"\nreturn len(s) + a", "10", "13"),
        Arguments.of("indented backslash-n separators", "  c = a * 2\\n  return c", "5", "10"),
        // As a triple-quoted Python string holds it.
        Arguments.of("indented real newlines", "\n    c = a * 3\n    return c\n", "5", "15"),
        Arguments.of(
            "indented with a comment at column 0",
            "    b = a + 1\\n# explanation\\n    return b",
            "5",
            "6"),
        Arguments.of(
            "backslash-n separators and a trailing newline", "b = a + 1\\nreturn b\n", "5", "6"),
        Arguments.of(
            "indented multi-line string",
            "    s = \"\"\"x\n    y\"\"\"\n    return len(s) + a",
            "0",
            "7"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("routineDefinitions")
  public void testRoutineDefinitionLines(
      String description, String body, String argument, String expected) throws ApiException {
    assertThat(PythonInvoker.invokePython(intFunction(body), PYTHON_ENGINE, argument).strip())
        .isEqualTo(expected);
  }

  static Stream<Arguments> failingRoutineDefinitions() {
    return Stream.of(
        Arguments.of(
            "raised error",
            "raise ValueError('a must be positive')",
            "ValueError: a must be positive"),
        Arguments.of("result that is not JSON", "return {a}", "TypeError:"),
        Arguments.of("syntax error", "return a +", "SyntaxError:"),
        Arguments.of(
            "statement at column 0 after an indented body",
            "    b = a + 1\nreturn b",
            "IndentationError: unexpected indent"),
        Arguments.of(
            "trailing statement at column 0 after an indented body",
            "    b = a + 1\n    return b\nraise ValueError('x')",
            "IndentationError: unexpected indent"),
        Arguments.of(
            "else at column 0 after an indented body",
            "    return a\nelse:\n    return 0",
            "IndentationError: unexpected indent"),
        Arguments.of("empty body", "", "SyntaxError: the routine definition has no statements"),
        Arguments.of(
            "comment-only body",
            "# nothing to run",
            "SyntaxError: the routine definition has no statements"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("failingRoutineDefinitions")
  public void testFunctionErrorFailsTheCall(String description, String body, String error) {
    assertThatThrownBy(() -> PythonInvoker.invokePython(intFunction(body), PYTHON_ENGINE, "5"))
        .isInstanceOf(ApiException.class)
        .hasMessageStartingWith("Python function failed with exit code 1: ")
        .hasMessageContaining(error);
  }

  // The server accepts these names, but Python cannot define a function under the first five, and
  // the last two are names that the engine itself uses.
  @ParameterizedTest
  @ValueSource(
      strings = {"get-weather", "fn@v2", "2fa_check", "lambda", "__debug__", "logging", "json"})
  public void testFunctionNamedUnlikeAPythonFunctionRuns(String name) throws ApiException {
    assertThat(
            PythonInvoker.invokePython(intFunction("return a + 1").name(name), PYTHON_ENGINE, "5")
                .strip())
        .isEqualTo("6");
  }

  @Test
  public void testFunctionCallsItselfByName() throws ApiException {
    FunctionInfo factorial = intFunction("return 1 if a <= 1 else a * fact(a - 1)").name("fact");
    assertThat(PythonInvoker.invokePython(factorial, PYTHON_ENGINE, "5").strip()).isEqualTo("120");
  }

  @Test
  public void testExitWithoutErrorOutputHasNoDanglingSeparator() {
    assertThatThrownBy(
            () ->
                PythonInvoker.invokePython(
                    intFunction("import sys\nsys.exit(3)"), PYTHON_ENGINE, "5"))
        .isInstanceOf(ApiException.class)
        .hasMessage("Python function failed with exit code 3");
  }

  @Test
  public void testTooFewArgumentsIsNotWrapped() {
    assertThatThrownBy(() -> PythonInvoker.invokePython(intFunction("return a"), PYTHON_ENGINE))
        .isInstanceOf(ApiException.class)
        .hasMessageStartingWith("Not enough parameters provided: 0, expected: 1");
  }

  static Stream<Arguments> longErrorOutputs() {
    return Stream.of(
        Arguments.of("exactly the limit", "b'x' * 4096", "x".repeat(4096)),
        Arguments.of("one byte over the limit", "b'y' + b'x' * 4096", "..." + "x".repeat(4096)),
        Arguments.of(
            "cut inside a UTF-8 character",
            "'\\u00e9'.encode() * 3000 + b'x'",
            "..." + "é".repeat(2047) + "x"),
        Arguments.of(
            "cut inside a 3-byte UTF-8 character",
            "'\\u20ac'.encode() * 3000 + b'xx'",
            "..." + "€".repeat(1364) + "xx"),
        Arguments.of(
            "cut inside a 4-byte UTF-8 character",
            "'\\U0001f600'.encode() * 3000 + b'x'",
            "..." + "😀".repeat(1023) + "x"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("longErrorOutputs")
  public void testErrorMessageKeepsTheEndOfLongErrorOutput(
      String description, String errorBytes, String errorOutput) {
    String body = "import sys\nsys.stderr.buffer.write(" + errorBytes + ")\nsys.exit(2)";
    assertThatThrownBy(() -> PythonInvoker.invokePython(intFunction(body), PYTHON_ENGINE, "5"))
        .isInstanceOf(ApiException.class)
        .hasMessage("Python function failed with exit code 2: " + errorOutput);
  }

  @Test
  @Timeout(60)
  public void testLargeErrorOutputDoesNotBlockTheCall() throws ApiException {
    String body = "import sys\nsys.stderr.write('x' * 1000000)\nreturn a";
    assertThat(PythonInvoker.invokePython(intFunction(body), PYTHON_ENGINE, "5").strip())
        .isEqualTo("5");
  }

  @Test
  public void testCallsLeaveNoErrorOutputFile(@TempDir Path tempDir)
      throws IOException, ApiException {
    PythonInvoker.invokePython(intFunction("return a"), PYTHON_ENGINE, tempDir, "5");
    assertThatThrownBy(
            () ->
                PythonInvoker.invokePython(
                    intFunction("raise ValueError('x')"), PYTHON_ENGINE, tempDir, "5"))
        .isInstanceOf(ApiException.class)
        .hasMessageContaining("ValueError: x");

    try (Stream<Path> files = Files.list(tempDir)) {
      assertThat(files).isEmpty();
    }
  }

  @Test
  public void testCallUsesTheGivenTempDir(@TempDir Path tempDir) {
    Path missing = tempDir.resolve("missing");

    assertThatThrownBy(
            () -> PythonInvoker.invokePython(intFunction("return a"), PYTHON_ENGINE, missing, "5"))
        .isInstanceOf(ApiException.class)
        .hasCauseInstanceOf(NoSuchFileException.class)
        .hasMessageContaining(missing.toString());
  }

  @Test
  public void testDeleteQuietlyDoesNotThrowWhenTheDeleteFails(@TempDir Path tempDir)
      throws IOException {
    Path directory = Files.createDirectory(tempDir.resolve("not-empty"));
    Files.writeString(directory.resolve("file"), "x");

    PythonInvoker.deleteQuietly(directory);

    assertThat(directory).exists();
  }

  @ParameterizedTest
  @ValueSource(strings = {"2.0", "2.5", "-0.0"})
  public void testDoubleArgumentPreservesFloatType(String argument) throws ApiException {
    assertThat(
            PythonInvoker.invokePython(
                    function("return [type(a).__name__, a]", ColumnTypeName.DOUBLE),
                    PYTHON_ENGINE,
                    argument)
                .strip())
        .isEqualTo("[\"float\", " + argument + "]");
  }

  @Test
  public void testStringArgumentRoundTrip() throws IOException, ApiException {
    String argument = "quote\" backslash\\ newline\né </script>";
    String result =
        PythonInvoker.invokePython(
            function("return a", ColumnTypeName.STRING), PYTHON_ENGINE, argument);
    assertThat(CliUtils.getObjectMapper().readValue(result, String.class)).isEqualTo(argument);
  }

  @Test
  public void testNonAsciiStringArgumentIsSentEscaped() throws IOException, ApiException {
    // The argument list reaches Python as ASCII, whatever charset the JVM encodes arguments in.
    String result =
        PythonInvoker.invokePython(
            function("import sys\nreturn sys.argv[-1]", ColumnTypeName.STRING), PYTHON_ENGINE, "€");
    assertThat(CliUtils.getObjectMapper().readValue(result, String.class))
        .isEqualTo("[\"\\u20AC\"]");
  }

  @Test
  public void testIntArgumentPassesPythonInt() throws ApiException {
    assertThat(
            PythonInvoker.invokePython(intFunction("return type(a).__name__"), PYTHON_ENGINE, "2")
                .strip())
        .isEqualTo("\"int\"");
  }

  @ParameterizedTest
  @ValueSource(strings = {"NaN", "Infinity", "-Infinity"})
  public void testNonFiniteDoubleArgumentIsRejected(String argument) {
    assertThatThrownBy(
            () ->
                PythonInvoker.invokePython(
                    function("return a", ColumnTypeName.DOUBLE), PYTHON_ENGINE, argument))
        .isInstanceOf(ApiException.class)
        .hasMessage("Invalid non-finite double argument for parameter 'a': " + argument);
  }

  private static FunctionInfo intFunction(String body) {
    return function(body, ColumnTypeName.INT);
  }

  private static FunctionInfo function(String body, ColumnTypeName typeName) {
    return new FunctionInfo()
        .name("f")
        .routineDefinition(body)
        .inputParams(
            new FunctionParameterInfos()
                .parameters(
                    List.of(new FunctionParameterInfo().name("a").typeName(typeName).position(0))));
  }
}
