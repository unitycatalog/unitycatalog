package io.unitycatalog.server.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

public class SqlNameValidationTest {

  @Test
  public void testValidateSqlObjectName() {
    ValidationUtils.validateSqlObjectName("test");
    ValidationUtils.validateSqlObjectName("sample_volume_name");
    assertThatThrownBy(() -> ValidationUtils.validateSqlObjectName("test."))
        .isInstanceOf(BaseException.class);
    assertThatThrownBy(() -> ValidationUtils.validateSqlObjectName("test "))
        .isInstanceOf(BaseException.class);
    assertThatThrownBy(() -> ValidationUtils.validateSqlObjectName("test/test"))
        .isInstanceOf(BaseException.class);
    char ctrlC = 3; // ASCII value for Control-C
    assertThatThrownBy(() -> ValidationUtils.validateSqlObjectName("test" + ctrlC))
        .isInstanceOf(BaseException.class);
  }

  @Test
  public void splitFullNameReturnsTheParts() {
    assertThat(ValidationUtils.splitFullName("a.b.c", 3, "Invalid name"))
        .containsExactly("a", "b", "c");
    assertThat(ValidationUtils.splitFullName("a.b", 2, "Invalid name")).containsExactly("a", "b");
  }

  @ParameterizedTest
  @CsvSource({".b.c, 3", "a..c, 3", "a.b., 3", "a., 2"})
  public void splitFullNameRejectsAnEmptyPart(String name, int parts) {
    assertRejected(name, parts);
  }

  @ParameterizedTest
  @CsvSource({"a.b, 3", "a.b.c.d, 3", "a.b.c., 3", "'', 3", "a.b.c, 2"})
  public void splitFullNameRejectsTheWrongNumberOfParts(String name, int parts) {
    assertRejected(name, parts);
  }

  private static void assertRejected(String name, int parts) {
    assertThatThrownBy(() -> ValidationUtils.splitFullName(name, parts, "Invalid name: " + name))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
        .hasMessage("Invalid name: " + name);
  }

  /** A property or parameter that holds an object name: {@code name}, {@code *_name}, ... */
  private static final Pattern NAME_FIELD =
      Pattern.compile("name|.*[_-]name|catalog|schema|table|namespace|view|warehouse");

  /**
   * The string fields named like an object name that are not one, as {@code Schema.property}: they
   * keep the case that the client gave them, and the server never lowercases them.
   */
  private static final Set<String> NOT_OBJECT_NAMES =
      Set.of(
          // Column names and function parameter names are as typed.
          "ColumnInfo.name",
          "FunctionParameterInfo.name",
          "DeltaStructField.name",
          // The function's name in its source language, stored as sent.
          "CreateFunction.specific_name",
          "FunctionInfo.specific_name",
          // A file's name, not an object's.
          "DeltaCommitInfo.file_name",
          "DeltaCommit.file-name");

  /**
   * Every string property or parameter of the API specs that is named like an object name is marked
   * {@code x-lowercase-name: true}, so that the server lowercases it, or is listed in {@link
   * #NOT_OBJECT_NAMES}. A new name field fails here until it is classified.
   */
  @ParameterizedTest
  @ValueSource(strings = {"api/all.yaml", "api/delta.yaml"})
  public void everyNameFieldOfTheSpecIsLowercasedOrExcluded(String spec) throws IOException {
    JsonNode root = new ObjectMapper(new YAMLFactory()).readTree(Files.readString(Path.of(spec)));
    List<String> unclassified = new ArrayList<>();
    visit(root.path("paths"), "", unclassified);
    visit(root.path("components").path("parameters"), "", unclassified);
    root.path("components")
        .path("schemas")
        .fields()
        .forEachRemaining(schema -> visit(schema.getValue(), schema.getKey(), unclassified));
    assertThat(unclassified).as("name fields of " + spec).isEmpty();
  }

  /** Adds the fields under {@code node} that are named like an object name and not classified. */
  private static void visit(JsonNode node, String schema, List<String> unclassified) {
    if (node.isArray()) {
      node.forEach(child -> visit(child, schema, unclassified));
    } else if (node.isObject()) {
      JsonNode parameterName = node.path("name");
      if (Set.of("path", "query").contains(node.path("in").asText())
          && NAME_FIELD.matcher(parameterName.asText()).matches()
          && !node.path("x-lowercase-name").asBoolean()) {
        unclassified.add("parameter " + parameterName.asText());
      }
      node.path("properties")
          .fields()
          .forEachRemaining(
              property -> {
                String id = schema + "." + property.getKey();
                if ("string".equals(property.getValue().path("type").asText())
                    && NAME_FIELD.matcher(property.getKey()).matches()
                    && !property.getValue().path("x-lowercase-name").asBoolean()
                    && !NOT_OBJECT_NAMES.contains(id)) {
                  unclassified.add("property " + id);
                }
              });
      node.elements().forEachRemaining(child -> visit(child, schema, unclassified));
    }
  }
}
