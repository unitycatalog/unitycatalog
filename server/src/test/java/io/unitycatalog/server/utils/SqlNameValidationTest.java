package io.unitycatalog.server.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.server.ServiceConfig;
import com.linecorp.armeria.server.VirtualHost;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Nested;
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
    // The message names the rejected value and the allowed characters, also for a character that
    // is not a period, space, slash or control character.
    assertThatThrownBy(() -> ValidationUtils.validateSqlObjectName("test#1"))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Invalid name 'test#1': a name can contain only ASCII letters, digits,"
                + " underscores (_), hyphens (-) and at signs (@)");
  }

  @ParameterizedTest
  @ValueSource(strings = {"a b@x.com", "a\u00A0b@x.com", "a\u2028b@x.com", "a\u3000b@x.com"})
  public void validateEmailRejectsUnicodeWhitespace(String email) {
    assertThatThrownBy(() -> ValidationUtils.validateEmail(email))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
  }

  @ParameterizedTest
  @ValueSource(strings = {"alice@example.com", "admin", "josé@x.com"})
  public void validateEmailAcceptsAnEmailWithoutWhitespace(String email) {
    ValidationUtils.validateEmail(email);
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

  // ---------------------------------------------------------------------------------------------
  // The front door: its map of names and its body rewrite.

  /** The route parameters named like an object name that are not one, as {@code pattern name}. */
  private static final Set<String> NOT_OBJECT_NAME_PARAMS = Set.of();

  /** The routes that the real server registers, with the front door's entry for each. */
  @Nested
  class RegisteredRoutes extends BaseServerTest {
    @Test
    public void everyRouteWithANameParameterIsInTheFrontDoor() {
      NameFrontDoor frontDoor = new NameFrontDoor();
      List<String> missing = new ArrayList<>();
      Set<String> lowercased = new TreeSet<>();
      for (VirtualHost host : unityCatalogServer.armeriaServer().config().virtualHosts()) {
        for (ServiceConfig service : host.serviceConfigs()) {
          String pattern = service.route().patternString();
          for (HttpMethod method : service.route().methods()) {
            NameFrontDoor.Entry entry = frontDoor.entry(method.name(), pattern);
            if (entry != null) {
              lowercased.addAll(entry.pathParams());
              lowercased.addAll(entry.queryParams());
            }
            for (String param : NameFrontDoor.pathParamNames(pattern)) {
              if (NAME_FIELD.matcher(param).matches()
                  && !NOT_OBJECT_NAME_PARAMS.contains(method + " " + pattern + " " + param)
                  && (entry == null || !entry.pathParams().contains(param))) {
                missing.add(method + " " + pattern + " " + param);
              }
            }
          }
        }
      }
      assertThat(missing).as("path parameters that no entry lowercases").isEmpty();
      // A query parameter is not part of the route, so check the handlers' names against the map.
      Pattern param = Pattern.compile("@Param\\(\"([^\"]+)\"\\)");
      List<String> unmapped = new ArrayList<>();
      for (String source : sources("server/src/main/java/io/unitycatalog/server/service")) {
        Matcher matcher = param.matcher(source);
        while (matcher.find()) {
          String name = matcher.group(1);
          if (NAME_FIELD.matcher(name).matches() && !lowercased.contains(name)) {
            unmapped.add(name);
          }
        }
      }
      assertThat(unmapped).as("@Param names that no entry lowercases").isEmpty();
    }
  }

  /** Nothing outside the front door reads a name from the original request. */
  @Test
  public void nothingReadsANameAroundTheFrontDoor() throws IOException {
    Pattern aroundTheFrontDoor =
        Pattern.compile(
            "ServiceRequestContext\\s*\\.\\s*current\\(\\)\\s*\\.\\s*"
                + "(pathParams?|queryParams?|query|path|request)\\s*\\(");
    List<Path> offenders = new ArrayList<>();
    try (Stream<Path> files = Files.walk(Path.of("server/src/main/java"))) {
      for (Path file : files.filter(f -> f.toString().endsWith(".java")).toList()) {
        if (!file.getFileName().toString().equals("NameFrontDoor.java")
            && aroundTheFrontDoor.matcher(Files.readString(file)).find()) {
          offenders.add(file);
        }
      }
    }
    assertThat(offenders).isEmpty();
  }

  private static List<String> sources(String directory) {
    try (Stream<Path> files = Files.walk(Path.of(directory))) {
      return files
          .filter(f -> f.toString().endsWith(".java"))
          .map(
              f -> {
                try {
                  return Files.readString(f);
                } catch (IOException e) {
                  throw new java.io.UncheckedIOException(e);
                }
              })
          .toList();
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  @Test
  public void theFrontDoorKnowsTheNamesOfTheSpecsAndOfIceberg() {
    NameFrontDoor frontDoor = new NameFrontDoor();
    String base = "/api/2.1/unity-catalog";
    // The spec's markers: a path parameter, a query parameter, a body field, a nested array field.
    assertThat(frontDoor.entry("GET", base + "/catalogs/:name").pathParams())
        .containsExactly("name");
    assertThat(frontDoor.entry("GET", base + "/schemas").queryParams()).contains("catalog_name");
    assertThat(frontDoor.entry("POST", base + "/catalogs").bodyFields()).contains(List.of("name"));
    // The spec names the path parameter full_name; the route calls it name.
    assertThat(frontDoor.entry("GET", base + "/permissions/:securable_type/:name").pathParams())
        .containsExactly("name");
    assertThat(
            frontDoor
                .entry(
                    "POST",
                    base + "/delta/v1/catalogs/:catalog/schemas/:schema/tables/:table/rename")
                .bodyFields())
        .containsExactly(List.of("new-name"));
    // Iceberg, which no spec describes.
    NameFrontDoor.Entry rename =
        frontDoor.entry("POST", base + "/iceberg/v1/catalogs/:catalog/tables/rename");
    assertThat(rename.pathParams()).containsExactly("catalog");
    assertThat(rename.bodyFields())
        .contains(List.of("source", "namespace", "[]"), List.of("destination", "name"));
    assertThat(frontDoor.entry("GET", base + "/iceberg/v1/config").queryParams())
        .contains("warehouse");
    // OpenSharing's share update names the shared tables; the share's own name is not one.
    NameFrontDoor.Entry shareUpdate =
        frontDoor.entry("PATCH", base + "/opensharing/provider/shares/:share");
    assertThat(shareUpdate.pathParams()).isEmpty();
    assertThat(shareUpdate.bodyFields())
        .containsExactly(List.of("updates", "[]", "dataObject", "name"));
    assertThat(frontDoor.entry("GET", base + "/metastore_summary")).isNull();
  }

  @Test
  public void bodyRewriteChangesOnlyTheNameValues() {
    Set<List<String>> fields = Set.of(List.of("name"), List.of("ns", "[]"));
    String[][] cases = {
      // Only the name fields change: numbers, spacing and the field order stay as sent.
      {
        "{\"name\":\"Sales\",\"n\":1.50,\"big\":123456789012345678901234567890,\"e\":1E+400}",
        "{\"name\":\"sales\",\"n\":1.50,\"big\":123456789012345678901234567890,\"e\":1E+400}"
      },
      {
        "{ \"name\" : \"Sales\" ,\n  \"comment\": \"Keep Case\" }",
        "{ \"name\" : \"sales\" ,\n  \"comment\": \"Keep Case\" }"
      },
      // A name that is already lowercase keeps its escapes; others are written as UTF-8.
      {
        "{\"name\":\"caf\\u00e9\",\"x\":\"\\u00c9\"}", "{\"name\":\"caf\\u00e9\",\"x\":\"\\u00c9\"}"
      },
      {"{\"name\":\"\\u00c9T\\u00c9\"}", "{\"name\":\"été\"}"},
      {"{\"name\":\"CafÉ\",\"x\":\"X\"}", "{\"name\":\"café\",\"x\":\"X\"}"},
      // Only the marked paths: a nested name and a name inside a list of objects are not touched.
      {
        "{\"name\":null,\"inner\":{\"name\":\"In\"},\"l\":[{\"name\":\"A\"}],\"ns\":[\"Ab\",\"Cd\"]}",
        "{\"name\":null,\"inner\":{\"name\":\"In\"},\"l\":[{\"name\":\"A\"}],\"ns\":[\"ab\",\"cd\"]}"
      },
      // Not JSON: left for the handler to reject.
      {"{\"name\":\"Sa", "{\"name\":\"Sa"},
      // The mapper binds the first value and ignores what follows, so that is what is rewritten.
      {"{\"name\":\"Foo\"} ]", "{\"name\":\"foo\"} ]"},
      {"{\"name\":\"Foo\"}x", "{\"name\":\"foo\"}x"},
      {"{\"name\":\"Foo\"}{\"name\":\"Bar\"}", "{\"name\":\"foo\"}{\"name\":\"Bar\"}"},
      // A number is a name too, as the mapper reads it as text.
      {"{\"name\":1E5,\"n\":2E3}", "{\"name\":1e5,\"n\":2E3}"},
      // Each dot-separated part is lowered alone, as the schema steps lowered each stored name:
      // a capital sigma that ends a part becomes a final sigma (ς) even when a dot follows it.
      {"{\"name\":\"ΑΣ.Β.C\"}", "{\"name\":\"ας.β.c\"}"},
    };
    for (String[] pair : cases) {
      byte[] rewritten =
          NameFrontDoor.lowerFields(pair[0].getBytes(StandardCharsets.UTF_8), fields);
      assertThat(new String(rewritten, StandardCharsets.UTF_8)).isEqualTo(pair[1]);
    }
  }

  @Test
  public void bodiesThatAreNotUtf8AreRefused() {
    byte[] ascii = "{\"name\":\"Foo\"}".getBytes(StandardCharsets.UTF_8);
    assertThat(NameFrontDoor.isUtf8Json(MediaType.JSON, ascii)).isTrue();
    assertThat(NameFrontDoor.isUtf8Json(MediaType.JSON_UTF_8, ascii)).isTrue();
    assertThat(NameFrontDoor.isUtf8Json(null, ascii)).isTrue();
    assertThat(NameFrontDoor.isUtf8Json(MediaType.JSON.withCharset(StandardCharsets.UTF_16), ascii))
        .isFalse();
    for (Charset charset :
        List.of(
            StandardCharsets.UTF_16LE, StandardCharsets.UTF_16BE, Charset.forName("UTF-32LE"))) {
      assertThat(NameFrontDoor.isUtf8Json(MediaType.JSON, "{\"name\":\"Foo\"}".getBytes(charset)))
          .as(charset.name())
          .isFalse();
    }
    // ASCII under a charset that reads it as UTF-8 does; not when a byte is outside ASCII.
    assertThat(
            NameFrontDoor.isUtf8Json(MediaType.JSON.withCharset(StandardCharsets.US_ASCII), ascii))
        .isTrue();
    assertThat(
            NameFrontDoor.isUtf8Json(
                MediaType.JSON.withCharset(StandardCharsets.ISO_8859_1), ascii))
        .isTrue();
    assertThat(
            NameFrontDoor.isUtf8Json(
                MediaType.JSON.withCharset(StandardCharsets.ISO_8859_1),
                "{\"name\":\"Fé\"}".getBytes(StandardCharsets.ISO_8859_1)))
        .isFalse();
    // An unknown charset, or two different ones, refuses instead of failing the request.
    assertThat(NameFrontDoor.isUtf8Json(MediaType.parse("application/json; charset=bogus"), ascii))
        .isFalse();
    assertThat(
            NameFrontDoor.isUtf8Json(
                MediaType.parse("application/json; charset=utf-8; charset=utf-16"), ascii))
        .isFalse();
    // A UTF-8 byte order mark: the mapper skips it, so the body would not be rewritten.
    byte[] bom = new byte[] {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF, '{', '}'};
    assertThat(NameFrontDoor.isUtf8Json(MediaType.JSON, bom)).isFalse();
    // The whole body must be UTF-8: multi-byte text passes; an invalid byte anywhere does not.
    assertThat(
            NameFrontDoor.isUtf8Json(
                MediaType.JSON, "{\"name\":\"Fé€\"}".getBytes(StandardCharsets.UTF_8)))
        .isTrue();
    for (String bad :
        List.of(
            "{\"c\":\"a\u00FFb\",\"name\":\"Foo\"}", // FF in the middle
            "{\"c\":\"a\u00C0\u0080b\",\"name\":\"Foo\"}", // overlong C0 80
            "{\"name\":\"Foo\"}\u00C3")) { // truncated sequence at the end
      byte[] body = bad.getBytes(StandardCharsets.ISO_8859_1);
      assertThat(NameFrontDoor.isUtf8Json(MediaType.JSON, body)).as(bad).isFalse();
      assertThat(NameFrontDoor.isUtf8Json(MediaType.JSON_UTF_8, body)).as(bad).isFalse();
    }
  }
}
