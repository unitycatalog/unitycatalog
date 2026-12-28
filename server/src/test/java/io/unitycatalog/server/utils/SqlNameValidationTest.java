package io.unitycatalog.server.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

public class SqlNameValidationTest {

  @ParameterizedTest
  @ValueSource(
      strings = {
        "test",
        "sample_volume_name",
        "with-hyphen@at",
        "issue$components",
        "issue#1",
        "a+b",
        "Grüße_äöü",
        "a😀b"
      })
  public void testValidName(String name) {
    assertThatCode(() -> ValidationUtils.validateSqlObjectName(name)).doesNotThrowAnyException();
  }

  @ParameterizedTest
  @ValueSource(strings = {"test.", "test ", "test/test", "a\tb", "a\nb", "a\u0000b", "a\u007Fb"})
  public void testNameWithInvalidCharacter(String name) {
    assertInvalid(
        name, "a name cannot contain a period, space, forward slash (/) or control characters");
  }

  @ParameterizedTest
  @ValueSource(strings = {"a\uD800b", "a\uDC00b", "\uD83D", "a\uDE00\uD83Db"}) // lone surrogates
  public void testNameWithLoneSurrogate(String name) {
    assertInvalid(name, "Invalid name: a name must be valid Unicode");
  }

  @Test
  public void testInvalidCharacterMessageNamesTheValue() {
    assertThatThrownBy(() -> ValidationUtils.validateSqlObjectName("a/b"))
        .isInstanceOf(BaseException.class)
        .hasMessage(
            "Invalid name 'a/b': a name cannot contain a period, space, forward slash (/) or"
                + " control characters");
  }

  @Test
  public void testNameLength() {
    assertThatCode(() -> ValidationUtils.validateSqlObjectName("a".repeat(255)))
        .doesNotThrowAnyException();
    assertInvalid("a".repeat(256), "Name cannot be longer than 255 characters");
    assertInvalid("", "Name cannot be empty");
  }

  private static void assertInvalid(String name, String message) {
    assertThatThrownBy(() -> ValidationUtils.validateSqlObjectName(name))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining(message)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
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
}
