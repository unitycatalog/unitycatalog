package io.unitycatalog.server.persist.utils;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class TagKeysTest {
  @Test
  void validKeysAreCaseSensitiveAndCountUtf16CodeUnits() {
    for (String key :
        List.of("Finance", "finance", "SYSTEM.key", "x".repeat(256), "😀".repeat(128))) {
      assertThatCode(() -> TagKeys.validate(key)).doesNotThrowAnyException();
    }
  }

  @Test
  void rejectsInvalidLengthsPrefixesWhitespaceAndControls() {
    for (String key :
        Arrays.asList(
            null,
            "",
            "x".repeat(257),
            "😀".repeat(129),
            "system.key",
            "uc.key",
            " leading",
            "trailing ",
            "a\u0000b",
            "a\u007fb",
            "a\u0085b",
            " key",
            "key ")) {
      assertThatExceptionOfType(BaseException.class)
          .as("invalid tag key %s", key)
          .isThrownBy(() -> TagKeys.validate(key))
          .satisfies(
              error ->
                  org.assertj.core.api.Assertions.assertThat(error.getErrorCode())
                      .isEqualTo(ErrorCode.INVALID_ARGUMENT));
    }
  }
}
