package io.unitycatalog.server.persist.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.utils.Constants;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class PropertyDAOTest {

  private static final String EMOJI = "😀";

  static Stream<Arguments> unstorableProperties() {
    return Stream.of(
        Arguments.of("k".repeat(256), "v", "Property keys cannot be longer than 255 characters"),
        Arguments.of(EMOJI.repeat(128), "v", "Property keys cannot be longer than 255 characters"),
        Arguments.of("k", null, "Property 'k' has no value"),
        Arguments.of("a\u0000b", "v", "cannot contain the NUL character (\\u0000): 'a\\u0000b'"),
        Arguments.of("k", "a\u0000b", "cannot contain the NUL character (\\u0000): 'k'"));
  }

  @ParameterizedTest
  @MethodSource("unstorableProperties")
  public void fromRejectsAPropertyTheTableCannotStore(String key, String value, String message) {
    assertThatThrownBy(
            () ->
                PropertyDAO.from(
                    Collections.singletonMap(key, value), UUID.randomUUID(), Constants.TABLE))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT))
        .hasMessageContaining(message);
  }

  /** The limit counts UTF-16 units, as H2 does, so an emoji takes two of the 255. */
  @Test
  public void fromAcceptsTheLongestKey() {
    for (String key : new String[] {"k".repeat(255), EMOJI.repeat(127) + "k"}) {
      assertThat(PropertyDAO.from(Map.of(key, ""), UUID.randomUUID(), Constants.TABLE))
          .singleElement()
          .satisfies(row -> assertThat(row.getKey()).isEqualTo(key));
    }
  }
}
