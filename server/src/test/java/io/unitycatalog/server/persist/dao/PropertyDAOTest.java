package io.unitycatalog.server.persist.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.utils.Constants;
import java.util.Collections;
import java.util.List;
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
        // The shown key is cut between two emoji, not inside one.
        Arguments.of(EMOJI.repeat(128), "v", "as two: '" + EMOJI.repeat(30) + "...'."),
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

  /**
   * Replacing the stored properties checks only what is new or changed, so a property stored before
   * the checks existed can be carried forward, but not added again or given a new value.
   */
  @Test
  public void fromStoredChecksOnlyNewOrChangedProperties() {
    UUID id = UUID.randomUUID();
    String legacyKey = EMOJI.repeat(128);
    List<PropertyDAO> stored =
        List.of(
            PropertyDAO.builder().key(legacyKey).value("v").build(),
            PropertyDAO.builder().key("k").value("a\u0000b").build());

    assertThat(
            PropertyDAO.from(
                Map.of(legacyKey, "v", "k", "a\u0000b", "added", "v"), stored, id, Constants.TABLE))
        .extracting(PropertyDAO::getKey)
        .containsExactlyInAnyOrder(legacyKey, "k", "added");

    for (Map<String, String> changed :
        List.of(
            Map.of(legacyKey, "changed"),
            Map.of("k", "a\u0000c"),
            Map.of(EMOJI.repeat(129), "v"))) {
      assertThatThrownBy(() -> PropertyDAO.from(changed, stored, id, Constants.TABLE))
          .isInstanceOfSatisfying(
              BaseException.class,
              e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
    }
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
