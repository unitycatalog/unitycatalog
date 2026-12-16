package io.unitycatalog.server.service.knowledge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import org.junit.jupiter.api.Test;

class KnowledgeTimesTest {
  @Test
  void round_trip() {
    Date time = Date.from(Instant.parse("2026-12-01T08:00:04.123Z"));
    assertEquals("2026-12-01T08:00:04.123Z", KnowledgeTimes.format(time));
    assertEquals(time, KnowledgeTimes.parse(KnowledgeTimes.format(time)));
  }

  @Test
  void parse_offset_normalizes_to_utc() {
    assertEquals(
        "2026-12-01T08:00:00.000Z",
        KnowledgeTimes.format(KnowledgeTimes.parse("2026-12-01T10:00:00+02:00")));
  }

  @Test
  void invalid_timestamps_rejected() {
    for (String input :
        List.of(
            "",
            "2026-13-01T10:00:00Z",
            "2026-12-01T10:00:00",
            "nonsense",
            "+999999999-01-01T00:00:00Z")) {
      rejects(input);
    }
    rejects(null);
  }

  private void rejects(String value) {
    BaseException e = assertThrows(BaseException.class, () -> KnowledgeTimes.parse(value));
    assertEquals(ErrorCode.INVALID_ARGUMENT, e.getErrorCode());
  }
}
