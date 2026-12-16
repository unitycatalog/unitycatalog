package io.unitycatalog.server.service.knowledge;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.util.Date;

/** Converts knowledge timestamps to and from UTC millisecond precision. */
public final class KnowledgeTimes {
  private static final DateTimeFormatter FORMAT =
      new DateTimeFormatterBuilder().appendInstant(3).toFormatter();

  private KnowledgeTimes() {}

  /** Formats a date in UTC with exactly three fractional digits. */
  public static String format(Date time) {
    return FORMAT.format(time.toInstant());
  }

  /** Parses an offset timestamp or rejects it as an invalid argument. */
  public static Date parse(String rfc3339) {
    try {
      return Date.from(
          OffsetDateTime.parse(rfc3339, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant());
    } catch (DateTimeParseException | IllegalArgumentException | NullPointerException e) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid timestamp", e);
    }
  }
}
