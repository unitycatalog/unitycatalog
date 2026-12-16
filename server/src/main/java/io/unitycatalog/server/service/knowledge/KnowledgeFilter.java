package io.unitycatalog.server.service.knowledge;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Parser for the restricted knowledge filter language. */
public final class KnowledgeFilter {
  private static final Pattern CLAUSE =
      Pattern.compile("([a-z_]+)\\s*=\\s*\"((?:[^\"\\\\]|\\\\[\"\\\\])*+)\"");
  private static final Pattern AND = Pattern.compile("\\s+AND\\s+");

  private KnowledgeFilter() {}

  /** Parses allowed, unique equality clauses in their original order. */
  public static Map<String, String> parse(String filter, Set<String> allowedFields) {
    Map<String, String> result = new LinkedHashMap<>();
    if (filter == null || filter.isBlank()) return result;
    String input = filter.strip();
    int offset = 0;
    while (true) {
      Matcher clause = CLAUSE.matcher(input).region(offset, input.length());
      if (!clause.lookingAt()) throw invalid("expected a quoted equality clause");
      String field = clause.group(1);
      if (!allowedFields.contains(field)) throw invalid("unknown field");
      if (result.containsKey(field)) throw invalid("repeated field");
      String value = clause.group(2).replaceAll("\\\\([\"\\\\])", "$1");
      result.put(field, value);
      offset = clause.end();
      if (offset == input.length()) return result;
      Matcher and = AND.matcher(input).region(offset, input.length());
      if (!and.lookingAt()) throw invalid("expected AND between clauses");
      offset = and.end();
    }
  }

  private static BaseException invalid(String detail) {
    return new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid filter: " + detail);
  }
}
