package io.unitycatalog.server.service.knowledge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class KnowledgeFilterTest {
  private static final Set<String> FIELDS = Set.of("table", "kind");

  @Test
  void parses_two_clauses() {
    Map<String, String> result =
        KnowledgeFilter.parse(" table = \"a.b.c\"  AND\tkind=\"FILTER\" ", FIELDS);
    assertEquals(Map.of("table", "a.b.c", "kind", "FILTER"), result);
    assertEquals(List.of("table", "kind"), List.copyOf(result.keySet()));
  }

  @Test
  void unescapes_quotes_and_backslashes() {
    assertEquals("a\"b\\c", KnowledgeFilter.parse("table=\"a\\\"b\\\\c\"", FIELDS).get("table"));
  }

  @Test
  void rejects_lowercase_and() {
    rejects("table=\"x\" and kind=\"y\"");
  }

  @Test
  void rejects_repeated_field() {
    rejects("table=\"x\" AND table=\"y\"");
  }

  @Test
  void rejects_unknown_field() {
    rejects("other=\"x\"");
  }

  @Test
  void rejects_unquoted_value() {
    rejects("table=x");
  }

  @Test
  void rejects_invalid_syntax() {
    for (String input :
        List.of(
            "table=\"x",
            "table=\"x\" tail",
            "table=\"x\"AND kind=\"y\"",
            "table=\"x\" ANDkind=\"y\"",
            "table=\"x\\ny\"",
            "table=\"x\\\"",
            "table1=\"x\"",
            "table=\"x\" AND ")) {
      rejects(input);
    }
  }

  @Test
  void long_values_do_not_overflow_the_parser() {
    String value = "x".repeat(10000);
    assertEquals(value, KnowledgeFilter.parse("table=\"" + value + "\"", FIELDS).get("table"));
    rejects("table=\"" + value);
  }

  @Test
  void blank_is_empty() {
    assertTrue(KnowledgeFilter.parse(null, FIELDS).isEmpty());
    assertTrue(KnowledgeFilter.parse(" \t\n", FIELDS).isEmpty());
  }

  private void rejects(String input) {
    BaseException e =
        assertThrows(BaseException.class, () -> KnowledgeFilter.parse(input, FIELDS), input);
    assertEquals(ErrorCode.INVALID_ARGUMENT, e.getErrorCode());
    assertTrue(e.getMessage().startsWith("Invalid filter: "));
  }
}
