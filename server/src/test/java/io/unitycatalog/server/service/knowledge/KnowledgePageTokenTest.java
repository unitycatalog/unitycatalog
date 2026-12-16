package io.unitycatalog.server.service.knowledge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.Test;

class KnowledgePageTokenTest {
  @Test
  void round_trip() {
    String scope = KnowledgePageToken.scope("principal", "filter");
    assertEquals(
        "7e18f737311b2dc3b2f269dd78396b0351f14fb66efa879f768cb23181883c78",
        KnowledgePageToken.scope("a", "b"));
    assertNotEquals(scope, KnowledgePageToken.scope("principal", "different"));
    assertEquals(
        List.of("first", "", "é"),
        KnowledgePageToken.decode(
            KnowledgePageToken.encode(scope, List.of("first", "", "é")), scope));
  }

  @Test
  void scope_mismatch_rejected() {
    rejects(KnowledgePageToken.encode("first", List.of("p")), "second");
  }

  @Test
  void garbage_rejected() {
    for (String token :
        List.of(
            "%%%",
            "",
            json("{"),
            json("null"),
            json("[]"),
            json("{}"),
            json("{\"scope\":\"s\",\"position\":[1]}"),
            json("{\"scope\":\"s\",\"position\":null}"),
            json("{\"scope\":\"s\",\"position\":[]} {}"))) {
      rejects(token, "s");
    }
    rejects(null, "s");
  }

  @Test
  void page_size_bounds() {
    assertEquals(20, KnowledgePageToken.pageSize(null, 100, 20));
    assertEquals(20, KnowledgePageToken.pageSize(0, 100, 20));
    assertEquals(1, KnowledgePageToken.pageSize(1, 100, 20));
    assertEquals(100, KnowledgePageToken.pageSize(100, 100, 20));
    for (int n : List.of(-1, 101)) {
      BaseException e =
          assertThrows(BaseException.class, () -> KnowledgePageToken.pageSize(n, 100, 20));
      assertEquals(ErrorCode.INVALID_ARGUMENT, e.getErrorCode());
    }
  }

  private static String json(String value) {
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(value.getBytes(StandardCharsets.UTF_8));
  }

  private static void rejects(String token, String scope) {
    BaseException e =
        assertThrows(BaseException.class, () -> KnowledgePageToken.decode(token, scope));
    assertEquals(ErrorCode.INVALID_ARGUMENT, e.getErrorCode());
  }
}
