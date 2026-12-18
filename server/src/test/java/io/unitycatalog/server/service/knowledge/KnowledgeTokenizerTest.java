package io.unitycatalog.server.service.knowledge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.List;
import org.junit.jupiter.api.Test;

class KnowledgeTokenizerTest {
  @Test
  void tokenizes_normalized_words() {
    assertEquals(List.of("net", "revenue"), KnowledgeTokenizer.tokens("Net revenue"));
    assertEquals(List.of("café", "été"), KnowledgeTokenizer.tokens("Café ÉTÉ"));
    assertEquals(List.of(), KnowledgeTokenizer.tokens("!!!"));
    assertEquals(List.of("fiscal"), KnowledgeTokenizer.tokens("ﬁscal"));
    assertFalse(KnowledgeTokenizer.tokens("売上高").isEmpty());
  }

  @Test
  void index_compounds_and_parts() {
    assertEquals(
        List.of("acme.sales.orders", "acme", "sales", "orders"),
        KnowledgeTokenizer.tokens("acme.sales.orders"));
    assertEquals(
        List.of("net_revenue", "net", "revenue"), KnowledgeTokenizer.tokens("net_revenue"));
    assertEquals(
        List.of("test-accounts", "test", "accounts"), KnowledgeTokenizer.tokens("test-accounts"));
  }

  @Test
  void query_dashed_segment_emits_only_parts() {
    assertEquals(List.of("test", "accounts"), KnowledgeTokenizer.queryTokens("test-accounts"));
    assertEquals(
        List.of("net_revenue", "net", "revenue"), KnowledgeTokenizer.queryTokens("net_revenue"));
    assertEquals(List.of("a.b", "a", "b"), KnowledgeTokenizer.queryTokens("a.b"));
    assertEquals(List.of("test", "accounts"), KnowledgeTokenizer.queryTokens("test—accounts"));
  }

  @Test
  void splits_off_the_devanagari_danda_like_a_full_stop() {
    assertEquals(List.of("discount"), KnowledgeTokenizer.tokens("discount."));
    assertEquals(List.of("छुट"), KnowledgeTokenizer.tokens("छुट।"));
    assertEquals(List.of("नियम", "छुट"), KnowledgeTokenizer.tokens("नियम। छुट॥"));
    assertEquals(List.of("छुट"), KnowledgeTokenizer.queryTokens("छुट।"));
  }

  @Test
  void preserves_duplicates_and_drops_long_tokens() {
    assertEquals(List.of("net", "net"), KnowledgeTokenizer.tokens("net net"));
    assertEquals(
        List.of("x".repeat(128)),
        KnowledgeTokenizer.tokens("x".repeat(128) + " " + "y".repeat(129)));
  }
}
