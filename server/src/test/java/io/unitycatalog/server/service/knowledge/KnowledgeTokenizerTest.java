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
  void splits_korean_words_joined_by_an_interpunct() {
    // U+00B7 is the standard interpunct; Korean text also uses the letter U+318D for it.
    List<String> texts =
        List.of(
            "매출\u00B7환불", // ·
            "매출\u318D환불", // ㆍ
            "\u318D매출\u318D\u318D환불\u318D"); // ㆍ
    for (String text : texts) {
      assertEquals(List.of("매출", "환불"), KnowledgeTokenizer.tokens(text), text);
      assertEquals(List.of("매출", "환불"), KnowledgeTokenizer.queryTokens(text), text);
    }
  }

  @Test
  void keeps_old_hangul_whole_unless_it_is_typed_with_the_interpunct_letter() {
    String conjoining = "\u1112\u119E\u11AB글"; // ᄒᆞᆫ글
    assertEquals(List.of(conjoining), KnowledgeTokenizer.tokens(conjoining));
    assertEquals(List.of(conjoining), KnowledgeTokenizer.queryTokens(conjoining));
    // U+318D is always a separator. NFKC alone would turn this spelling into the word above.
    String mixed = "\u1112\u318D\u11AB글"; // ᄒㆍᆫ글
    assertEquals(
        List.of("\u1112", "\u11AB글"), // ᄒ, ᆫ글
        KnowledgeTokenizer.tokens(mixed));
    assertEquals(
        List.of("\u1112", "\u11AB글"), // ᄒ, ᆫ글
        KnowledgeTokenizer.queryTokens(mixed));
    // This one never matched it: NFKC turns the last letter into an initial U+1102, not U+11AB.
    assertEquals(
        List.of("\u1112", "\u1102글"), // ᄒ, ᄂ글
        KnowledgeTokenizer.tokens("\u314E\u318D\u3134글")); // ㅎㆍㄴ글
  }

  @Test
  void preserves_duplicates_and_drops_long_tokens() {
    assertEquals(List.of("net", "net"), KnowledgeTokenizer.tokens("net net"));
    assertEquals(
        List.of("x".repeat(128)),
        KnowledgeTokenizer.tokens("x".repeat(128) + " " + "y".repeat(129)));
  }
}
