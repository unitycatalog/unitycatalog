package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.model.MergeOutcome;
import io.unitycatalog.client.model.MergeResult;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.UUID;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/** Verifies snippets-only merge validation and per-item isolation. */
class SnippetMergeValidationTest extends SnippetTestBase {
  private static final String API = "/api/2.1/unity-catalog";

  @Test
  @SneakyThrows
  void page_and_unknown_fields_reject_the_whole_request_before_writes() {
    ObjectNode page = MAPPER.createObjectNode().put("external_id", "page");
    page.putObject("page").put("display_name", "A page");
    ObjectNode unknownItem = item("unknown-item", "Unknown").put("unexpected", true);
    ObjectNode unknownSnippet = item("unknown-snippet", "Unknown");
    snippetOf(unknownSnippet).put("unexpected", true);
    ObjectNode unknownLink = item("unknown-link", "Unknown");
    ((ObjectNode) linksOf(unknownLink).get(0)).put("unexpected", true);

    for (ObjectNode bad : List.of(page, unknownItem, unknownSnippet, unknownLink)) {
      HttpResponse<String> response = postMerge(sourceId, request("1", item("good", "Good"), bad));
      assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
      assertThat(MAPPER.readTree(response.body()).path("error_code").asText())
          .isEqualTo("INVALID_ARGUMENT");
    }
    ObjectNode unknownRequest = request("1", item("good", "Good")).put("unexpected", true);
    HttpResponse<String> response = postMerge(sourceId, unknownRequest);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
    assertThat(MAPPER.readTree(response.body()).path("error_code").asText())
        .isEqualTo("INVALID_ARGUMENT");
    try (var session = openSession()) {
      assertThat(
              session
                  .createSelectionQuery(
                      "select count(*) from SyncKeyDAO where sourceId = :source", Long.class)
                  .setParameter("source", sourceId)
                  .getSingleResult())
          .isZero();
    }

    MergeResult created = merge(1, item("good", "Good")).get(0);
    assertThat(created.getOutcome()).isEqualTo(MergeOutcome.CREATED);
    UUID snippetId = UUID.fromString(idOf(created.getName()));
    try (var session = openSession()) {
      assertThat(
              session
                  .createSelectionQuery("select count(*) from PageDAO", Long.class)
                  .getSingleResult())
          .isZero();
      assertThat(
              session
                  .createSelectionQuery("select count(*) from PageAssetLinkDAO", Long.class)
                  .getSingleResult())
          .isZero();
      assertThat(
              session
                  .createSelectionQuery(
                      "select count(*) from SnippetAssetLinkDAO where snippetId = :id", Long.class)
                  .setParameter("id", snippetId)
                  .getSingleResult())
          .isEqualTo(2L);
    }
  }

  @Test
  @SneakyThrows
  void missing_table_and_foreign_scope_fail_only_their_items() {
    String metastore =
        MAPPER
            .readTree(TestUtils.sendRawGet(serverConfig, API + "/metastore_summary").body())
            .path("metastore_id")
            .asText();
    ObjectNode missing = item("missing", "Missing table");
    ((ObjectNode) linksOf(missing).get(0)).put("asset_id", "kp.s.not_present");
    ObjectNode foreign = item("foreign", "Foreign scope");
    ((ObjectNode) linksOf(foreign).get(0)).put("asset_scope_id", UUID.randomUUID().toString());
    ObjectNode empty = bare("empty", "No links");
    ObjectNode relatedUrl = bare("related-url", "Related URL");
    snippetOf(relatedUrl)
        .putArray("asset_links")
        .add(link("RELATED_ASSETS", "ASSET_TYPE_EXTERNAL_URL", "https://example.org/doc"));

    List<MergeResult> results = merge(1, item("good", "Good"), missing, foreign, empty, relatedUrl);
    assertThat(results)
        .extracting(MergeResult::getOutcome)
        .containsExactly(
            MergeOutcome.CREATED,
            MergeOutcome.FAILED,
            MergeOutcome.FAILED,
            MergeOutcome.CREATED,
            MergeOutcome.CREATED);
    assertThat(results.get(1).getErrorCode()).isEqualTo("NOT_FOUND");
    assertThat(results.get(2).getErrorCode()).isEqualTo("INVALID_ARGUMENT");
    assertThat(snippetsApi.getSnippet(idOf(results.get(3).getName())).getAssetLinks()).isEmpty();
    assertThat(snippetsApi.getSnippet(idOf(results.get(4).getName())).getAssetLinks())
        .singleElement()
        .satisfies(
            link -> {
              assertThat(link.getAssetScopeId()).isEqualTo(metastore);
              assertThat(link.getAssetId()).isEqualTo("https://example.org/doc");
              assertThat(link.getCategory().getValue()).isEqualTo("RELATED_ASSETS");
            });
    assertThat(snippetsApi.getSnippet(idOf(results.get(0).getName())).getAssetLinks())
        .allSatisfy(link -> assertThat(link.getAssetScopeId()).isEqualTo(metastore));
  }

  @Test
  void display_name_and_body_limits_count_utf16_and_utf8() {
    String title = "😀".repeat(100);
    ObjectNode valid = bare("valid", title);
    snippetOf(valid).put("body", "é".repeat(16384));
    ObjectNode longTitle = bare("long-title", title + "a");
    ObjectNode emptyTitle = bare("empty-title", "");
    ObjectNode longBody = bare("long-body", "Body");
    snippetOf(longBody).put("body", "é".repeat(16384) + "a");
    List<MergeResult> results = merge(1, valid, longTitle, emptyTitle, longBody);
    assertThat(results)
        .extracting(MergeResult::getOutcome)
        .containsExactly(
            MergeOutcome.CREATED, MergeOutcome.FAILED, MergeOutcome.FAILED, MergeOutcome.FAILED);
    assertThat(results.subList(1, 4))
        .allSatisfy(result -> assertThat(result.getErrorCode()).isEqualTo("INVALID_ARGUMENT"));
  }

  @Test
  void synonym_and_link_limits_are_enforced_per_item() {
    ObjectNode valid = bare("valid", "Valid");
    ArrayNode synonyms = snippetOf(valid).putArray("synonyms");
    ArrayNode links = snippetOf(valid).putArray("asset_links");
    for (int i = 0; i < 50; i++) {
      synonyms.add("x".repeat(200));
      links.add(link("SOURCE", "ASSET_TYPE_EXTERNAL_URL", "https://example.org/" + i));
    }
    ObjectNode tooManySynonyms = bare("many-synonyms", "Too many synonyms");
    ArrayNode manySynonyms = snippetOf(tooManySynonyms).putArray("synonyms");
    for (int i = 0; i < 51; i++) manySynonyms.add("synonym-" + i);
    ObjectNode longSynonym = bare("long-synonym", "Long synonym");
    snippetOf(longSynonym).putArray("synonyms").add("x".repeat(201));
    ObjectNode tooManyLinks = bare("many-links", "Too many links");
    ArrayNode manyLinks = snippetOf(tooManyLinks).putArray("asset_links");
    for (int i = 0; i < 51; i++) {
      manyLinks.add(link("SOURCE", "ASSET_TYPE_EXTERNAL_URL", "https://example.org/" + i));
    }
    List<MergeResult> results = merge(1, valid, tooManySynonyms, longSynonym, tooManyLinks);
    assertThat(results)
        .extracting(MergeResult::getOutcome)
        .containsExactly(
            MergeOutcome.CREATED, MergeOutcome.FAILED, MergeOutcome.FAILED, MergeOutcome.FAILED);
    assertThat(results.subList(1, 4))
        .allSatisfy(result -> assertThat(result.getErrorCode()).isEqualTo("INVALID_ARGUMENT"));
  }

  @Test
  @SneakyThrows
  void deleting_a_source_deletes_its_merged_snippets() {
    String name = merge(1, bare("delete-me", "Delete me")).get(0).getName();
    assertThat(snippetsApi.getSnippet(idOf(name)).getName()).isEqualTo(name);
    sourcesApi.deleteKnowledgeSource(sourceId.toString());
    assertNotServed(name);
  }

  private static ObjectNode bare(String externalId, String displayName) {
    ObjectNode item = MAPPER.createObjectNode().put("external_id", externalId);
    item.putObject("snippet").put("display_name", displayName);
    return item;
  }
}
