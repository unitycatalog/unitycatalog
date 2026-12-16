package io.unitycatalog.server.service.knowledge;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static io.unitycatalog.server.utils.TestUtils.assertHttpApiException;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.model.AssetLinkCategory;
import io.unitycatalog.client.model.MergeItem;
import io.unitycatalog.client.model.MergeKnowledgeSourceItemsRequest;
import io.unitycatalog.client.model.MergeKnowledgeSourceItemsResponse;
import io.unitycatalog.client.model.MergeOutcome;
import io.unitycatalog.client.model.MergeResult;
import io.unitycatalog.client.model.Snippet;
import io.unitycatalog.client.model.SnippetAssetLink;
import io.unitycatalog.client.model.SnippetAssetType;
import io.unitycatalog.client.model.SnippetContent;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.KnowledgeTermDAO;
import io.unitycatalog.server.persist.dao.SnippetDAO;
import io.unitycatalog.server.persist.dao.SyncKeyDAO;
import io.unitycatalog.server.persist.dao.SyncRunDAO;
import io.unitycatalog.server.persist.knowledge.SyncRepository;
import io.unitycatalog.server.testdatabase.SupportedDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.SneakyThrows;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class MergeTest extends SnippetTestBase {
  // ---------------------------------------------------------------------------
  // Outcomes
  // ---------------------------------------------------------------------------

  @Test
  public void snippet_typed_categories_fail_only_their_items() {
    List<String> categories =
        List.of(
            "DATA_MAPPING",
            "CHILD_OF",
            "EQUIVALENT_TO",
            "REPLACES",
            "CHILD_RELATIONSHIP_OF",
            "EQUIVALENT_RELATIONSHIP");
    List<ObjectNode> items = new ArrayList<>();
    for (String category : categories) {
      ObjectNode bad = item("bad-" + category, "Invalid category");
      linksOf(bad).add(link(category, "ASSET_TYPE_UC_TABLE", ORDERS));
      items.add(bad);
    }
    items.add(item("good", "Valid category"));
    List<MergeResult> results = merge(1, items.toArray(ObjectNode[]::new));
    for (int i = 0; i < categories.size(); i++) {
      assertThat(results.get(i).getOutcome()).isEqualTo(MergeOutcome.FAILED);
      assertThat(results.get(i).getErrorCode()).isEqualTo("INVALID_ARGUMENT");
      assertThat(results.get(i).getMessage()).contains(categories.get(i));
    }
    assertThat(results.get(categories.size()).getOutcome()).isEqualTo(MergeOutcome.CREATED);
  }

  @Test
  @SneakyThrows
  public void first_merge_creates() {
    MergeKnowledgeSourceItemsRequest request =
        new MergeKnowledgeSourceItemsRequest()
            .runId("1")
            .items(
                List.of(
                    clientItem("net-revenue", "Net revenue is bookings minus refunds"),
                    clientItem("gross", "Gross bookings are all orders"),
                    clientItem("refund-rate", "Refund rate is refunds over orders")));

    MergeKnowledgeSourceItemsResponse response =
        sourcesApi.mergeKnowledgeSourceItems(sourceId.toString(), request);

    assertThat(response.getResults())
        .extracting(MergeResult::getExternalId)
        .containsExactly("net-revenue", "gross", "refund-rate");
    for (MergeResult result : response.getResults()) {
      assertThat(result.getOutcome()).isEqualTo(MergeOutcome.CREATED);
      assertThat(result.getName()).matches("snippets/[0-9a-f-]{36}");
      assertThat(result.getContentHash()).matches("[0-9a-f]{64}");
      assertThat(result.getErrorCode()).isNull();
    }
    MergeResult first = response.getResults().get(0);
    Snippet snippet = snippetsApi.getSnippet(idOf(first.getName()));
    assertThat(snippet.getName()).isEqualTo(first.getName());
    assertThat(snippet.getDisplayName()).isEqualTo("Net revenue is bookings minus refunds");
    assertThat(snippet.getBody()).isEqualTo("Finance reports net revenue after refunds.");
    assertThat(snippet.getSynonyms()).containsExactly("net sales");
    assertThat(snippet.getAssetLinks())
        .extracting(SnippetAssetLink::getAssetId)
        .containsExactly(ORDERS, WIKI);
    assertThat(snippet.getSource()).isEqualTo("sources/" + sourceId);
    assertThat(snippet.getExternalId()).isEqualTo("net-revenue");
    assertThat(snippet.getContentHash()).isEqualTo(first.getContentHash());
    assertThat(KnowledgeTimes.format(KnowledgeTimes.parse(snippet.getCreateTime())))
        .isEqualTo(snippet.getCreateTime());
    assertThat(runRow(1).getLastMergeTime()).isNotNull();
  }

  @Test
  @SneakyThrows
  public void supplementary_snippet_fields_count_utf16_units() {
    String supplementary = new String(Character.toChars(0x10400));
    String at200Units = supplementary.repeat(100);
    String at512Units = supplementary.repeat(256);
    ObjectNode headline = item("headline", at200Units);
    ObjectNode longHeadline = item("long-headline", at200Units + "a");
    ObjectNode synonym = item("synonym", "Synonym");
    snippetOf(synonym).putArray("synonyms").add(at200Units);
    ObjectNode externalId = item(at512Units, "External id");

    List<MergeResult> results = merge(1, headline, longHeadline, synonym, externalId);

    assertThat(results.get(0).getOutcome()).isEqualTo(MergeOutcome.CREATED);
    assertThat(snippetsApi.getSnippet(idOf(results.get(0).getName())).getDisplayName())
        .isEqualTo(at200Units);
    assertThat(results.get(1).getOutcome()).isEqualTo(MergeOutcome.FAILED);
    assertThat(results.get(1).getErrorCode()).isEqualTo("INVALID_ARGUMENT");
    assertThat(results.get(2).getOutcome()).isEqualTo(MergeOutcome.CREATED);
    assertThat(snippetsApi.getSnippet(idOf(results.get(2).getName())).getSynonyms())
        .containsExactly(at200Units);
    assertThat(results.get(3).getOutcome()).isEqualTo(MergeOutcome.CREATED);
    assertThat(snippetsApi.getSnippet(idOf(results.get(3).getName())).getExternalId())
        .isEqualTo(at512Units);
  }

  @Test
  @SneakyThrows
  public void merge_writes_index_terms() {
    ObjectNode item = item("net-revenue", "Net revenue");
    snippetOf(item).put("body", "Excludes trial accounts");

    String name = merge(1, item).get(0).getName();

    Map<String, Set<String>> terms = termsByField(UUID.fromString(idOf(name)));
    assertThat(terms.get("title")).containsExactlyInAnyOrder("net", "revenue");
    assertThat(terms.get("synonyms")).containsExactlyInAnyOrder("net", "sales");
    assertThat(terms).doesNotContainKey("tags");
    assertThat(terms.get("asset"))
        .containsExactlyInAnyOrderElementsOf(Set.copyOf(KnowledgeTokenizer.tokens(ORDERS)))
        .contains("kp.s.orders", "orders");
    assertThat(terms.get("body")).containsExactlyInAnyOrder("excludes", "trial", "accounts");
    assertThat(terms.values().stream().flatMap(Set::stream)).doesNotContain("wiki", "example");
    try (Session session = openSession()) {
      KnowledgeTermDAO title =
          session
              .createSelectionQuery(
                  "from KnowledgeTermDAO where field = 'title' and term = 'net'",
                  KnowledgeTermDAO.class)
              .getSingleResult();
      assertThat(title.getRecordType()).isEqualTo("SNIPPET");
      assertThat(title.getTf()).isEqualTo(1);
      assertThat(title.getFieldLength()).isEqualTo(2);
    }
  }

  @Test
  @SneakyThrows
  public void changed_content_replaces() {
    MergeResult created = merge(1, item("net-revenue", "Net revenue")).get(0);

    MergeResult replaced = merge(1, item("net-revenue", "Net revenue, in USD")).get(0);

    assertThat(replaced.getOutcome()).isEqualTo(MergeOutcome.REPLACED);
    assertThat(replaced.getName()).isNotEqualTo(created.getName());
    assertThat(replaced.getContentHash()).isNotEqualTo(created.getContentHash());
    assertThat(snippetsApi.getSnippet(idOf(replaced.getName())).getDisplayName())
        .isEqualTo("Net revenue, in USD");
    assertNotServed(created.getName());
    UUID oldId = UUID.fromString(idOf(created.getName()));
    try (Session session = openSession()) {
      assertThat(session.find(SnippetDAO.class, oldId)).isNull();
      assertThat(termsByField(oldId)).isEmpty();
      assertThat(
              session
                  .createSelectionQuery(
                      "select count(*) from SnippetAssetLinkDAO where snippetId = :id", Long.class)
                  .setParameter("id", oldId)
                  .getSingleResult())
          .isZero();
    }
    assertThat(key("net-revenue").getLastOutcome()).isEqualTo("REPLACED");
  }

  @Test
  @SneakyThrows
  public void stale_item_skipped() {
    ObjectNode newer = item("net-revenue", "Net revenue");
    newer.put("source_update_time", "2026-11-30T17:00:00Z");
    MergeResult created = merge(1, newer).get(0);
    ObjectNode older = item("net-revenue", "An older net revenue");
    older.put("source_update_time", "2026-11-29T17:00:00Z");

    MergeResult stale = merge(1, older).get(0);

    assertThat(stale.getOutcome()).isEqualTo(MergeOutcome.STALE);
    assertThat(stale.getName()).isEqualTo(created.getName());
    assertThat(stale.getContentHash()).isEqualTo(created.getContentHash());
    assertThat(snippetsApi.getSnippet(idOf(created.getName())).getDisplayName())
        .isEqualTo("Net revenue");
    assertThat(key("net-revenue").getLastSeenRunId()).isEqualTo(1L);
  }

  @Test
  @SneakyThrows
  public void replacement_without_source_time_keeps_stale_ordering() {
    String time = "2026-11-30T17:00:00.000Z";
    MergeResult created = merge(1, item("ordered", "First").put("source_update_time", time)).get(0);
    MergeResult replaced = merge(1, item("ordered", "Changed without a timestamp")).get(0);
    assertThat(created.getOutcome()).isEqualTo(MergeOutcome.CREATED);
    assertThat(replaced.getOutcome()).isEqualTo(MergeOutcome.REPLACED);
    assertThat(snippetsApi.getSnippet(idOf(replaced.getName())).getSourceUpdateTime())
        .isEqualTo(time);
    assertThat(key("ordered").getSourceUpdateTime().toInstant())
        .isEqualTo(java.time.Instant.parse(time));

    ObjectNode older =
        item("ordered", "Older content").put("source_update_time", "2026-11-29T17:00:00Z");
    MergeResult stale = merge(1, older).get(0);
    assertThat(stale.getOutcome()).isEqualTo(MergeOutcome.STALE);
    assertThat(stale.getName()).isEqualTo(replaced.getName());
    assertThat(snippetsApi.getSnippet(idOf(replaced.getName())).getDisplayName())
        .isEqualTo("Changed without a timestamp");
  }

  @Test
  @SneakyThrows
  public void unchanged_merge_updates_source_update_time() {
    String t1 = "2026-11-29T17:00:00.000Z";
    String t2 = "2026-11-30T17:00:00.000Z";
    ObjectNode first = item("net-revenue", "Net revenue").put("source_update_time", t1);
    MergeResult created = merge(1, first).get(0);
    ObjectNode newer = item("net-revenue", "Net revenue").put("source_update_time", t2);

    MergeResult unchanged = merge(1, newer).get(0);

    assertThat(unchanged.getOutcome()).isEqualTo(MergeOutcome.UNCHANGED);
    assertThat(unchanged.getName()).isEqualTo(created.getName());
    Snippet fromGet = snippetsApi.getSnippet(idOf(created.getName()));
    assertThat(fromGet.getSourceUpdateTime()).isEqualTo(t2);
    String listedTime =
        snippetsApi.listSnippets(null, null, null).getSnippets().get(0).getSourceUpdateTime();
    assertThat(listedTime).isEqualTo(t2);

    ObjectNode older = item("net-revenue", "Net revenue").put("source_update_time", t1);
    MergeResult stale = merge(1, older).get(0);
    assertThat(stale.getOutcome()).isEqualTo(MergeOutcome.STALE);
    assertThat(stale.getName()).isEqualTo(created.getName());
    assertThat(snippetsApi.getSnippet(idOf(created.getName())).getSourceUpdateTime()).isEqualTo(t2);
  }

  @Test
  @SneakyThrows
  public void item_without_snippet_fails_only_that_item() {
    ObjectNode missing = item("missing", "No record");
    missing.remove("snippet");
    List<MergeResult> results = merge(1, missing, item("good", "Good"));
    assertFailed(results.get(0), ErrorCode.INVALID_ARGUMENT, "snippet");
    assertThat(results.get(1).getOutcome()).isEqualTo(MergeOutcome.CREATED);
  }

  @Test
  @SneakyThrows
  public void missing_table_fails_only_that_item() {
    ObjectNode missing = item("missing", "Linked to a missing table");
    linksOf(missing).add(link("RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", "kp.s.missing"));

    List<MergeResult> results = merge(1, missing, item("good", "Good"));

    assertFailed(results.get(0), ErrorCode.NOT_FOUND, "Asset not found: kp.s.missing");
    assertThat(results.get(1).getOutcome()).isEqualTo(MergeOutcome.CREATED);
  }

  @Test
  @SneakyThrows
  public void snippet_linking_a_dropped_table_is_not_served() {
    ObjectNode item = item("refunds", "Refunds");
    linksOf(item).add(link("RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", REFUNDS));
    String name = merge(1, item).get(0).getName();

    tableOperations.deleteTable(REFUNDS);

    assertNotServed(name);
  }

  static Stream<Arguments> itemValidationFailures() {
    List<Arguments> cases = new ArrayList<>();
    cases.add(failure("external_id empty", i -> i.put("external_id", "")));
    cases.add(failure("external_id over 512", i -> i.put("external_id", "x".repeat(513))));
    cases.add(failure("display_name empty", i -> snippetOf(i).put("display_name", "")));
    cases.add(
        failure("display_name over 200", i -> snippetOf(i).put("display_name", "h".repeat(201))));
    cases.add(failure("display_name not a string", i -> snippetOf(i).put("display_name", 7)));
    cases.add(
        failure("body over 32 KiB in UTF-8", i -> snippetOf(i).put("body", "é".repeat(16385))));
    cases.add(failure("body not a string", i -> snippetOf(i).put("body", 7)));
    cases.add(failure("51 synonyms", i -> fill(snippetOf(i).putArray("synonyms"), 51, "syn")));
    cases.add(failure("empty synonym", i -> snippetOf(i).putArray("synonyms").add("")));
    cases.add(
        failure("synonym over 200", i -> snippetOf(i).putArray("synonyms").add("s".repeat(201))));
    cases.add(failure("non-string synonym", i -> snippetOf(i).putArray("synonyms").add(7)));
    cases.add(
        failure(
            "51 asset links",
            i -> {
              ArrayNode links = snippetOf(i).putArray("asset_links");
              for (int n = 0; n < 51; n++) {
                links.add(link("RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", ORDERS));
              }
            }));
    cases.add(
        failure(
            "URL not http",
            i -> linksOf(i).add(link("SOURCE", "ASSET_TYPE_EXTERNAL_URL", "ftp://wiki/x"))));
    cases.add(
        failure(
            "URL not absolute",
            i -> linksOf(i).add(link("SOURCE", "ASSET_TYPE_EXTERNAL_URL", "/finance/metrics"))));
    cases.add(
        failure(
            "URL over 2048",
            i ->
                linksOf(i)
                    .add(
                        link(
                            "SOURCE",
                            "ASSET_TYPE_EXTERNAL_URL",
                            "https://wiki.example.com/" + "p".repeat(2030)))));
    cases.add(
        failure(
            "invalid link category",
            i -> linksOf(i).add(link("DATA_MAPPING", "ASSET_TYPE_UC_TABLE", ORDERS))));
    cases.add(
        failure(
            "invalid asset type",
            i -> linksOf(i).add(link("SOURCE", "ASSET_TYPE_UC_FUNCTION", NET_AMOUNT))));
    cases.add(
        failure(
            "foreign scope",
            i ->
                ((ObjectNode) linksOf(i).get(0))
                    .put("asset_scope_id", UUID.randomUUID().toString())));
    cases.add(failure("source_update_time not RFC 3339", i -> i.put("source_update_time", "now")));
    return cases.stream();
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("itemValidationFailures")
  @SneakyThrows
  public void item_validation_failures(String rule, Consumer<ObjectNode> breakItem) {
    ObjectNode bad = item("bad", "A broken item");
    breakItem.accept(bad);

    List<MergeResult> results = merge(1, bad, item("good", "Good"));

    assertThat(results.get(0).getOutcome()).as(rule).isEqualTo(MergeOutcome.FAILED);
    assertThat(results.get(0).getErrorCode()).as(rule).isEqualTo("INVALID_ARGUMENT");
    assertThat(results.get(0).getMessage()).as(rule).isNotBlank();
    assertThat(results.get(0).getName()).isNull();
    assertThat(results.get(0).getContentHash()).isNull();
    // An invalid external_id isn't echoed, since the result's external_id holds 1 to 512
    // characters.
    assertThat(results.get(0).getExternalId())
        .isEqualTo(rule.startsWith("external_id") ? null : "bad");
    assertThat(results.get(1).getOutcome()).as(rule).isEqualTo(MergeOutcome.CREATED);
  }

  @Test
  @SneakyThrows
  public void budget_exhausted_is_not_attempted() {
    Properties properties = new Properties();
    properties.putAll(serverProperties);
    properties.setProperty(Property.KNOWLEDGE_MERGE_TIME_BUDGET.getKey(), "PT0S");
    SyncRepository repository =
        new SyncRepository(
            hibernateConfigurator.getSessionFactory(), new ServerProperties(properties));

    var response =
        repository.merge(sourceId, request("1", item("a", "First"), item("b", "Second")));

    assertThat(response.getResults())
        .extracting(r -> r.getOutcome().getValue(), r -> r.getName())
        .containsExactly(
            org.assertj.core.groups.Tuple.tuple("NOT_ATTEMPTED", null),
            org.assertj.core.groups.Tuple.tuple("NOT_ATTEMPTED", null));
    assertThat(count("SnippetDAO")).isZero();
    assertThat(count("SyncKeyDAO")).isZero();
  }

  @Test
  public void merge_while_run_is_locked_is_unavailable() {
    Properties hibernate = testDatabase.hibernateProperties();
    hibernate.setProperty(
        "hibernate.connection.url",
        testDatabase.jdbcUrl()
            + switch (SupportedDatabase.selected()) {
              case H2 -> ";LOCK_TIMEOUT=50";
              case POSTGRES_18 -> "?options=-c%20lock_timeout%3D50";
              case MYSQL_8 -> "?sessionVariables=innodb_lock_wait_timeout=1";
            });
    SyncRepository repository =
        new SyncRepository(
            testDatabase.openHibernateConfigurator(hibernate).getSessionFactory(),
            new ServerProperties(serverProperties));

    try (Session held = openSession()) {
      var tx = held.beginTransaction();
      held.createSelectionQuery("from SyncRunDAO where sourceId = :sourceId", SyncRunDAO.class)
          .setParameter("sourceId", sourceId)
          .setHibernateLockMode(LockMode.PESSIMISTIC_WRITE)
          .getSingleResult();
      assertThatThrownBy(() -> repository.merge(sourceId, request("1", item("a", "One"))))
          .isInstanceOf(BaseException.class)
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.UNAVAILABLE);
      tx.rollback();
    }
    assertThat(count("SyncKeyDAO")).isZero();
  }

  // ---------------------------------------------------------------------------
  // Content hash
  // ---------------------------------------------------------------------------

  @Test
  @SneakyThrows
  public void reordered_content_is_unchanged() {
    List<MergeResult> first =
        merge(1, twoOfEach(item("a", "First")), twoOfEach(item("b", "Second")));
    finishRunAndStart(2);
    ObjectNode a = twoOfEach(item("a", "First"));
    reorder(a);
    ObjectNode b = twoOfEach(item("b", "Second"));
    reorder(b);

    List<MergeResult> second = merge(2, b, a);

    assertThat(second).extracting(MergeResult::getOutcome).containsOnly(MergeOutcome.UNCHANGED);
    assertThat(second.get(1).getName()).isEqualTo(first.get(0).getName());
    assertThat(second.get(1).getContentHash()).isEqualTo(first.get(0).getContentHash());
    assertThat(second.get(0).getName()).isEqualTo(first.get(1).getName());
    assertThat(second.get(0).getContentHash()).isEqualTo(first.get(1).getContentHash());
    assertThat(key("a").getLastSeenRunId()).isEqualTo(2L);
    assertThat(key("a").getLastOutcome()).isEqualTo("UNCHANGED");
  }

  @ParameterizedTest
  @ValueSource(strings = {"SOURCE", "RELATED_ASSETS"})
  @SneakyThrows
  public void reordered_links_to_same_asset_are_unchanged(String category) {
    ObjectNode item = item("same-asset", "Orders");
    ArrayNode links = linksOf(item);
    links.removeAll();
    ObjectNode firstLink = link(category, "ASSET_TYPE_UC_TABLE", ORDERS);
    String other = category.equals("SOURCE") ? "RELATED_ASSETS" : "SOURCE";
    ObjectNode secondLink = link(other, "ASSET_TYPE_UC_TABLE", ORDERS);
    links.add(firstLink).add(secondLink).add(secondLink.deepCopy());

    MergeResult first = merge(1, item).get(0);
    assertThat(first.getOutcome()).isEqualTo(MergeOutcome.CREATED);
    assertThat(snippetsApi.getSnippet(idOf(first.getName())).getAssetLinks()).hasSize(3);
    finishRunAndStart(2);
    snippetOf(item).set("asset_links", reversed(links));
    MergeResult second = merge(2, item).get(0);

    assertThat(second.getOutcome()).isEqualTo(MergeOutcome.UNCHANGED);
    assertThat(second.getName()).isEqualTo(first.getName());
    assertThat(second.getContentHash()).isEqualTo(first.getContentHash());
  }

  @Test
  @SneakyThrows
  public void table_by_name_or_id_same_hash() {
    ObjectNode byName = item("by-name", "Orders");
    ObjectNode byUpperName = item("by-upper-name", "Orders");
    ((ObjectNode) linksOf(byUpperName).get(0)).put("asset_id", "KP.S.Orders");
    ObjectNode byId = item("by-id", "Orders");
    ((ObjectNode) linksOf(byId).get(0)).put("asset_id", ordersId);
    joinOrdersAndRefunds(byName, ORDERS, REFUNDS);
    joinOrdersAndRefunds(byUpperName, "Kp.S.ORDERS", "KP.s.Refunds");
    joinOrdersAndRefunds(byId, ordersId, refundsId);

    List<MergeResult> results = merge(1, byName, byUpperName, byId);

    assertThat(results).extracting(MergeResult::getOutcome).containsOnly(MergeOutcome.CREATED);
    assertThat(results)
        .extracting(MergeResult::getContentHash)
        .containsOnly(hashOf(results.get(0)));
    Snippet snippet = snippetsApi.getSnippet(idOf(results.get(0).getName()));
    // Links sort by asset_id, so the orders link's place depends on the random UUIDs.
    assertThat(snippet.getAssetLinks())
        .filteredOn(link -> link.getAssetType() == SnippetAssetType.UC_TABLE)
        .extracting(SnippetAssetLink::getAssetId)
        .containsExactlyInAnyOrder(ORDERS, REFUNDS);

    // A later run that names each item's join tables another way changes nothing.
    finishRunAndStart(2);
    ObjectNode byNameNowById = item("by-name", "Orders");
    joinOrdersAndRefunds(byNameNowById, ordersId, refundsId);
    ObjectNode byUpperNameNowByName = item("by-upper-name", "Orders");
    joinOrdersAndRefunds(byUpperNameNowByName, ORDERS, REFUNDS);
    ObjectNode byIdNowByUpperName = item("by-id", "Orders");
    joinOrdersAndRefunds(byIdNowByUpperName, "KP.S.ORDERS", "kp.S.REFUNDS");

    List<MergeResult> again = merge(2, byNameNowById, byUpperNameNowByName, byIdNowByUpperName);

    assertThat(again).extracting(MergeResult::getOutcome).containsOnly(MergeOutcome.UNCHANGED);
    assertThat(again)
        .extracting(MergeResult::getName)
        .containsExactlyElementsOf(results.stream().map(MergeResult::getName).toList());
    assertThat(again).extracting(MergeResult::getContentHash).containsOnly(hashOf(results.get(0)));
  }

  @Test
  @SneakyThrows
  public void merge_hash_equals_uuid_normalized_content_of_get_response() {
    ObjectNode item = item("net-revenue", "Net revenue");
    snippetOf(item).putArray("synonyms").add("net sales").add("revenue, net");
    MergeResult result = merge(1, item).get(0);
    HttpResponse<String> response =
        TestUtils.sendRawGet(serverConfig, "/api/2.1/unity-catalog/knowledge/" + result.getName());
    assertThat(response.statusCode()).isEqualTo(200);
    JsonNode snippet = MAPPER.readTree(response.body());
    assertThat(snippet.get("display_name").asText()).isEqualTo("Net revenue");
    assertThat(snippet.get("synonyms")).hasSize(2);
    assertThat(snippet.get("content_hash").asText()).isEqualTo(result.getContentHash());
    assertThat(hashOfContentFields(withStoredIds(snippet))).isEqualTo(result.getContentHash());
  }

  @Test
  @SneakyThrows
  public void absent_and_empty_synonyms_hash_alike() {
    ObjectNode absent = item("absent", "Orders");
    snippetOf(absent).remove("synonyms");
    ObjectNode empty = item("empty", "Orders");
    snippetOf(empty).putArray("synonyms");
    List<MergeResult> results = merge(1, absent, empty);
    assertThat(results).extracting(MergeResult::getOutcome).containsOnly(MergeOutcome.CREATED);
    assertThat(results.get(1).getContentHash()).isEqualTo(results.get(0).getContentHash());
  }

  // ---------------------------------------------------------------------------
  // Sync keys and counts
  // ---------------------------------------------------------------------------

  @Test
  @SneakyThrows
  public void failed_new_item_counted() {
    ObjectNode bad = item("bad", "Broken");
    snippetOf(bad).put("display_name", "");

    assertFailed(merge(1, bad).get(0), ErrorCode.INVALID_ARGUMENT, "display_name");

    SyncKeyDAO key = key("bad");
    assertThat(key.getRecordId()).isNull();
    assertThat(key.getRecordType()).isNull();
    assertThat(key.getContentHash()).isNull();
    assertThat(key.getLastOutcome()).isEqualTo("FAILED");
    assertThat(key.getLastSeenRunId()).isEqualTo(1L);

    MergeResult fixed = merge(1, item("bad", "Fixed")).get(0);
    assertThat(fixed.getOutcome()).isEqualTo(MergeOutcome.CREATED);
    assertThat(key("bad").getRecordId()).hasToString(idOf(fixed.getName()));
  }

  @Test
  @SneakyThrows
  public void failed_known_item_keeps_its_snippet() {
    MergeResult created = merge(1, item("a", "First")).get(0);
    finishRunAndStart(2);
    ObjectNode broken = item("a", "First, now broken");
    linksOf(broken).add(link("RELATED_ASSETS", "ASSET_TYPE_UC_TABLE", "kp.s.missing"));

    assertFailed(merge(2, broken).get(0), ErrorCode.NOT_FOUND, "Asset not found: ");

    SyncKeyDAO key = key("a");
    assertThat(key.getLastSeenRunId()).isEqualTo(2L);
    assertThat(key.getLastOutcome()).isEqualTo("FAILED");
    assertThat(key.getRecordId()).hasToString(idOf(created.getName()));
    assertThat(snippetsApi.getSnippet(idOf(created.getName())).getDisplayName()).isEqualTo("First");
  }

  @Test
  @SneakyThrows
  public void retried_merge_keeps_created_count() {
    merge(1, item("a", "First"));
    merge(1, item("b", "Second"));
    merge(1, item("b", "Second, replaced"));

    List<MergeResult> retried = merge(1, item("a", "First"), item("b", "Second, replaced"));

    assertThat(retried).extracting(MergeResult::getOutcome).containsOnly(MergeOutcome.UNCHANGED);
    assertThat(key("a").getLastOutcome()).isEqualTo("CREATED");
    assertThat(key("b").getLastOutcome()).isEqualTo("REPLACED");
  }

  // ---------------------------------------------------------------------------
  // Request-level failures
  // ---------------------------------------------------------------------------

  @Test
  @SneakyThrows
  public void request_level_failures() {
    ObjectNode[] tooMany =
        IntStream.range(0, 1001).mapToObj(n -> item("x" + n, "Item")).toArray(ObjectNode[]::new);
    assertHttpApiException(
        postMerge(sourceId, request("1", tooMany)), ErrorCode.INVALID_ARGUMENT, "at most 1000");
    assertHttpApiException(
        postMerge(sourceId, request("1", item("same", "One"), item("same", "Two"))),
        ErrorCode.INVALID_ARGUMENT,
        "Duplicate external_id: same");
    ObjectNode unknownItemField = item("a", "One");
    unknownItemField.put("name", "snippets/x");
    assertHttpApiException(
        postMerge(sourceId, request("1", item("ok", "Fine"), unknownItemField)),
        ErrorCode.INVALID_ARGUMENT,
        "name");
    ObjectNode unknownSnippetField = item("a", "One");
    snippetOf(unknownSnippetField).put("content_hash", "0".repeat(64));
    assertHttpApiException(
        postMerge(sourceId, request("1", unknownSnippetField)),
        ErrorCode.INVALID_ARGUMENT,
        "content_hash");
    ObjectNode page = item("p", "A page");
    page.remove("snippet");
    page.putObject("page").put("display_name", "A page").put("state", "PUBLISHED");
    assertHttpApiException(
        postMerge(sourceId, request("1", item("valid-before-bad-page", "Valid"), page)),
        ErrorCode.INVALID_ARGUMENT,
        "page");
    ObjectNode unknownTopLevel = request("1", item("a", "One"));
    unknownTopLevel.put("force", true);
    assertHttpApiException(
        postMerge(sourceId, unknownTopLevel), ErrorCode.INVALID_ARGUMENT, "force");
    setRunState(1, "FINISHED");
    assertHttpApiException(
        postMerge(sourceId, request("1", item("a", "One"))),
        ErrorCode.FAILED_PRECONDITION,
        "not running");

    assertThat(count("SnippetDAO")).isZero();
    assertThat(count("SyncKeyDAO")).isZero();
  }

  @Test
  @SneakyThrows
  public void merge_into_idle_run_expires_it() {
    try (Session session = openSession()) {
      var tx = session.beginTransaction();
      SyncRunDAO run = runRow(session, 1);
      run.setLastMergeTime(new Date(System.currentTimeMillis() - 25L * 60 * 60 * 1000));
      tx.commit();
    }

    assertHttpApiException(
        postMerge(sourceId, request("1", item("a", "One"))),
        ErrorCode.FAILED_PRECONDITION,
        "expired");

    assertThat(runRow(1).getState()).isEqualTo("EXPIRED");
    assertThat(count("SnippetDAO")).isZero();
  }

  @Test
  @SneakyThrows
  public void merge_into_unknown_run_is_400() {
    assertHttpApiException(
        postMerge(sourceId, request("7", item("a", "One"))),
        ErrorCode.FAILED_PRECONDITION,
        "not running");
  }

  @Test
  @SneakyThrows
  public void merge_into_failed_safe_run_is_400() {
    setRunState(1, "FAILED_SAFE");

    assertHttpApiException(
        postMerge(sourceId, request("1", item("a", "One"))),
        ErrorCode.FAILED_PRECONDITION,
        "not running");
    assertThat(runRow(1).getState()).isEqualTo("FAILED_SAFE");
  }

  @Test
  @SneakyThrows
  public void merge_on_missing_source_is_404() {
    assertHttpApiException(
        postMerge(UUID.randomUUID(), request("1", item("a", "One"))),
        ErrorCode.NOT_FOUND,
        "Knowledge source not found");
  }

  @Test
  @SneakyThrows
  public void non_integer_run_id_is_400() {
    for (String runId : List.of("one", "1.5", "")) {
      assertHttpApiException(
          postMerge(sourceId, request(runId, item("a", "One"))),
          ErrorCode.INVALID_ARGUMENT,
          "run_id");
    }
  }

  @Test
  public void malformed_snippet_id_is_404() {
    assertApiException(
        () -> snippetsApi.getSnippet("not-a-uuid"),
        ErrorCode.NOT_FOUND,
        "Snippet not found: snippets/not-a-uuid");
    assertApiException(
        () -> snippetsApi.getSnippet(UUID.randomUUID().toString()),
        ErrorCode.NOT_FOUND,
        "Snippet not found");
  }

  @Test
  public void merge_through_repository_rejects_missing_items() {
    SyncRepository repository =
        new SyncRepository(
            hibernateConfigurator.getSessionFactory(), new ServerProperties(serverProperties));
    ObjectNode body = MAPPER.createObjectNode().put("run_id", "1");

    assertThatThrownBy(() -> repository.merge(sourceId, body))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("items");
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  /** The same content as {@link #item}, through the generated client's models. */
  private static MergeItem clientItem(String externalId, String displayName) {
    return new MergeItem()
        .externalId(externalId)
        .snippet(
            new SnippetContent()
                .displayName(displayName)
                .body("Finance reports net revenue after refunds.")
                .synonyms(List.of("net sales"))
                .assetLinks(
                    List.of(
                        new SnippetAssetLink()
                            .category(AssetLinkCategory.RELATED_ASSETS)
                            .assetType(SnippetAssetType.UC_TABLE)
                            .assetId(ORDERS),
                        new SnippetAssetLink()
                            .category(AssetLinkCategory.SOURCE)
                            .assetType(SnippetAssetType.EXTERNAL_URL)
                            .assetId(WIKI))));
  }

  private static Arguments failure(String rule, Consumer<ObjectNode> breakItem) {
    return Arguments.of(rule, breakItem);
  }

  private static void fill(ArrayNode array, int count, String prefix) {
    for (int n = 0; n < count; n++) {
      array.add(prefix + n);
    }
  }

  /** Gives the item two synonyms in a fixed order. */
  private static ObjectNode twoOfEach(ObjectNode item) {
    snippetOf(item).putArray("synonyms").add("net sales").add("sales, net");
    return item;
  }

  /** Reverses only the links, whose order is canonicalized by the server. */
  private static void reorder(ObjectNode item) {
    snippetOf(item).set("asset_links", reversed(linksOf(item)));
  }

  private static ArrayNode reversed(JsonNode array) {
    ArrayNode reversed = MAPPER.createArrayNode();
    for (int n = array.size() - 1; n >= 0; n--) {
      reversed.add(array.get(n));
    }
    return reversed;
  }

  private static void assertFailed(MergeResult result, ErrorCode errorCode, String message) {
    assertThat(result.getOutcome()).isEqualTo(MergeOutcome.FAILED);
    assertThat(result.getErrorCode()).isEqualTo(errorCode.name());
    assertThat(result.getMessage()).contains(message);
    assertThat(result.getName()).isNull();
  }

  private static String hashOf(MergeResult result) {
    return result.getContentHash();
  }

  /** The GET response with linked table names replaced by their stored UUIDs. */
  private JsonNode withStoredIds(JsonNode snippet) {
    ObjectNode copy = (ObjectNode) snippet.deepCopy();
    for (JsonNode link : copy.get("asset_links")) {
      ((ObjectNode) link).put("asset_id", storedId(link.get("asset_id").asText()));
    }
    return copy;
  }

  private String storedId(String name) {
    return Map.of(ORDERS, ordersId, REFUNDS, refundsId, NET_AMOUNT, netAmountId)
        .getOrDefault(name, name);
  }

  /** Hashes the nonempty content fields, retaining scope IDs and normalized table IDs. */
  private static String hashOfContentFields(JsonNode snippet) {
    ObjectNode content = MAPPER.createObjectNode();
    for (String field : List.of("display_name", "body", "synonyms", "asset_links")) {
      JsonNode value = snippet.get(field);
      if (value != null
          && !value.isNull()
          && !(value.isTextual() && value.textValue().isEmpty())
          && !(value.isArray() && value.isEmpty())) {
        content.set(field, value);
      }
    }
    return CanonicalJson.sha256Hex(content);
  }
}
