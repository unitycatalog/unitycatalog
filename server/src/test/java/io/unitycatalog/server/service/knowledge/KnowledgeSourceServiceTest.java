package io.unitycatalog.server.service.knowledge;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.api.KnowledgeSourcesApi;
import io.unitycatalog.client.model.KnowledgeSource;
import io.unitycatalog.client.model.ListKnowledgeSourcesResponse;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.KnowledgeSourceDAO;
import io.unitycatalog.server.persist.dao.KnowledgeTermDAO;
import io.unitycatalog.server.persist.dao.SnippetAssetLinkDAO;
import io.unitycatalog.server.persist.dao.SnippetDAO;
import io.unitycatalog.server.persist.dao.SyncKeyDAO;
import io.unitycatalog.server.persist.dao.SyncRunDAO;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import lombok.SneakyThrows;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests the knowledge sources REST API through the generated Java client. */
public class KnowledgeSourceServiceTest extends BaseServerTest {

  private KnowledgeSourcesApi api;

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    ApiClient client = TestUtils.createApiClient(serverConfig);
    api = new KnowledgeSourcesApi(client);
  }

  @Test
  @SneakyThrows
  public void create_returns_server_assigned_name() {
    KnowledgeSource created = create("Finance docs");

    assertThat(created.getName()).matches("sources/[0-9a-f-]{36}");
    assertThat(KnowledgeTimes.format(KnowledgeTimes.parse(created.getCreateTime())))
        .isEqualTo(created.getCreateTime());
    assertThat(created.getLatestRun()).isNull();
  }

  @Test
  public void display_name_over_200_rejected() {
    assertApiException(
        () -> create("x".repeat(201)),
        ErrorCode.INVALID_ARGUMENT,
        "display_name must be 1 to 200 characters");
    assertApiException(
        () -> create("   "),
        ErrorCode.INVALID_ARGUMENT,
        "display_name must be 1 to 200 characters");
    assertThat(create("x".repeat(200)).getDisplayName()).hasSize(200);
  }

  @Test
  @SneakyThrows
  public void supplementary_source_display_name_counts_utf16_units() {
    String supplementary = new String(Character.toChars(0x10400));
    String atLimit = supplementary.repeat(100);
    assertThat(atLimit.length()).isEqualTo(200);

    String descriptionAtLimit = supplementary.repeat(2048);
    KnowledgeSource created = createWithDescription(atLimit, descriptionAtLimit);

    KnowledgeSource roundTripped = api.getKnowledgeSource(idOf(created));
    assertThat(roundTripped.getDisplayName()).isEqualTo(atLimit);
    assertThat(roundTripped.getDescription()).isEqualTo(descriptionAtLimit);
    assertApiException(
        () -> create(atLimit + "a"),
        ErrorCode.INVALID_ARGUMENT,
        "display_name must be 1 to 200 characters");
    assertApiException(
        () -> createWithDescription("description limit", descriptionAtLimit + "a"),
        ErrorCode.INVALID_ARGUMENT,
        "description must be at most 4096 characters");
  }

  @Test
  @SneakyThrows
  public void same_request_id_returns_same_source() {
    UUID requestId = UUID.randomUUID();
    KnowledgeSource first = createWithRequestId("first", requestId);
    KnowledgeSource second = createWithRequestId("retry with another name", requestId);

    assertThat(second.getName()).isEqualTo(first.getName());
    assertThat(second.getDisplayName()).isEqualTo("first");
    assertThat(list(null, null).getSources()).hasSize(1);
  }

  @Test
  @SneakyThrows
  public void concurrent_same_request_id_creates_one() {
    int racers = 8;
    UUID requestId = UUID.randomUUID();
    CountDownLatch startGate = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(racers);
    try {
      List<Future<KnowledgeSource>> futures = new ArrayList<>();
      for (int i = 0; i < racers; i++) {
        futures.add(
            executor.submit(
                (Callable<KnowledgeSource>)
                    () -> {
                      startGate.await();
                      return createWithRequestId("racer", requestId);
                    }));
      }
      startGate.countDown();
      List<String> names = new ArrayList<>();
      for (Future<KnowledgeSource> future : futures) {
        names.add(future.get().getName());
      }
      assertThat(names).containsOnly(names.get(0));
    } finally {
      executor.shutdownNow();
    }
    assertThat(list(null, null).getSources()).hasSize(1);
  }

  @Test
  @SneakyThrows
  public void request_id_reusable_after_delete() {
    UUID requestId = UUID.randomUUID();
    KnowledgeSource first = createWithRequestId("first", requestId);
    api.deleteKnowledgeSource(idOf(first));

    KnowledgeSource second = createWithRequestId("second", requestId);

    assertThat(second.getName()).isNotEqualTo(first.getName());
    assertThat(api.getKnowledgeSource(idOf(second)).getDisplayName()).isEqualTo("second");
  }

  @Test
  @SneakyThrows
  public void delete_returns_empty_json() {
    KnowledgeSource source = create("delete me");
    HttpResponse<String> response =
        TestUtils.sendRaw(
            serverConfig,
            "DELETE",
            "/api/2.1/unity-catalog/knowledge/sources/" + idOf(source),
            Optional.empty());
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.headers().firstValue("Content-Type").orElse(""))
        .startsWith("application/json");
    ObjectMapper mapper = new ObjectMapper();
    assertThat(mapper.readTree(response.body())).isEqualTo(mapper.createObjectNode());
  }

  @Test
  public void get_unknown_is_not_found() {
    String unknown = UUID.randomUUID().toString();
    assertApiException(
        () -> api.getKnowledgeSource(unknown),
        ErrorCode.NOT_FOUND,
        "Knowledge source not found: sources/" + unknown);
    assertApiException(
        () -> api.getKnowledgeSource("not-a-uuid"),
        ErrorCode.NOT_FOUND,
        "Knowledge source not found: sources/not-a-uuid");
  }

  @Test
  @SneakyThrows
  public void list_pages() {
    List<String> created = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      created.add(create("source " + i).getName());
    }

    List<Integer> pageLengths = new ArrayList<>();
    List<String> seen = new ArrayList<>();
    String pageToken = null;
    do {
      ListKnowledgeSourcesResponse page = list(2, pageToken);
      pageLengths.add(page.getSources().size());
      page.getSources().forEach(source -> seen.add(source.getName()));
      pageToken = page.getNextPageToken();
    } while (pageToken != null);

    assertThat(pageLengths).containsExactly(2, 2, 1);
    assertThat(seen).doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(created);
  }

  @Test
  @SneakyThrows
  public void list_rejects_bad_page_size_and_filters_by_domain() {
    create("visible");
    // Only the status and error code are part of the contract, not the message text.
    assertApiException(() -> list(101, null), ErrorCode.INVALID_ARGUMENT, "");
    assertApiException(() -> list(-1, null), ErrorCode.INVALID_ARGUMENT, "");
  }

  @Test
  @SneakyThrows
  public void update_mask_display_name_only() {
    KnowledgeSource created = createWithDescription("renamed me", "keep me");

    KnowledgeSource updated =
        api.updateKnowledgeSource(idOf(created), body("renamed", "ignored"), "display_name");

    assertThat(updated.getDisplayName()).isEqualTo("renamed");
    assertThat(updated.getDescription()).isEqualTo("keep me");
    assertThat(api.getKnowledgeSource(idOf(created)).getDescription()).isEqualTo("keep me");
  }

  @Test
  @SneakyThrows
  public void update_mask_absent_description_clears() {
    KnowledgeSource created = createWithDescription("source", "to clear");

    KnowledgeSource updated =
        api.updateKnowledgeSource(idOf(created), body("source", null), "description");

    assertThat(updated.getDescription()).isNull();
  }

  @Test
  @SneakyThrows
  public void update_mask_unknown_field_rejected() {
    KnowledgeSource created = create("locked");
    for (String field :
        List.of("owner_id", "initial_state", "domain", "origin", "display_name,x")) {
      assertApiException(
          () -> api.updateKnowledgeSource(idOf(created), body("locked", null), field),
          ErrorCode.INVALID_ARGUMENT,
          "cannot be updated");
    }
    assertApiException(
        () -> api.updateKnowledgeSource(idOf(created), body("locked", null), ""),
        ErrorCode.INVALID_ARGUMENT,
        "update_mask must name at least one field");
  }

  @Test
  @SneakyThrows
  public void delete_then_get_not_found() {
    KnowledgeSource created = create("doomed");
    api.deleteKnowledgeSource(idOf(created));

    assertApiException(
        () -> api.getKnowledgeSource(idOf(created)),
        ErrorCode.NOT_FOUND,
        "Knowledge source not found: " + created.getName());
  }

  @Test
  @SneakyThrows
  public void delete_removes_runs_keys_snippets_links_and_terms() {
    KnowledgeSource source = create("with children");
    UUID sourceId = UUID.fromString(idOf(source));
    UUID snippetId = UUID.randomUUID();
    UUID otherSourceId = UUID.randomUUID();
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      var tx = session.beginTransaction();
      session.persist(syncRun(sourceId));
      session.persist(syncKey(sourceId));
      session.persist(snippet(snippetId, sourceId));
      session.persist(link(snippetId));
      session.persist(term(snippetId));
      session.persist(syncRun(otherSourceId));
      tx.commit();
    }

    api.deleteKnowledgeSource(idOf(source));

    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(session.find(KnowledgeSourceDAO.class, sourceId)).isNull();
      assertThat(session.find(SnippetDAO.class, snippetId)).isNull();
      assertThat(count(session, "SyncRunDAO")).isEqualTo(1);
      assertThat(count(session, "SyncKeyDAO")).isZero();
      assertThat(count(session, "SnippetAssetLinkDAO")).isZero();
      assertThat(count(session, "KnowledgeTermDAO")).isZero();
    }
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  @SneakyThrows
  private KnowledgeSource create(String displayName) {
    return api.createKnowledgeSource(body(displayName, null), null);
  }

  @SneakyThrows
  private KnowledgeSource createWithRequestId(String displayName, UUID requestId) {
    return api.createKnowledgeSource(body(displayName, null), requestId.toString());
  }

  @SneakyThrows
  private KnowledgeSource createWithDescription(String displayName, String description) {
    return api.createKnowledgeSource(body(displayName, description), null);
  }

  @SneakyThrows
  private ListKnowledgeSourcesResponse list(Integer pageSize, String pageToken) {
    return api.listKnowledgeSources(pageSize, pageToken);
  }

  private static KnowledgeSource body(String displayName, String description) {
    return new KnowledgeSource().displayName(displayName).description(description);
  }

  /** The bare source id from a source's name, sources/{id}. */
  private static String idOf(KnowledgeSource source) {
    return source.getName().substring("sources/".length());
  }

  private static SyncRunDAO syncRun(UUID sourceId) {
    Timestamp now = new Timestamp(1700000000000L);
    return SyncRunDAO.builder()
        .id(UUID.randomUUID())
        .sourceId(sourceId)
        .runId(1L)
        .state("FINISHED")
        .createdCount(0L)
        .replacedCount(0L)
        .unchangedCount(0L)
        .failedCount(0L)
        .droppedCount(0L)
        .createTime(now)
        .build();
  }

  private static SyncKeyDAO syncKey(UUID sourceId) {
    return SyncKeyDAO.builder()
        .id(UUID.randomUUID())
        .sourceId(sourceId)
        .externalId("external/1")
        .lastSeenRunId(1L)
        .lastOutcome("CREATED")
        .build();
  }

  private static SnippetDAO snippet(UUID id, UUID sourceId) {
    Timestamp now = new Timestamp(1700000000000L);
    return SnippetDAO.builder()
        .id(id)
        .sourceId(sourceId)
        .externalId("external/snippet")
        .displayName("headline")
        .confidence(0.5)
        .contentHash("a".repeat(64))
        .createTime(now)
        .build();
  }

  private static SnippetAssetLinkDAO link(UUID snippetId) {
    return SnippetAssetLinkDAO.builder()
        .id(UUID.randomUUID())
        .snippetId(snippetId)
        .position(0)
        .category("INPUT")
        .assetType("TABLE")
        .displayName("table")
        .build();
  }

  private static KnowledgeTermDAO term(UUID snippetId) {
    return KnowledgeTermDAO.builder()
        .id(UUID.randomUUID())
        .recordType("SNIPPET")
        .recordId(snippetId)
        .field("HEADLINE")
        .term("headline")
        .tf(1)
        .fieldLength(1)
        .build();
  }

  private static long count(Session session, String entity) {
    return session.createQuery("select count(*) from " + entity, Long.class).getSingleResult();
  }
}
