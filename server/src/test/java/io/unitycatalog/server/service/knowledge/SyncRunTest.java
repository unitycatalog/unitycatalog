package io.unitycatalog.server.service.knowledge;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.KnowledgeSourcesApi;
import io.unitycatalog.client.api.SnippetsApi;
import io.unitycatalog.client.model.AssetLinkCategory;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.KnowledgeSource;
import io.unitycatalog.client.model.ListKnowledgeSourcesResponse;
import io.unitycatalog.client.model.MergeItem;
import io.unitycatalog.client.model.MergeKnowledgeSourceItemsRequest;
import io.unitycatalog.client.model.MergeOutcome;
import io.unitycatalog.client.model.MergeResult;
import io.unitycatalog.client.model.Snippet;
import io.unitycatalog.client.model.SnippetAssetLink;
import io.unitycatalog.client.model.SnippetAssetType;
import io.unitycatalog.client.model.SnippetContent;
import io.unitycatalog.client.model.SyncRun;
import io.unitycatalog.client.model.SyncRunState;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.SyncRunDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import lombok.SneakyThrows;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests sync runs of a knowledge source: starting and superseding runs, finishing them and the
 * fail-safe, expiry, and merges racing a finish. Runs are started, merged into and finished through
 * the REST API.
 */
public class SyncRunTest extends BaseServerTest {
  private static final String ORDERS = "kp.s.orders";
  private static final String MISSING = "kp.s.missing";
  private static final long TWENTY_FIVE_HOURS_MILLIS = 25L * 60 * 60 * 1000;
  private static final int CONCURRENCY_ROUNDS = 10;
  private static final int MERGE_THREADS = 8;
  private static final int ITEMS_PER_THREAD = 50;
  private static final int MAX_MERGE_ATTEMPTS = 20;
  private static final int MAX_UNAVAILABLE_RETRIES = 10;
  private static final long WAIT_SECONDS = 60;

  private KnowledgeSourcesApi sourcesApi;
  private SnippetsApi snippetsApi;
  private UUID sourceId;

  @BeforeEach
  @Override
  @SneakyThrows
  public void setUp() {
    super.setUp();
    ApiClient client = TestUtils.createApiClient(serverConfig);
    sourcesApi = new KnowledgeSourcesApi(client);
    snippetsApi = new SnippetsApi(client);
    new SdkCatalogOperations(client).createCatalog(new CreateCatalog().name("kp"));
    new SdkSchemaOperations(client).createSchema(new CreateSchema().catalogName("kp").name("s"));
    createTable("orders");
    sourceId = createSource();
  }

  // ---------------------------------------------------------------------------
  // Runs
  // ---------------------------------------------------------------------------

  @Test
  @SneakyThrows
  public void run_ids_increase_and_supersede() {
    SyncRun first = startRun();
    assertThat(first.getRunId()).isEqualTo("1");
    assertThat(first.getName()).isEqualTo("sources/" + sourceId + "/runs/1");
    assertThat(first.getState()).isEqualTo(SyncRunState.RUNNING);
    assertThat(first.getFinishTime()).isNull();
    assertThat(merge("1", item("a", "First")))
        .extracting(MergeResult::getOutcome)
        .containsExactly(MergeOutcome.CREATED);

    SyncRun second = startRun();

    assertThat(second.getRunId()).isEqualTo("2");
    assertThat(runRow(1).getState()).isEqualTo("SUPERSEDED");
    assertThat(runRow(1).getFinishTime()).isNotNull();
    assertApiException(
        () -> merge("1", item("b", "Second")), ErrorCode.FAILED_PRECONDITION, "not running");
    assertThat(startRun().getRunId()).isEqualTo("3");
  }

  @Test
  @SneakyThrows
  public void finish_drops_unsent() {
    startRun();
    List<MergeResult> first = merge("1", item("a", "A"), item("b", "B"), item("c", "C"));
    SyncRun finished = finish(1);
    assertThat(finished.getState()).isEqualTo(SyncRunState.FINISHED);
    assertThat(finished.getCreatedCount()).isEqualTo(3);
    assertThat(finished.getDroppedCount()).isZero();
    assertThat(finished.getFinishTime()).isNotNull();
    String c = first.get(2).getName();

    startRun();
    merge("2", item("a", "A"), item("b", "B"));
    SyncRun second = finish(2);

    assertThat(second.getDroppedCount()).isEqualTo(1);
    assertThat(second.getUnchangedCount()).isEqualTo(2);
    assertApiException(
        () -> snippetsApi.getSnippet(idOf(c)), ErrorCode.NOT_FOUND, "Snippet not found");
  }

  @Test
  @SneakyThrows
  public void finish_counts_distinct_outcomes() {
    startRun();
    merge("1", item("a", "A"), item("b", "B"), item("c", "C"), item("e", "E"));
    finish(1);

    startRun();
    List<MergeResult> results =
        merge(
            "2",
            item("a", "A"),
            item("b", "B changed"),
            missingItem("c", "C changed"),
            item("d", "D"));
    SyncRun run = finish(2);

    assertThat(results)
        .extracting(MergeResult::getOutcome)
        .containsExactly(
            MergeOutcome.UNCHANGED,
            MergeOutcome.REPLACED,
            MergeOutcome.FAILED,
            MergeOutcome.CREATED);
    assertThat(run.getCreatedCount()).isEqualTo(1);
    assertThat(run.getReplacedCount()).isEqualTo(1);
    assertThat(run.getUnchangedCount()).isEqualTo(1);
    assertThat(run.getFailedCount()).isEqualTo(1);
    assertThat(run.getDroppedCount()).isEqualTo(1);
  }

  @Test
  @SneakyThrows
  public void failed_item_keeps_previous_snippet() {
    startRun();
    String name = merge("1", item("c", "C")).get(0).getName();
    finish(1);

    startRun();
    MergeResult failed = merge("2", missingItem("c", "C changed")).get(0);
    SyncRun run = finish(2);

    assertThat(failed.getOutcome()).isEqualTo(MergeOutcome.FAILED);
    assertThat(failed.getErrorCode()).isEqualTo(ErrorCode.NOT_FOUND.name());
    assertThat(run.getFailedCount()).isEqualTo(1);
    assertThat(run.getDroppedCount()).isZero();
    assertThat(snippetsApi.getSnippet(idOf(name)).getDisplayName()).isEqualTo("C");
  }

  @Test
  @SneakyThrows
  public void finish_is_idempotent() {
    startRun();
    merge("1", item("a", "A"), item("b", "B"));
    finish(1);
    startRun();
    merge("2", item("a", "A"));
    SyncRun first = finish(2);

    SyncRun again = finish(2);

    assertThat(again).isEqualTo(first);
    assertThat(again.getDroppedCount()).isEqualTo(1);
    assertThat(runRow(2).getDroppedCount()).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SneakyThrows
  public void finish_failed_safe_or_expired_run_again_is_400(boolean force) {
    startRun();
    List<String> names = mergeCount("1", 20);
    finish(1);
    startRun();
    assertApiException(
        () -> finish(2, false),
        ErrorCode.FAILED_PRECONDITION,
        "Finishing would drop 20 of 20 records");
    assertThat(runRow(2).getState()).isEqualTo("FAILED_SAFE");
    assertApiException(() -> finish(2, force), ErrorCode.FAILED_PRECONDITION, "failed safe");
    assertThat(runRow(2).getState()).isEqualTo("FAILED_SAFE");

    startRun();
    backdateCreateTime(3);
    assertApiException(() -> finish(3, force), ErrorCode.FAILED_PRECONDITION, "expired");
    assertThat(runRow(3).getState()).isEqualTo("EXPIRED");
    assertApiException(() -> finish(3, force), ErrorCode.FAILED_PRECONDITION, "expired");

    assertServed(names);
  }

  @Test
  @SneakyThrows
  public void run_without_merges_expires() {
    startRun();
    backdateCreateTime(1);

    assertApiException(() -> finish(1), ErrorCode.FAILED_PRECONDITION, "expired");

    assertThat(runRow(1).getState()).isEqualTo("EXPIRED");
    assertThat(runRow(1).getFinishTime()).isNotNull();
  }

  @Test
  @SneakyThrows
  public void delete_source_removes_everything() {
    startRun();
    List<String> names = mergeCount("1", 2);
    finish(1);
    assertThat(count("KnowledgeTermDAO")).isPositive();

    sourcesApi.deleteKnowledgeSource(sourceId.toString());

    for (String name : names) {
      assertApiException(
          () -> snippetsApi.getSnippet(idOf(name)), ErrorCode.NOT_FOUND, "Snippet not found");
    }
    assertThat(count("KnowledgeTermDAO")).isZero();
    assertThat(count("SnippetAssetLinkDAO")).isZero();
    assertThat(count("SnippetDAO")).isZero();
    assertThat(count("SyncKeyDAO")).isZero();
    assertThat(count("SyncRunDAO")).isZero();
  }

  @Test
  @SneakyThrows
  public void latest_run_is_highest_run_id() {
    KnowledgeSource other = createSource("Other wiki");
    assertThat(sourcesApi.getKnowledgeSource(sourceId.toString()).getLatestRun()).isNull();

    startRun();
    startRun();

    assertThat(sourcesApi.getKnowledgeSource(sourceId.toString()).getLatestRun().getRunId())
        .isEqualTo("2");
    ListKnowledgeSourcesResponse listed = sourcesApi.listKnowledgeSources(null, null);
    KnowledgeSource ours = find(listed, sourceId);
    assertThat(ours.getLatestRun().getRunId()).isEqualTo("2");
    assertThat(find(listed, UUID.fromString(idOf(other.getName()))).getLatestRun()).isNull();
  }

  // ---------------------------------------------------------------------------
  // The fail-safe
  // ---------------------------------------------------------------------------

  @Test
  @SneakyThrows
  public void fail_safe_refuses_mass_drop() {
    startRun();
    List<String> names = mergeCount("1", 20);
    finish(1);

    startRun();
    assertApiException(
        () -> finish(2),
        ErrorCode.FAILED_PRECONDITION,
        "Finishing would drop 20 of 20 records. Start a new run and finish it with force=true to"
            + " drop them.");
    assertThat(runRow(2).getState()).isEqualTo("FAILED_SAFE");
    assertThat(runRow(2).getDroppedCount()).isZero();
    assertServed(names);

    startRun();
    SyncRun forced = finish(3, true);

    assertThat(forced.getDroppedCount()).isEqualTo(20);
    for (String name : names) {
      assertApiException(
          () -> snippetsApi.getSnippet(idOf(name)), ErrorCode.NOT_FOUND, "Snippet not found");
    }
  }

  /**
   * A finish refuses only when it drops more than 10 records and more than the share of the
   * source's records (0.75 by default), and not with force. (dropped, total) is 75% exactly at (12,
   * 16), which is not more than the share.
   */
  @ParameterizedTest(name = "drops {0} of {1}: refused={2}")
  @CsvSource({
    "10,10,false",
    "11,11,true",
    "11,20,false",
    "12,16,false",
    "13,16,true",
    "11,14,true"
  })
  @SneakyThrows
  public void fail_safe_boundaries(int dropped, int total, boolean refused) {
    startRun();
    mergeCount("1", total);
    finish(1);

    startRun();
    int sent = total - dropped;
    if (sent > 0) {
      mergeCount("2", sent);
    }

    if (refused) {
      assertApiException(
          () -> finish(2),
          ErrorCode.FAILED_PRECONDITION,
          "Finishing would drop " + dropped + " of " + total + " records.");
      assertThat(runRow(2).getState()).isEqualTo("FAILED_SAFE");
    } else {
      SyncRun run = finish(2);
      assertThat(run.getState()).isEqualTo(SyncRunState.FINISHED);
      assertThat(run.getDroppedCount()).isEqualTo(dropped);
    }
  }

  // ---------------------------------------------------------------------------
  // Expiry
  // ---------------------------------------------------------------------------

  @Test
  @SneakyThrows
  public void superseded_and_expired_runs_drop_nothing() {
    startRun();
    List<String> names = mergeCount("1", 2);
    startRun();
    assertThat(runRow(1).getState()).isEqualTo("SUPERSEDED");

    // Run 2 has merged, so its idle time runs from last_merge_time: start expires it.
    String c = merge("2", item("c", "C")).get(0).getName();
    backdateLastMergeTime(2);
    startRun();
    assertThat(runRow(2).getState()).isEqualTo("EXPIRED");

    // Run 3, started by the start above, has no merge, so its idle time runs from create_time.
    backdateCreateTime(3);
    assertApiException(() -> finish(1), ErrorCode.FAILED_PRECONDITION, "superseded");
    assertApiException(() -> finish(2), ErrorCode.FAILED_PRECONDITION, "expired");
    assertApiException(() -> finish(3), ErrorCode.FAILED_PRECONDITION, "expired");

    assertThat(runRow(1).getDroppedCount()).isZero();
    assertThat(runRow(2).getDroppedCount()).isZero();
    assertThat(runRow(3).getDroppedCount()).isZero();
    assertThat(runRow(3).getState()).isEqualTo("EXPIRED");
    assertServed(names);
    assertServed(List.of(c));
  }

  @Test
  @SneakyThrows
  public void finishing_unknown_run_is_failed_precondition() {
    startRun();

    assertApiException(() -> finish(999999), ErrorCode.FAILED_PRECONDITION, "Sync run not found");
    assertApiException(
        () -> sourcesApi.finishSyncRun(UUID.randomUUID().toString(), "999999", false),
        ErrorCode.NOT_FOUND,
        "Knowledge source not found");
  }

  @Test
  @SneakyThrows
  public void run_calls_on_deleted_source_are_404() {
    startRun();
    sourcesApi.deleteKnowledgeSource(sourceId.toString());

    assertApiException(() -> startRun(), ErrorCode.NOT_FOUND, "Knowledge source not found");
    assertApiException(
        () -> merge("1", item("a", "A")), ErrorCode.NOT_FOUND, "Knowledge source not found");
    assertApiException(() -> finish(1), ErrorCode.NOT_FOUND, "Knowledge source not found");
  }

  // ---------------------------------------------------------------------------
  // Concurrency
  // ---------------------------------------------------------------------------

  /**
   * Eight threads keep merging fresh batches while one finish races them. Finish starts after three
   * successful merges; each racer stops when refused or after a bounded number of attempts.
   */
  @Test
  @SneakyThrows
  public void concurrent_merges_and_finish() {
    for (int round = 1; round <= CONCURRENCY_ROUNDS; round++) {
      sourceId = createSource();
      racingMergesAndFinish(round);
    }
  }

  @SneakyThrows
  private void racingMergesAndFinish(int round) {
    startRun();
    CountDownLatch startGate = new CountDownLatch(1);
    CountDownLatch threeMergesReturned = new CountDownLatch(3);
    ExecutorService pool = Executors.newFixedThreadPool(MERGE_THREADS + 1);
    try {
      List<Future<List<MergeAttempt>>> merges = new ArrayList<>();
      for (int thread = 0; thread < MERGE_THREADS; thread++) {
        int index = thread;
        merges.add(
            pool.submit(
                () -> {
                  startGate.await();
                  List<MergeAttempt> attempts = new ArrayList<>();
                  for (int attempt = 0; attempt < MAX_MERGE_ATTEMPTS; attempt++) {
                    MergeAttempt result = mergeWithRetries(index, attempt);
                    attempts.add(result);
                    if (result.results() == null) {
                      break;
                    }
                    threeMergesReturned.countDown();
                  }
                  return attempts;
                }));
      }
      Future<SyncRun> finish =
          pool.submit(
              () -> {
                if (!threeMergesReturned.await(WAIT_SECONDS, TimeUnit.SECONDS)) {
                  throw new IllegalStateException("fewer than three merges returned");
                }
                return finishRetryingUnavailable(1);
              });
      startGate.countDown();

      List<MergeAttempt> attempts = new ArrayList<>();
      for (Future<List<MergeAttempt>> merge : merges) {
        attempts.addAll(merge.get(WAIT_SECONDS, TimeUnit.SECONDS));
      }
      SyncRun finished = finish.get(WAIT_SECONDS, TimeUnit.SECONDS);

      List<MergeAttempt> succeeded = attempts.stream().filter(a -> a.results() != null).toList();
      List<MergeAttempt> refused =
          attempts.stream()
              .filter(a -> a.failure() != null)
              .filter(
                  a ->
                      a.failure().getCode() == ErrorCode.FAILED_PRECONDITION.getHttpStatus().code())
              .filter(a -> a.failure().getResponseBody().contains("FAILED_PRECONDITION"))
              .toList();
      assertThat(succeeded)
          .as("round %s: merges that succeeded", round)
          .hasSizeGreaterThanOrEqualTo(3);
      assertThat(refused).as("round %s: merges refused after the finish", round).isNotEmpty();
      assertThat(succeeded.size() + refused.size())
          .as("round %s: every merge succeeded or was refused as FAILED_PRECONDITION", round)
          .isEqualTo(attempts.size());
      for (MergeAttempt attempt : refused) {
        assertThat(countItems(attempt.externalIds()))
            .as("round %s: items of a refused merge are absent", round)
            .isZero();
      }
      assertThat(finished.getCreatedCount())
          .as("round %s: created items", round)
          .isEqualTo(ITEMS_PER_THREAD * succeeded.size());
      assertThat(finished.getDroppedCount()).as("round %s: dropped", round).isZero();
      assertThat(countItems(succeeded.stream().flatMap(a -> a.externalIds().stream()).toList()))
          .as("round %s: items of successful merges are served", round)
          .isEqualTo((long) ITEMS_PER_THREAD * succeeded.size());
    } finally {
      pool.shutdownNow();
    }
  }

  /** The outcome of one thread's merge: its results, or the error that ended the attempt. */
  private record MergeAttempt(
      List<String> externalIds, List<MergeResult> results, ApiException failure) {}

  /**
   * Merges one fresh 50-item batch, retrying UNAVAILABLE a bounded number of times. Any other error
   * is returned as the attempt's failure, so a 500 fails the assertions rather than the retry.
   */
  private MergeAttempt mergeWithRetries(int thread, int attempt) {
    List<String> externalIds =
        IntStream.range(0, ITEMS_PER_THREAD)
            .mapToObj(n -> "t" + thread + "-a" + attempt + "-" + n)
            .toList();
    List<MergeItem> items = externalIds.stream().map(id -> item(id, "Item " + id)).toList();
    int retries = 0;
    while (true) {
      try {
        return new MergeAttempt(externalIds, mergeItems("1", items), null);
      } catch (ApiException e) {
        if (!isUnavailable(e) || retries == MAX_UNAVAILABLE_RETRIES) {
          return new MergeAttempt(externalIds, null, e);
        }
        retries++;
      }
    }
  }

  /**
   * Finishes the run, retrying UNAVAILABLE up to the same bound as the merges. A finish that fails
   * with UNAVAILABLE has rolled back, so the retry is safe.
   */
  private SyncRun finishRetryingUnavailable(long runId) throws ApiException {
    int retries = 0;
    while (true) {
      try {
        return sourcesApi.finishSyncRun(sourceId.toString(), String.valueOf(runId), false);
      } catch (ApiException e) {
        if (!isUnavailable(e) || retries == MAX_UNAVAILABLE_RETRIES) {
          throw e;
        }
        retries++;
      }
    }
  }

  private static boolean isUnavailable(ApiException e) {
    return e.getResponseBody() != null && e.getResponseBody().contains("UNAVAILABLE");
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  private UUID createSource() {
    return sourceIdOf(createSource("Finance wiki"));
  }

  @SneakyThrows
  private KnowledgeSource createSource(String displayName) {
    return sourcesApi.createKnowledgeSource(new KnowledgeSource().displayName(displayName), null);
  }

  private static UUID sourceIdOf(KnowledgeSource source) {
    return UUID.fromString(source.getName().substring("sources/".length()));
  }

  @SneakyThrows
  private SyncRun startRun() {
    return sourcesApi.startSyncRun(sourceId.toString());
  }

  @SneakyThrows
  private SyncRun finish(long runId) {
    return finish(runId, false);
  }

  @SneakyThrows
  private SyncRun finish(long runId, boolean force) {
    return sourcesApi.finishSyncRun(sourceId.toString(), String.valueOf(runId), force);
  }

  /** Merges the items into the run, and returns the results of a merge that must succeed. */
  @SneakyThrows
  private List<MergeResult> merge(String runId, MergeItem... items) {
    return mergeItems(runId, List.of(items));
  }

  private List<MergeResult> mergeItems(String runId, List<MergeItem> items) throws ApiException {
    return sourcesApi
        .mergeKnowledgeSourceItems(
            sourceId.toString(), new MergeKnowledgeSourceItemsRequest().runId(runId).items(items))
        .getResults();
  }

  /** Merges {@code count} distinct items into the run, and returns the names of the snippets. */
  @SneakyThrows
  private List<String> mergeCount(String runId, int count) {
    List<MergeItem> items =
        IntStream.range(0, count).mapToObj(n -> item("item-" + n, "Item " + n)).toList();
    return mergeItems(runId, items).stream().map(MergeResult::getName).toList();
  }

  /** A METRIC_DEFINITION item that links kp.s.orders, which exists. */
  private static MergeItem item(String externalId, String headline) {
    return new MergeItem()
        .externalId(externalId)
        .snippet(new SnippetContent().displayName(headline).assetLinks(List.of(link(ORDERS))));
  }

  /** An item that links a table that doesn't exist, so the item fails alone. */
  private static MergeItem missingItem(String externalId, String headline) {
    return new MergeItem()
        .externalId(externalId)
        .snippet(new SnippetContent().displayName(headline).assetLinks(List.of(link(MISSING))));
  }

  private static SnippetAssetLink link(String table) {
    return new SnippetAssetLink()
        .category(AssetLinkCategory.RELATED_ASSETS)
        .assetType(SnippetAssetType.UC_TABLE)
        .assetId(table);
  }

  /** Asserts that every named snippet is served with its headline and no 404. */
  @SneakyThrows
  private void assertServed(Collection<String> names) {
    for (String name : names) {
      Snippet snippet = snippetsApi.getSnippet(idOf(name));
      assertThat(snippet.getName()).isEqualTo(name);
    }
  }

  private static String idOf(String name) {
    return name.substring(name.indexOf('/') + 1);
  }

  /** Sets the run's create_time 25 hours back, which expires a run that has no merge. */
  private void backdateCreateTime(long runId) {
    try (Session session = openSession()) {
      var tx = session.beginTransaction();
      runRow(session, runId)
          .setCreateTime(new Date(System.currentTimeMillis() - TWENTY_FIVE_HOURS_MILLIS));
      tx.commit();
    }
  }

  /** Sets the run's last_merge_time 25 hours back, which expires a run that has merged. */
  private void backdateLastMergeTime(long runId) {
    try (Session session = openSession()) {
      var tx = session.beginTransaction();
      runRow(session, runId)
          .setLastMergeTime(new Date(System.currentTimeMillis() - TWENTY_FIVE_HOURS_MILLIS));
      tx.commit();
    }
  }

  @SneakyThrows
  private String createTable(String name) {
    ColumnInfo amount =
        new ColumnInfo()
            .name("amount")
            .typeText("DOUBLE")
            .typeJson("{\"name\":\"amount\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}}")
            .typeName(ColumnTypeName.DOUBLE)
            .position(0)
            .nullable(true);
    return new SdkTableOperations(TestUtils.createApiClient(serverConfig))
        .createTable(
            new CreateTable()
                .name(name)
                .catalogName("kp")
                .schemaName("s")
                .columns(List.of(amount))
                .tableType(TableType.EXTERNAL)
                .dataSourceFormat(DataSourceFormat.DELTA)
                .storageLocation(Files.createTempDirectory(testDirectoryRoot, name).toString()))
        .getTableId();
  }

  private KnowledgeSource find(ListKnowledgeSourcesResponse listed, UUID id) {
    return listed.getSources().stream()
        .filter(source -> source.getName().equals("sources/" + id))
        .findFirst()
        .orElseThrow();
  }

  private Session openSession() {
    return hibernateConfigurator.getSessionFactory().openSession();
  }

  private SyncRunDAO runRow(long runId) {
    try (Session session = openSession()) {
      return runRow(session, runId);
    }
  }

  private SyncRunDAO runRow(Session session, long runId) {
    return session
        .createSelectionQuery(
            "from SyncRunDAO where sourceId = :sourceId and runId = :runId", SyncRunDAO.class)
        .setParameter("sourceId", sourceId)
        .setParameter("runId", runId)
        .getSingleResult();
  }

  /** The number of snippets and keys of the source with any of the external ids. */
  private long countItems(Collection<String> externalIds) {
    try (Session session = openSession()) {
      return session
          .createSelectionQuery(
              "select count(*) from SyncKeyDAO where sourceId = :sourceId and externalId in"
                  + " :externalIds and recordId is not null",
              Long.class)
          .setParameter("sourceId", sourceId)
          .setParameter("externalIds", externalIds)
          .getSingleResult();
    }
  }

  private long count(String entity) {
    try (Session session = openSession()) {
      return session.createQuery("select count(*) from " + entity, Long.class).getSingleResult();
    }
  }
}
