package io.unitycatalog.server.sdk.deltacommits;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static io.unitycatalog.server.utils.TestUtils.assertHttpApiException;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.api.DeltaCommitsApi;
import io.unitycatalog.client.delta.api.DeltaTablesApi;
import io.unitycatalog.client.delta.model.DeltaLoadTableResponse;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnInfos;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.DeltaCommit;
import io.unitycatalog.client.model.DeltaCommitInfo;
import io.unitycatalog.client.model.DeltaCommitMetadataProperties;
import io.unitycatalog.client.model.DeltaGetCommits;
import io.unitycatalog.client.model.DeltaGetCommitsResponse;
import io.unitycatalog.client.model.DeltaMetadata;
import io.unitycatalog.client.model.DeltaUniform;
import io.unitycatalog.client.model.DeltaUniformIceberg;
import io.unitycatalog.client.model.TableInfo;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.catalog.CatalogOperations;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.base.table.BaseTableCRUDTestEnv;
import io.unitycatalog.server.base.table.TableOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.DeltaCommitDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.service.delta.DeltaConsts;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.service.delta.DeltaUniformUtils;
import io.unitycatalog.server.testdatabase.SupportedDatabase;
import io.unitycatalog.server.utils.IcebergRestClient;
import io.unitycatalog.server.utils.JsonUtils;
import io.unitycatalog.server.utils.TestUtils;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.LongStream;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.hibernate.query.Query;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class SdkDeltaCommitsCRUDTest extends BaseTableCRUDTestEnv {

  private DeltaCommitsApi deltaCommitsApi;
  private TableInfo tableInfo;
  private static final String ZERO_UUID = "00000000-0000-0000-0000-000000000000";
  private static final Date SEEDED_UPDATED_AT = new Date(1_000_000_000_000L);

  @Override
  protected CatalogOperations createCatalogOperations(ServerConfig config) {
    return new SdkCatalogOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected SchemaOperations createSchemaOperations(ServerConfig config) {
    return new SdkSchemaOperations(TestUtils.createApiClient(config));
  }

  @Override
  protected TableOperations createTableOperations(ServerConfig config) {
    return new SdkTableOperations(TestUtils.createApiClient(config));
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    deltaCommitsApi = new DeltaCommitsApi(TestUtils.createApiClient(serverConfig));
    tableInfo =
        createTestingTable(
            TestUtils.TABLE_NAME, TableType.MANAGED, Optional.empty(), tableOperations);
  }

  private DeltaMetadata deltaMetadataWithTableId(String tableId) {
    Map<String, String> propertiesWithTableId = Map.of(TableProperties.UC_TABLE_ID, tableId);
    return new DeltaMetadata()
        .properties(new DeltaCommitMetadataProperties().properties(propertiesWithTableId));
  }

  private DeltaCommit createCommitObject(String tableId, Long version, String tableUri) {
    String fileName = version == null ? "file_null" : "file" + version;
    long timestamp = version == null ? 1700000000L : 1700000000L + version;
    return new DeltaCommit()
        .tableId(tableId)
        .tableUri(tableUri)
        .commitInfo(
            new DeltaCommitInfo()
                .version(version)
                .fileName(fileName)
                .fileSize(100L)
                .timestamp(timestamp)
                .fileModificationTimestamp(timestamp))
        .metadata(deltaMetadataWithTableId(tableId));
  }

  private DeltaCommit createBackfillOnlyCommitObject(long latestBackfilledVersion) {
    return new DeltaCommit()
        .tableId(tableInfo.getTableId())
        .tableUri(tableInfo.getStorageLocation())
        .latestBackfilledVersion(latestBackfilledVersion);
  }

  /**
   * Servers before retention deleted backfilled rows and flagged only the newest one, when it was
   * itself backfilled. That layout must read correctly as is, or every already-backfilled version
   * would look unbackfilled again and immediately exhaust the per-table commit limit.
   */
  @Test
  public void testLegacyCommitLayoutNeedsNoMigration() throws Exception {
    UUID tableId = UUID.fromString(tableInfo.getTableId());
    String loc = tableInfo.getStorageLocation();

    // Partially backfilled: rows [v2, v3] with nothing flagged, so the backfilled version is the
    // oldest remaining version minus one.
    for (long v = 1; v <= 3; v++) {
      deltaCommitsApi.commit(createCommitObject(tableInfo.getTableId(), v, loc));
    }
    rewriteAsLegacyTable(tableId, Optional.of(1L));
    DeltaCommit commit2 = createCommitObject(tableInfo.getTableId(), 2L, loc);
    DeltaCommit commit3 = createCommitObject(tableInfo.getTableId(), 3L, loc);
    verifyDeltaGetCommitsResponse(
        getAllCommits(tableInfo.getTableId(), loc, 0L, Optional.empty()),
        /* expectedLatestTableVersion= */ 3,
        /* expectedCommits= */ commit3,
        commit2);

    // v1 stays out of the live window: a backfill verification that reached back to v1 would fail,
    // since only v2 is published here.
    writePublishedCommitFiles(2L, 2L);
    DeltaCommit commit4 =
        createCommitObject(tableInfo.getTableId(), 4L, loc).latestBackfilledVersion(2L);
    deltaCommitsApi.commit(commit4);
    verifyDeltaCommits(
        /* expectedLatestTableVersion= */ 4, /* expectedCommits= */ commit4, commit3);
    assertEquals(List.of(2L), backfilledVersions(tableId));

    // Fully backfilled: the old layout left a single flagged row, which names the backfilled
    // version outright.
    writePublishedCommitFiles(3L, 4L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(4L));
    rewriteAsLegacyTable(tableId, Optional.of(4L));
    verifyDeltaGetCommitsResponse(
        getAllCommits(tableInfo.getTableId(), loc, 0L, Optional.empty()),
        /* expectedLatestTableVersion= */ 4);

    DeltaCommit commit5 = createCommitObject(tableInfo.getTableId(), 5L, loc);
    deltaCommitsApi.commit(commit5);
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 5, /* expectedCommits= */ commit5);
    assertEquals(List.of(4L), backfilledVersions(tableId));
  }

  private List<DeltaCommitDAO> getCommitDAOs(UUID tableId) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      String sql =
          "SELECT * FROM uc_delta_commits WHERE table_id = :tableId ORDER BY commit_version DESC";
      Query<DeltaCommitDAO> query = session.createNativeQuery(sql, DeltaCommitDAO.class);
      query.setParameter("tableId", tableId);
      return query.getResultList();
    }
  }

  private DeltaGetCommitsResponse getAllCommits(
      String tableId, String tableUri, Long startVersion, Optional<Long> endVersion)
      throws ApiException {
    return deltaCommitsApi.getCommits(
        new DeltaGetCommits()
            .tableId(tableId)
            .tableUri(tableUri)
            .startVersion(startVersion)
            .endVersion(endVersion.orElse(null)));
  }

  /**
   * Get all the commits of a table and verify that the response has the latest version as {@code
   * expectedLatestTableVersion} and it contains all the {@code expectedCommits} in the exact order.
   *
   * @param expectedLatestTableVersion the expected latestTableVersion in {@code response}
   * @param expectedCommits Can be either a list of {@code DeltaCommit}, or a list of Integer/Long
   *     representing the version numbers, or empty if it's not expected to return any commits.
   */
  private void verifyDeltaCommits(long expectedLatestTableVersion, Object... expectedCommits)
      throws ApiException {
    DeltaGetCommitsResponse response =
        getAllCommits(tableInfo.getTableId(), tableInfo.getStorageLocation(), 0L, Optional.empty());
    verifyDeltaGetCommitsResponse(response, expectedLatestTableVersion, expectedCommits);
  }

  /**
   * Verify that the {@code response} has the latest version as {@code expectedLatestTableVersion}
   * and it contains all the {@code expectedCommits} in the exact order.
   *
   * @param response returned from {@code DeltaGetCommits} rpc
   * @param expectedLatestTableVersion the expected latestTableVersion in {@code response}
   * @param expectedCommits Can be either a list of {@code DeltaCommit}, or a list of Integer/Long
   *     representing the version numbers, or empty if it's not expected to return any commits.
   */
  private void verifyDeltaGetCommitsResponse(
      DeltaGetCommitsResponse response,
      long expectedLatestTableVersion,
      Object... expectedCommits) {
    assertEquals(expectedLatestTableVersion, response.getLatestTableVersion());
    assertEquals(expectedCommits.length, response.getCommits().size());
    for (int i = 0; i < expectedCommits.length; i++) {
      Object expectedCommit = expectedCommits[i];
      if (expectedCommit instanceof DeltaCommit c) {
        assertThat(response.getCommits().get(i)).isEqualTo(c.getCommitInfo());
      } else if (expectedCommit instanceof Long v) {
        assertThat(response.getCommits().get(i).getVersion()).isEqualTo(v);
      } else if (expectedCommit instanceof Integer v) {
        assertThat(response.getCommits().get(i).getVersion()).isEqualTo(v.longValue());
      } else {
        throw new RuntimeException("Unexpected commit type: " + expectedCommit.getClass());
      }
    }
  }

  /**
   * Helper function to verify TableInfoDAO fields by opening a session, fetching the DAO, and
   * executing custom assertions on it.
   *
   * @param assertions Consumer function that performs assertions on the TableInfoDAO
   */
  private void verifyTableInfoDAO(Consumer<TableInfoDAO> assertions) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      TableInfoDAO tableInfoDAO =
          session.get(TableInfoDAO.class, UUID.fromString(tableInfo.getTableId()));
      assertNotNull(tableInfoDAO);
      assertions.accept(tableInfoDAO);
    }
  }

  /**
   * Helper function to verify the uniform iceberg fields on a TableInfoDAO. Handles timestamp
   * truncation to milliseconds since DB only stores millisecond precision.
   *
   * @param dao The TableInfoDAO to verify
   * @param expectedIcebergMetadataLocation Expected value for icebergMetadataLocation
   * @param expectedConvertedDeltaVersion Expected value for uniformIcebergConvertedDeltaVersion
   * @param expectedConvertedDeltaTimestamp Expected value for uniformIcebergConvertedDeltaTimestamp
   *     (ISO-8601 format)
   */
  private void verifyUniformFields(
      TableInfoDAO dao,
      String expectedIcebergMetadataLocation,
      Long expectedConvertedDeltaVersion,
      String expectedConvertedDeltaTimestamp) {
    assertEquals(expectedIcebergMetadataLocation, dao.getIcebergMetadataLocation());
    assertEquals(expectedConvertedDeltaVersion, dao.getUniformIcebergConvertedDeltaVersion());
    // Truncate expected timestamp to milliseconds since DB only stores millisecond precision
    assertEquals(
        Instant.parse(expectedConvertedDeltaTimestamp).truncatedTo(ChronoUnit.MILLIS).toString(),
        dao.getUniformIcebergConvertedDeltaTimestamp() != null
            ? dao.getUniformIcebergConvertedDeltaTimestamp().toInstant().toString()
            : null);
  }

  private DeltaCommitMetadataProperties constructProperties(
      String tableId, Boolean isUniFormEnabled) {
    return constructProperties(tableId, isUniFormEnabled, new HashMap<>());
  }

  private DeltaCommitMetadataProperties constructProperties(
      String tableId, Boolean isUniFormEnabled, Map<String, String> additionalProperties) {
    Map<String, String> properties = new HashMap<>(Map.of(TableProperties.UC_TABLE_ID, tableId));
    properties.putAll(additionalProperties);
    if (isUniFormEnabled) {
      properties.put(
          DeltaConsts.TableProperties.UNIVERSAL_FORMAT_ENABLED_FORMATS,
          DeltaConsts.UNIVERSAL_FORMAT_ICEBERG);
    }
    return new DeltaCommitMetadataProperties().properties(properties);
  }

  @Test
  public void testBasicCoordinatedCommitsCRUD() throws ApiException, IOException {
    // Get commits on a table with no commits
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 0);

    DeltaCommit commit1 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation());
    deltaCommitsApi.commit(commit1);

    // UUID-based idempotency: replaying the identical commit (same version + same file name) is a
    // no-op success, not a conflict, so a client that lost the response is not misled into
    // rebasing and duplicating the commit. The table state is unchanged.
    deltaCommitsApi.commit(commit1);
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 1, /* expectedCommits= */ commit1);

    // Committing the same version with a DIFFERENT filename means another writer won it: conflict.
    DeltaCommit commit1_other_filename =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation());
    commit1_other_filename.getCommitInfo().setFileName("some_other_filename_" + UUID.randomUUID());
    assertApiException(
        () -> deltaCommitsApi.commit(commit1_other_filename),
        ErrorCode.COMMIT_VERSION_CONFLICT,
        "Commit version already accepted.");

    DeltaCommit commit3 =
        createCommitObject(tableInfo.getTableId(), 3L, tableInfo.getStorageLocation());

    // Must commit N+1 on top of N. Committing 3 on top of 1 would fail.
    assertApiException(
        () -> deltaCommitsApi.commit(commit3),
        ErrorCode.INVALID_ARGUMENT,
        "Commit version must be the next version after the latest commit");

    // Commit without metadata is fine
    DeltaCommit commit2 =
        createCommitObject(tableInfo.getTableId(), 2L, tableInfo.getStorageLocation())
            .metadata(null);
    deltaCommitsApi.commit(commit2);
    // Then we can commit 3
    deltaCommitsApi.commit(commit3);

    // Replay the old version 1 again (still unbackfilled, so still tracked): identical file name
    // -> idempotent no-op success even though it is no longer the latest version.
    deltaCommitsApi.commit(commit1);
    // Replay old version 1 with a different file name -> genuine conflict.
    assertApiException(
        () -> deltaCommitsApi.commit(commit1_other_filename),
        ErrorCode.COMMIT_VERSION_CONFLICT,
        "Commit version already accepted.");

    // Get commits with wrong table id
    assertApiException(
        () -> getAllCommits(ZERO_UUID, tableInfo.getStorageLocation(), 0L, Optional.empty()),
        ErrorCode.TABLE_NOT_FOUND,
        "Table not found");

    // Try to get the commits with different start and end version range
    DeltaGetCommitsResponse response =
        getAllCommits(tableInfo.getTableId(), tableInfo.getStorageLocation(), 0L, Optional.empty());
    verifyDeltaGetCommitsResponse(
        response,
        /* expectedLatestTableVersion= */ 3,
        /* expectedCommits= */ commit3,
        commit2,
        commit1);

    response =
        getAllCommits(tableInfo.getTableId(), tableInfo.getStorageLocation(), 2L, Optional.empty());
    verifyDeltaGetCommitsResponse(
        response, /* expectedLatestTableVersion= */ 3, /* expectedCommits= */ commit3, commit2);

    response =
        getAllCommits(tableInfo.getTableId(), tableInfo.getStorageLocation(), 2L, Optional.of(2L));
    verifyDeltaGetCommitsResponse(
        response, /* expectedLatestTableVersion= */ 3, /* expectedCommits= */ commit2);

    // Add a new commit (version 4) and backfill up to version 1 in the same request
    writePublishedCommitFiles(1L, 1L);
    DeltaCommit commit4 =
        createCommitObject(tableInfo.getTableId(), 4L, tableInfo.getStorageLocation())
            .latestBackfilledVersion(1L);
    deltaCommitsApi.commit(commit4);
    // Verify we now have 3 commits (versions 2, 3, 4)
    verifyDeltaCommits(
        /* expectedLatestTableVersion= */ 4, /* expectedCommits= */ commit4, commit3, commit2);

    // It's OK to backfill again and nothing changes
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(1L));
    verifyDeltaCommits(
        /* expectedLatestTableVersion= */ 4, /* expectedCommits= */ commit4, commit3, commit2);

    writePublishedCommitFiles(2L, 4L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(4L));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 4);
    assertEquals(
        List.of(4L, 3L, 2L, 1L), backfilledVersions(UUID.fromString(tableInfo.getTableId())));

    // Backfill no longer removes rows, so a retry at a backfilled version is still answered from
    // the file name recorded for it. No staged or published file is read, which is what keeps a
    // retrying writer from stalling: backfill is exactly what removes its staged file.
    deltaCommitsApi.commit(commit4);
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 4);
    deltaCommitsApi.commit(commit2);
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 4);

    DeltaCommit commit2OtherWriter =
        createCommitObject(tableInfo.getTableId(), 2L, tableInfo.getStorageLocation());
    commit2OtherWriter.getCommitInfo().setFileName("other_writer_" + UUID.randomUUID());
    assertApiException(
        () -> deltaCommitsApi.commit(commit2OtherWriter),
        ErrorCode.COMMIT_VERSION_CONFLICT,
        "Commit version already accepted.");

    // A version whose row has aged out of the retention window (or predates retention) has no
    // recorded file name left, so it falls back to comparing the staged file against the published
    // _delta_log/<v>.json.
    String loc = tableInfo.getStorageLocation();
    UUID tableId = UUID.fromString(tableInfo.getTableId());
    deleteCommitRowsThrough(tableId, 2L);
    // Byte-identical staged file -> replay recognized by content: idempotent no-op.
    byte[] v2Content = "delta-commit-v2\n".getBytes(StandardCharsets.UTF_8);
    writeTableFile(loc, "_delta_log/00000000000000000002.json", v2Content);
    writeTableFile(loc, "_delta_log/_staged_commits/file2", v2Content);
    deltaCommitsApi.commit(commit2);
    // The table has no UniForm, but a uniform block does not stop the replay.
    deltaCommitsApi.commit(commitKeepingProperties(2L).uniform(uniformAt(2L)));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 4);

    // A staged file that differs from the published commit means another writer won v2: 409.
    byte[] otherContent = "different\n".getBytes(StandardCharsets.UTF_8);
    writeTableFile(loc, "_delta_log/_staged_commits/file2", otherContent);
    assertApiException(
        () -> deltaCommitsApi.commit(commit2),
        ErrorCode.COMMIT_VERSION_CONFLICT,
        "Commit version already accepted.");

    // v3's row is gone too, and its staged file was cleaned up after backfill, so the content
    // check cannot read one side. The outcome is undetermined and surfaces as a retriable 500
    // rather than a false conflict.
    deleteCommitRowsThrough(tableId, 3L);
    assertApiException(
        () -> deltaCommitsApi.commit(commit3), ErrorCode.COMMIT_STATE_UNKNOWN, "retry");

    // Commit one more version before deleting the table
    DeltaCommit commit5 =
        createCommitObject(tableInfo.getTableId(), 5L, tableInfo.getStorageLocation());
    deltaCommitsApi.commit(commit5);
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 5, /* expectedCommits= */ commit5);

    // Verify commits are cleaned up upon table deletion
    tableOperations.deleteTable(TestUtils.TABLE_FULL_NAME);
    // Verify the uc_delta_commits table is cleaned up. This has to be done by checking the DAOs
    // because the getCommit api call would fail with NOT_FOUND once the table is gone.
    assertApiException(
        () ->
            getAllCommits(
                tableInfo.getTableId(), tableInfo.getStorageLocation(), 0L, Optional.empty()),
        ErrorCode.TABLE_NOT_FOUND,
        "Table not found");
    List<DeltaCommitDAO> commitDAOs = getCommitDAOs(UUID.fromString(tableInfo.getTableId()));
    assertThat(commitDAOs.size()).isEqualTo(0);
  }

  @Test
  public void testCommitReplayIsWholeRequestNoOp() throws ApiException {
    // Commit v1 and v2 (commit-only, no backfill): DB tracks [v1, v2].
    DeltaCommit commit1 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation());
    DeltaCommit commit2 =
        createCommitObject(tableInfo.getTableId(), 2L, tableInfo.getStorageLocation());
    deltaCommitsApi.commit(commit1);
    deltaCommitsApi.commit(commit2);
    assertThat(getCommitDAOs(UUID.fromString(tableInfo.getTableId())).size()).isEqualTo(2);

    // Replay v2 (identical file name -> recognized replay) but now ALSO folding in a backfill of
    // v1. A commit replay is a whole-request no-op success: the request already landed once, so the
    // extra backfill is NOT applied. Both v1 and v2 remain. (To report backfill after a lost
    // response, the client sends a standalone set-latest-backfilled-version.)
    deltaCommitsApi.commit(commit2.latestBackfilledVersion(1L));
    List<DeltaCommitDAO> remaining = getCommitDAOs(UUID.fromString(tableInfo.getTableId()));
    assertThat(remaining.size()).isEqualTo(2);
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 2, /* expectedCommits= */ 2L, 1L);
  }

  /**
   * Write dummy published {@code _delta_log/<version>.json} files for each version in [{@code
   * from}, {@code to}].
   */
  private void writePublishedCommitFiles(long from, long to) throws IOException {
    String loc = tableInfo.getStorageLocation();
    for (long v = from; v <= to; v++) {
      writeTableFile(
          loc,
          String.format("_delta_log/%020d.json", v),
          ("delta-commit-v" + v + "\n").getBytes(StandardCharsets.UTF_8));
    }
  }

  /** Write {@code content} to {@code relativePath} under the table's (file://) storage location. */
  private void writeTableFile(String storageLocation, String relativePath, byte[] content)
      throws IOException {
    Path path = Path.of(URI.create(storageLocation + "/" + relativePath));
    Files.createDirectories(path.getParent());
    Files.write(path, content);
  }

  /**
   * Rewrites the table's commit rows into the shape a server before retention left: backfilled rows
   * deleted rather than flagged, and the newest backfilled one flagged if it is still the table's
   * last commit.
   *
   * @param backfilledThrough the version the old layout had backfilled through, or empty for a
   *     table that had never backfilled
   */
  private void rewriteAsLegacyTable(UUID tableId, Optional<Long> backfilledThrough) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      session.beginTransaction();
      session
          .createMutationQuery(
              "UPDATE DeltaCommitDAO SET isBackfilled = false WHERE tableId = :tableId")
          .setParameter("tableId", tableId)
          .executeUpdate();
      backfilledThrough.ifPresent(
          through -> {
            Long last =
                session
                    .createQuery(
                        "SELECT MAX(commitVersion) FROM DeltaCommitDAO WHERE tableId = :tableId",
                        Long.class)
                    .setParameter("tableId", tableId)
                    .uniqueResult();
            // The old layout kept the last commit even when backfilled, flagged, so the table
            // always had a record of its current version.
            long deleteThrough = Math.min(through, last - 1L);
            session
                .createMutationQuery(
                    "DELETE FROM DeltaCommitDAO"
                        + " WHERE tableId = :tableId AND commitVersion <= :deleteThrough")
                .setParameter("tableId", tableId)
                .setParameter("deleteThrough", deleteThrough)
                .executeUpdate();
            if (through.equals(last)) {
              session
                  .createMutationQuery(
                      "UPDATE DeltaCommitDAO SET isBackfilled = true"
                          + " WHERE tableId = :tableId AND commitVersion = :version")
                  .setParameter("tableId", tableId)
                  .setParameter("version", through)
                  .executeUpdate();
            }
          });
      session.getTransaction().commit();
    }
  }

  /**
   * The version exactly {@code NUM_BACKFILLED_COMMITS_RETAINED} (100) behind the latest backfilled
   * one stays, and the next older version is deleted: {@code latest - 100} is inside the window, so
   * it must not be used as a {@code DELETE <=} bound.
   */
  @Test
  public void testRetentionKeepsTheVersionExactlyAtTheWindowBoundary() throws Exception {
    final long retention = 100L;
    UUID tableId = UUID.fromString(tableInfo.getTableId());
    String loc = tableInfo.getStorageLocation();

    deltaCommitsApi.commit(createCommitObject(tableInfo.getTableId(), 1L, loc));
    deleteAllCommitRows(tableId);
    insertCommitRow(tableId, 0L, /* isBackfilled= */ true);
    insertCommitRow(tableId, 1L, /* isBackfilled= */ true);
    insertCommitRow(tableId, retention - 1L, /* isBackfilled= */ true);
    insertCommitRow(tableId, retention, /* isBackfilled= */ false);

    writePublishedCommitFiles(retention, retention);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(retention));
    // latest == retention, so version 0 is exactly 100 behind and every row is still inside the
    // window.
    assertEquals(List.of(retention, retention - 1L, 1L, 0L), commitVersions(tableId));

    insertCommitRow(tableId, retention + 1L, /* isBackfilled= */ false);
    writePublishedCommitFiles(retention + 1L, retention + 1L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(retention + 1L));
    // latest == 101. Version 0 is 101 behind and is deleted. Version 1 is exactly 100 behind.
    assertEquals(List.of(retention + 1L, retention, retention - 1L, 1L), commitVersions(tableId));
  }

  /**
   * A table that already outgrew the commit limit has unflagged rows below the newest page, so the
   * page alone cannot name its backfilled version. Reading it from the page would skip verifying
   * the lower versions and leave them unflagged under the flagged block.
   */
  @Test
  public void testBackfilledVersionOfTableOverTheCommitLimit() throws Exception {
    UUID tableId = UUID.fromString(tableInfo.getTableId());
    String loc = tableInfo.getStorageLocation();
    deltaCommitsApi.commit(createCommitObject(tableInfo.getTableId(), 1L, loc));

    // Nothing flagged: the backfill starts at the table's oldest row, v1, whose file is missing.
    deleteAllCommitRows(tableId);
    for (long v = 1; v <= 25; v++) {
      insertCommitRow(tableId, v, /* isBackfilled= */ false);
    }
    writePublishedCommitFiles(2L, 25L);
    assertApiException(
        () -> deltaCommitsApi.commit(createBackfillOnlyCommitObject(25L)),
        ErrorCode.INVALID_ARGUMENT,
        "published commit file is missing");
    writePublishedCommitFiles(1L, 1L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(25L));
    assertEquals(versionsDescending(25L, 1L), backfilledVersions(tableId));

    // Flagged rows below the page: the backfill starts above the highest of them, v103, whose
    // successor's file is missing.
    deleteAllCommitRows(tableId);
    for (long v = 101; v <= 125; v++) {
      insertCommitRow(tableId, v, /* isBackfilled= */ v <= 103);
    }
    writePublishedCommitFiles(105L, 125L);
    assertApiException(
        () -> deltaCommitsApi.commit(createBackfillOnlyCommitObject(125L)),
        ErrorCode.INVALID_ARGUMENT,
        "published commit file is missing");
    writePublishedCommitFiles(104L, 104L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(125L));
    assertEquals(versionsDescending(125L, 101L), backfilledVersions(tableId));
  }

  /**
   * A table that already outgrew the commit limit has unbackfilled rows below the newest page. Both
   * get-commits and load-table must still return them, not only the newest page.
   */
  @Test
  public void testUnbackfilledCommitsOfTableOverTheCommitLimit() throws Exception {
    UUID tableId = UUID.fromString(tableInfo.getTableId());
    String loc = tableInfo.getStorageLocation();
    deltaCommitsApi.commit(createCommitObject(tableInfo.getTableId(), 1L, loc));

    // Nothing flagged: every row is unbackfilled.
    deleteAllCommitRows(tableId);
    for (long v = 1; v <= 25; v++) {
      insertCommitRow(tableId, v, /* isBackfilled= */ false);
    }
    assertEquals(versionsDescending(25L, 1L), pagedCommitVersions(loc, 25L));
    assertEquals(versionsDescending(25L, 1L), loadTableCommitVersions(25L));

    // Flagged rows below the page: every row above the highest of them is unbackfilled.
    deleteAllCommitRows(tableId);
    for (long v = 101; v <= 125; v++) {
      insertCommitRow(tableId, v, /* isBackfilled= */ v <= 103);
    }
    assertEquals(versionsDescending(125L, 104L), pagedCommitVersions(loc, 125L));
    assertEquals(versionsDescending(125L, 104L), loadTableCommitVersions(125L));

    // Within the limit, the page holds the highest flagged row and the rows above it.
    deleteAllCommitRows(tableId);
    for (long v = 1; v <= 20; v++) {
      insertCommitRow(tableId, v, /* isBackfilled= */ v <= 15);
    }
    assertEquals(versionsDescending(20L, 16L), pagedCommitVersions(loc, 20L));
    assertEquals(versionsDescending(20L, 16L), loadTableCommitVersions(20L));
  }

  /**
   * Pages through get-commits from version 0, the way a client reads the whole log, and returns the
   * versions newest first.
   */
  private List<Long> pagedCommitVersions(String loc, long expectedLatestTableVersion)
      throws ApiException {
    List<Long> versions = new ArrayList<>();
    long startVersion = 0L;
    while (true) {
      DeltaGetCommitsResponse response =
          getAllCommits(tableInfo.getTableId(), loc, startVersion, Optional.empty());
      assertEquals(expectedLatestTableVersion, response.getLatestTableVersion());
      if (response.getCommits().isEmpty()) {
        break;
      }
      List<Long> page = response.getCommits().stream().map(DeltaCommitInfo::getVersion).toList();
      versions.addAll(0, page);
      startVersion = page.get(0) + 1;
    }
    return versions;
  }

  private List<Long> loadTableCommitVersions(long expectedLatestTableVersion) throws ApiException {
    DeltaLoadTableResponse response =
        new DeltaTablesApi(TestUtils.createApiClient(serverConfig))
            .loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
    assertEquals(expectedLatestTableVersion, response.getLatestTableVersion());
    return response.getCommits().stream()
        .map(io.unitycatalog.client.delta.model.DeltaCommit::getVersion)
        .toList();
  }

  /**
   * A backfill spanning more than the retention window flags rows that the same backfill then
   * prunes. On a table over the commit limit the backfill is the only way to recover, so it must
   * not fail on the rows it deletes.
   */
  @Test
  public void testBackfillPastTheRetentionWindow() throws Exception {
    UUID tableId = UUID.fromString(tableInfo.getTableId());
    String loc = tableInfo.getStorageLocation();
    deltaCommitsApi.commit(createCommitObject(tableInfo.getTableId(), 1L, loc));

    deleteAllCommitRows(tableId);
    for (long v = 1; v <= 150; v++) {
      insertCommitRow(tableId, v, /* isBackfilled= */ false);
    }
    writePublishedCommitFiles(1L, 150L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(150L));
    // Versions 1 to 49 fall more than 100 behind and are pruned; 50 to 150 stay, all flagged.
    assertEquals(versionsDescending(150L, 50L), commitVersions(tableId));
    assertEquals(versionsDescending(150L, 50L), backfilledVersions(tableId));
  }

  private static List<Long> versionsDescending(long from, long to) {
    return LongStream.iterate(from, v -> v >= to, v -> v - 1).boxed().toList();
  }

  /**
   * Drops the commit rows at or below {@code version}, standing in for versions that have aged out
   * of the retention window or were backfilled before rows were retained at all. Retention prunes
   * from the bottom, so the flagged rows left behind stay contiguous.
   */
  private void deleteCommitRowsThrough(UUID tableId, long version) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      session.beginTransaction();
      session
          .createMutationQuery(
              "DELETE FROM DeltaCommitDAO WHERE tableId = :tableId AND commitVersion <= :version")
          .setParameter("tableId", tableId)
          .setParameter("version", version)
          .executeUpdate();
      session.getTransaction().commit();
    }
  }

  private void deleteAllCommitRows(UUID tableId) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      session.beginTransaction();
      session
          .createMutationQuery("DELETE FROM DeltaCommitDAO WHERE tableId = :tableId")
          .setParameter("tableId", tableId)
          .executeUpdate();
      session.getTransaction().commit();
    }
  }

  private void insertCommitRow(UUID tableId, long version, boolean isBackfilled) {
    Date timestamp = new Date(1700000000000L + version);
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      session.beginTransaction();
      session.persist(
          DeltaCommitDAO.builder()
              .tableId(tableId)
              .commitVersion(version)
              .commitFilename("file" + version)
              .commitFilesize(100L)
              .commitFileModificationTimestamp(timestamp)
              .commitTimestamp(timestamp)
              .isBackfilled(isBackfilled)
              .build());
      session.getTransaction().commit();
    }
  }

  private List<Long> commitVersions(UUID tableId) {
    return getCommitDAOs(tableId).stream().map(DeltaCommitDAO::getCommitVersion).toList();
  }

  private List<Long> backfilledVersions(UUID tableId) {
    return getCommitDAOs(tableId).stream()
        .filter(DeltaCommitDAO::isBackfilled)
        .map(DeltaCommitDAO::getCommitVersion)
        .toList();
  }

  private void checkCommitInvalidParameter(
      Long version, Consumer<DeltaCommit> modify, String containsErrorMessage) {
    DeltaCommit commit =
        createCommitObject(tableInfo.getTableId(), version, tableInfo.getStorageLocation());
    modify.accept(commit);
    assertApiException(
        () -> deltaCommitsApi.commit(commit), ErrorCode.INVALID_ARGUMENT, containsErrorMessage);
  }

  private void checkGetCommitInvalidParameter(
      Long startVersion, Optional<Long> endVersion, String containsErrorMessage) {
    assertApiException(
        () ->
            getAllCommits(
                tableInfo.getTableId(), tableInfo.getStorageLocation(), startVersion, endVersion),
        ErrorCode.INVALID_ARGUMENT,
        containsErrorMessage);
  }

  /**
   * A schema without columns must not delete the columns, whether or not another metadata field is
   * set. The requests are raw JSON to cover missing, null, and empty {@code columns} on the wire.
   */
  private void checkCommitSchemaWithoutColumns() throws Exception {
    TableInfo before = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertThat(before.getColumns().isEmpty()).as("the table has no columns to lose").isFalse();
    ObjectMapper mapper = JsonUtils.getInstance();
    List<String> metadataWithoutColumns =
        List.of(
            "{\"description\":\"new comment\",\"schema\":{}}",
            "{\"description\":\"new comment\",\"schema\":{\"columns\":null}}",
            "{\"description\":\"new comment\",\"schema\":{\"columns\":[]}}",
            "{\"schema\":{\"columns\":[]}}",
            "{\"properties\":{\"properties\":{\"%s\":\"%s\"}},\"schema\":{\"columns\":[]}}"
                .formatted(TableProperties.UC_TABLE_ID, tableInfo.getTableId()));
    for (String metadata : metadataWithoutColumns) {
      ObjectNode commit =
          mapper.valueToTree(
              createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation()));
      commit.set("metadata", mapper.readTree(metadata));

      HttpResponse<String> response =
          TestUtils.sendRawJsonPost(
              serverConfig,
              "/api/2.1/unity-catalog/delta/preview/commits",
              commit.toString(),
              "application/json");

      assertAll(
          metadata,
          () ->
              assertHttpApiException(
                  response,
                  ErrorCode.INVALID_ARGUMENT,
                  "metadata.schema must contain at least one column"),
          () -> assertEquals(before, tableOperations.getTable(TestUtils.TABLE_FULL_NAME)),
          () -> verifyDeltaCommits(/* expectedLatestTableVersion= */ 0));
    }
  }

  /**
   * Once version 1 is accepted, resending it with a description and an empty schema still resolves
   * as a replay or conflict, while a new version 2 with an empty schema is rejected.
   */
  private void checkEmptySchemaReplayAndRejectAfterCommit(DeltaCommit commit1) throws Exception {
    TableInfo afterCommit1 = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    String tableId = tableInfo.getTableId();
    String loc = tableInfo.getStorageLocation();
    DeltaCommit replay =
        createCommitObject(tableId, 1L, loc)
            .metadata(
                new DeltaMetadata()
                    .description("replayed")
                    .schema(new ColumnInfos().columns(List.of())));
    deltaCommitsApi.commit(replay);
    assertEquals(afterCommit1, tableOperations.getTable(TestUtils.TABLE_FULL_NAME));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 1, /* expectedCommits= */ commit1);

    // Raw JSON covers missing and null columns on the wire; a default ColumnInfos sends [].
    ObjectMapper mapper = JsonUtils.getInstance();
    for (String metadata :
        List.of(
            "{\"description\":\"replayed\",\"schema\":{}}",
            "{\"description\":\"replayed\",\"schema\":{\"columns\":null}}")) {
      ObjectNode rawReplay = mapper.valueToTree(createCommitObject(tableId, 1L, loc));
      rawReplay.set("metadata", mapper.readTree(metadata));
      HttpResponse<String> replayResponse =
          TestUtils.sendRawJsonPost(
              serverConfig,
              "/api/2.1/unity-catalog/delta/preview/commits",
              rawReplay.toString(),
              "application/json");
      assertEquals(200, replayResponse.statusCode());
      assertEquals(afterCommit1, tableOperations.getTable(TestUtils.TABLE_FULL_NAME));
      verifyDeltaCommits(/* expectedLatestTableVersion= */ 1, /* expectedCommits= */ commit1);
    }

    DeltaCommit conflict =
        createCommitObject(tableId, 1L, loc)
            .metadata(
                new DeltaMetadata()
                    .description("conflict")
                    .schema(new ColumnInfos().columns(List.of())));
    conflict.getCommitInfo().setFileName("file1_other");
    assertApiException(
        () -> deltaCommitsApi.commit(conflict),
        ErrorCode.COMMIT_VERSION_CONFLICT,
        "Commit version already accepted");
    assertEquals(afterCommit1, tableOperations.getTable(TestUtils.TABLE_FULL_NAME));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 1, /* expectedCommits= */ commit1);

    DeltaCommit next =
        createCommitObject(tableId, 2L, loc)
            .metadata(
                new DeltaMetadata()
                    .description("new")
                    .schema(new ColumnInfos().columns(List.of())));
    assertApiException(
        () -> deltaCommitsApi.commit(next),
        ErrorCode.INVALID_ARGUMENT,
        "metadata.schema must contain at least one column");
    assertEquals(afterCommit1, tableOperations.getTable(TestUtils.TABLE_FULL_NAME));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 1, /* expectedCommits= */ commit1);
  }

  /**
   * The first catalog commit of a managed table must be version 1, also for a table without a
   * staging table row, such as the sample database's.
   */
  @Test
  public void testFirstCommitVersion() throws ApiException {
    UUID tableId = UUID.fromString(tableInfo.getTableId());
    String loc = tableInfo.getStorageLocation();
    checkCommitInvalidParameter(
        2L,
        c -> {},
        "Commit version must be the next version after the latest commit 0, but got 2");
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 0);
    DeltaCommit commit1 = createCommitObject(tableInfo.getTableId(), 1L, loc);
    deltaCommitsApi.commit(commit1);
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 1, /* expectedCommits= */ commit1);

    deleteAllCommitRows(tableId);
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      session.beginTransaction();
      session
          .createMutationQuery("DELETE FROM StagingTableDAO WHERE id = :tableId")
          .setParameter("tableId", tableId)
          .executeUpdate();
      session.getTransaction().commit();
    }
    checkCommitInvalidParameter(
        5L,
        c -> {},
        "Commit version must be the next version after the latest commit 0, but got 5");
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 0);
    deltaCommitsApi.commit(commit1);
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 1, /* expectedCommits= */ commit1);
  }

  @Test
  public void testInvalidParameters() throws Exception {
    checkCommitInvalidParameter(1L, c -> c.setTableId(null), "table_id");
    checkCommitInvalidParameter(1L, c -> c.setTableId(""), "table_id");
    // With a valid table ID but table doesn't exist
    DeltaCommit commitWithWrongId =
        createCommitObject(ZERO_UUID, 1L, tableInfo.getStorageLocation());
    assertApiException(
        () -> deltaCommitsApi.commit(commitWithWrongId),
        ErrorCode.TABLE_NOT_FOUND,
        "Table not found");

    checkCommitInvalidParameter(1L, c -> c.setTableUri(null), "table_uri");
    checkCommitInvalidParameter(1L, c -> c.setTableUri(""), "table_uri");
    checkCommitInvalidParameter(-1L, c -> {}, "version");
    checkCommitInvalidParameter(null, c -> {}, "version");
    checkCommitInvalidParameter(0L, c -> {}, "version");
    checkCommitInvalidParameter(
        1L,
        c -> c.commitInfo(null).latestBackfilledVersion(null),
        "Either commit_info or latest_backfilled_version must be defined");
    checkCommitInvalidParameter(1L, c -> c.getCommitInfo().setFileName(null), "file_name");
    checkCommitInvalidParameter(1L, c -> c.getCommitInfo().setFileName(""), "file_name");
    checkCommitInvalidParameter(1L, c -> c.getCommitInfo().setFileSize(null), "file_size");
    checkCommitInvalidParameter(1L, c -> c.getCommitInfo().setFileSize(-100L), "file_size");
    checkCommitInvalidParameter(1L, c -> c.getCommitInfo().setFileSize(0L), "file_size");
    checkCommitInvalidParameter(1L, c -> c.getCommitInfo().setTimestamp(null), "timestamp");
    checkCommitInvalidParameter(1L, c -> c.getCommitInfo().setTimestamp(-1L), "timestamp");
    checkCommitInvalidParameter(1L, c -> c.getCommitInfo().setTimestamp(0L), "timestamp");
    checkCommitInvalidParameter(
        1L,
        c -> c.getCommitInfo().setFileModificationTimestamp(null),
        "file_modification_timestamp");
    checkCommitInvalidParameter(
        1L, c -> c.getCommitInfo().setFileModificationTimestamp(0L), "file_modification_timestamp");
    checkCommitInvalidParameter(
        1L,
        c -> c.getCommitInfo().setFileModificationTimestamp(-1L),
        "file_modification_timestamp");

    // Commit with properties but without io.unitycatalog.tableId
    checkCommitInvalidParameter(
        1L,
        c ->
            c.getMetadata()
                .setProperties(
                    new DeltaCommitMetadataProperties()
                        .properties(Map.of("randomProperty", "randomValue"))),
        "does not contain io.unitycatalog.tableId");

    // Commit with metadata but without io.unitycatalog.tableId in properties
    Map<String, String> properties1 = Map.of("customProperty", "customValue");
    DeltaMetadata metadata1 =
        new DeltaMetadata().properties(new DeltaCommitMetadataProperties().properties(properties1));
    checkCommitInvalidParameter(1L, c -> c.setMetadata(metadata1), TableProperties.UC_TABLE_ID);
    // Commit with metadata but with wrong io.unitycatalog.tableId
    checkCommitInvalidParameter(
        1L,
        c -> c.setMetadata(deltaMetadataWithTableId(ZERO_UUID)),
        "does not match the properties io.unitycatalog.tableId");
    checkCommitSchemaWithoutColumns();

    // Commit version 1 successfully
    DeltaCommit commit1 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation());
    deltaCommitsApi.commit(commit1);
    checkEmptySchemaReplayAndRejectAfterCommit(commit1);

    // Try to commit version 3 when version 2 hasn't been committed yet
    checkCommitInvalidParameter(
        3L,
        c -> {},
        "Commit version must be the next version after the latest commit 1, but got 3");

    checkCommitInvalidParameter(2L, c -> c.setTableUri(""), "table_uri");
    checkCommitInvalidParameter(
        2L,
        c -> c.setTableUri("s3://wrong-bucket/wrong-path"),
        "Table URI in commit s3://wrong-bucket/wrong-path does not match the table path");
    // The table checks run before a taken version is settled, so version 1 gets the same answer.
    checkCommitInvalidParameter(
        1L,
        c -> c.setTableUri("s3://wrong-bucket/wrong-path"),
        "Table URI in commit s3://wrong-bucket/wrong-path does not match the table path");

    // Commit version 2 successfully even when the table URI isn't perfect standard
    DeltaCommit commit2 =
        createCommitObject(tableInfo.getTableId(), 2L, tableInfo.getStorageLocation());
    assertThat(commit2.getTableUri()).contains("file:///");
    commit2.setTableUri(commit2.getTableUri().replace("file:///", "file:/"));
    deltaCommitsApi.commit(commit2);

    // Commit to external table is not supported
    String tablePath = "/tmp/" + UUID.randomUUID();
    TableInfo tableInfoExternal =
        createTestingTable(
            TestUtils.TABLE_NAME + "_external",
            TableType.EXTERNAL,
            Optional.of(tablePath),
            tableOperations);
    checkCommitInvalidParameter(
        1L,
        c ->
            c.tableId(tableInfoExternal.getTableId())
                .metadata(deltaMetadataWithTableId(tableInfoExternal.getTableId())),
        "Only managed tables are supported for Delta commits");

    // Commit to non-Delta table is not supported either. But we can not create a managed table
    // with non-Delta format at all.

    checkGetCommitInvalidParameter(null, Optional.empty(), "start_version");
    checkGetCommitInvalidParameter(-1L, Optional.empty(), "start_version");
    checkGetCommitInvalidParameter(
        5L, Optional.of(3L), "end_version must be >=start_version if set");
    assertApiException(
        () -> getAllCommits(null, tableInfo.getStorageLocation(), 0L, Optional.empty()),
        ErrorCode.INVALID_ARGUMENT,
        "table_id");
  }

  @Test
  public void testBackfillCommitAtDifferentVersions() throws ApiException, IOException {
    // Backfill when there's no commit
    assertApiException(
        () -> deltaCommitsApi.commit(createBackfillOnlyCommitObject(1L)),
        ErrorCode.INVALID_ARGUMENT,
        "Backfill request requires a prior commit");

    // Create 5 commits
    for (long i = 1; i <= 5; i++) {
      DeltaCommit commit =
          createCommitObject(tableInfo.getTableId(), i, tableInfo.getStorageLocation());
      deltaCommitsApi.commit(commit);
    }

    // Verify all 5 commits exist
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 5, /* expectedCommits= */ 5, 4, 3, 2, 1);

    // Backfill with metadata should fail
    DeltaCommit backfillCommit2WithMetadata =
        createBackfillOnlyCommitObject(2L)
            .metadata(deltaMetadataWithTableId(tableInfo.getTableId()));
    assertApiException(
        () -> deltaCommitsApi.commit(backfillCommit2WithMetadata),
        ErrorCode.INVALID_ARGUMENT,
        "metadata shouldn't be set for backfill only commit");

    // Backfill up to version 2 (should keep versions 3, 4, 5)
    writePublishedCommitFiles(1L, 2L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(2L));

    // Verify versions 3, 4, 5 are present
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 5, /* expectedCommits= */ 5, 4, 3);

    // Try to backfill beyond the latest version
    assertApiException(
        () -> deltaCommitsApi.commit(createBackfillOnlyCommitObject(9L)),
        ErrorCode.INVALID_ARGUMENT,
        "Should not backfill version 9 while the last version committed is 5");

    // Try to backfill beyond the latest version while commiting new version
    DeltaCommit commit6WithBackfill =
        createCommitObject(tableInfo.getTableId(), 6L, tableInfo.getStorageLocation())
            .latestBackfilledVersion(9L);
    assertApiException(
        () -> deltaCommitsApi.commit(commit6WithBackfill),
        ErrorCode.INVALID_ARGUMENT,
        "Latest backfilled version 9 cannot be greater than the last commit version = 5");
    commit6WithBackfill.setLatestBackfilledVersion(6L);
    assertApiException(
        () -> deltaCommitsApi.commit(commit6WithBackfill),
        ErrorCode.INVALID_ARGUMENT,
        "Latest backfilled version 6 cannot be greater than the last commit version = 5");

    // Backfill up to version 4 (should keep only version 5)
    writePublishedCommitFiles(3L, 4L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(4L));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 5, /* expectedCommits= */ 5);

    // Backfill up to version 5 (the latest)
    writePublishedCommitFiles(5L, 5L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(5L));
    // The commit should be marked as backfilled, so no commits should be returned
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 5);

    // Commit v6. Now we have [v5(backfilled), v6] in DB. Get commits only returns v6.
    DeltaCommit commit6 =
        createCommitObject(tableInfo.getTableId(), 6L, tableInfo.getStorageLocation());
    deltaCommitsApi.commit(commit6);
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 6, /* expectedCommits= */ 6);

    // v5 is the retained marker for an already-backfilled version. Its published JSON may be
    // removed by later metadata cleanup; advancing the backfill to v6 must verify only newly
    // backfilled v6 rather than rechecking v5 forever.
    Files.delete(
        Path.of(
            URI.create(tableInfo.getStorageLocation() + "/_delta_log/00000000000000000005.json")));
    writePublishedCommitFiles(6L, 6L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(6L));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 6);
  }

  @Test
  public void testBackfillRejectsMissingIntermediatePublishedFile() throws Exception {
    // Commit v1, v2, v3. Publish only v1 and v3 -- leave v2's published file missing.
    for (long i = 1; i <= 3; i++) {
      deltaCommitsApi.commit(
          createCommitObject(tableInfo.getTableId(), i, tableInfo.getStorageLocation()));
    }
    writePublishedCommitFiles(1L, 1L);
    writePublishedCommitFiles(3L, 3L);

    // Backfill through v3 must refuse: purging would drop the DB row for v2 while its published
    // file is unreadable, which is the precondition for the OSS Delta COMMIT_STATE_UNKNOWN retry
    // loop. v2 sits inside the range, so checking only the upper bound would not catch it.
    assertApiException(
        () -> deltaCommitsApi.commit(createBackfillOnlyCommitObject(3L)),
        ErrorCode.INVALID_ARGUMENT,
        "published commit file is missing");

    // All three versions remain tracked.
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 3, /* expectedCommits= */ 3, 2, 1);

    // Once the gap is filled, the same backfill succeeds and purges through v3.
    writePublishedCommitFiles(2L, 2L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(3L));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 3);
  }

  @Test
  public void testCommitWithBackfillRejectsMissingIntermediatePublishedFile() throws Exception {
    // Commit v1, v2, v3. Publish only v1 and v3 -- leave v2's published file missing.
    for (long i = 1; i <= 3; i++) {
      deltaCommitsApi.commit(
          createCommitObject(tableInfo.getTableId(), i, tableInfo.getStorageLocation()));
    }
    writePublishedCommitFiles(1L, 1L);
    writePublishedCommitFiles(3L, 3L);

    // add-commit(v4) folding in a backfill through v3 is rejected as a whole: v4 is not persisted
    // and nothing is purged.
    DeltaCommit commit4 =
        createCommitObject(tableInfo.getTableId(), 4L, tableInfo.getStorageLocation())
            .latestBackfilledVersion(3L);
    assertApiException(
        () -> deltaCommitsApi.commit(commit4),
        ErrorCode.INVALID_ARGUMENT,
        "published commit file is missing");
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 3, /* expectedCommits= */ 3, 2, 1);

    // Once the gap is filled, resending the same request commits v4 and purges through v3.
    writePublishedCommitFiles(2L, 2L);
    deltaCommitsApi.commit(commit4);
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 4, /* expectedCommits= */ 4);
  }

  @Test
  public void testCommitLimit() throws ApiException, IOException {
    // MAX_NUM_COMMITS_PER_TABLE is 10, so we'll try to add 10 commits
    // First add 10 commits - should succeed
    for (long i = 1; i <= 10; i++) {
      DeltaCommit commit =
          createCommitObject(tableInfo.getTableId(), i, tableInfo.getStorageLocation());
      deltaCommitsApi.commit(commit);
    }

    // Verify we now have 10 commits (1~10)
    verifyDeltaCommits(
        /* expectedLatestTableVersion= */ 10, /* expectedCommits= */ 10, 9, 8, 7, 6, 5, 4, 3, 2, 1);

    // Then try to add the 11th commit - should fail
    DeltaCommit commit11 =
        createCommitObject(tableInfo.getTableId(), 11L, tableInfo.getStorageLocation());
    assertApiException(
        () -> deltaCommitsApi.commit(commit11),
        ErrorCode.RESOURCE_EXHAUSTED,
        "Max number of commits per table reached");

    // Backfill the first 6 commits
    writePublishedCommitFiles(1L, 6L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(6L));

    // Verify we now have 4 commits (7~10)
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 10, /* expectedCommits= */ 10, 9, 8, 7);

    // Now we should be able to add more commits
    for (long i = 11; i <= 14; i++) {
      DeltaCommit commit =
          createCommitObject(tableInfo.getTableId(), i, tableInfo.getStorageLocation());
      deltaCommitsApi.commit(commit);
    }

    // Verify we now have 8 commits (7~14)
    verifyDeltaCommits(
        /* expectedLatestTableVersion= */ 14, /* expectedCommits= */ 14, 13, 12, 11, 10, 9, 8, 7);

    // Backfill all commits again
    writePublishedCommitFiles(7L, 14L);
    deltaCommitsApi.commit(createBackfillOnlyCommitObject(14L));

    // Verify there's no unbackfilled commits
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 14);

    // Now we should be able to add another 10 commits
    for (long i = 15; i <= 24; i++) {
      DeltaCommit commit =
          createCommitObject(tableInfo.getTableId(), i, tableInfo.getStorageLocation());
      deltaCommitsApi.commit(commit);
    }
  }

  /**
   * A commit whose metadata carries a property the database cannot store is a 400. The commit is
   * not recorded and the table keeps the properties it had. The null-value case is covered on the
   * UC REST paths.
   */
  @Test
  public void testCommitRejectsUnstorableProperties() throws ApiException {
    String tableId = tableInfo.getTableId();
    DeltaCommit commit1 = createCommitObject(tableId, 1L, tableInfo.getStorageLocation());
    commit1.getMetadata().setProperties(constructProperties(tableId, false, Map.of("kept", "v")));
    deltaCommitsApi.commit(commit1);
    Map<String, String> before =
        tableOperations.getTable(TestUtils.TABLE_FULL_NAME).getProperties();
    assertThat(before.get("kept")).isEqualTo("v");

    for (TestUtils.UnstorableProperties unstorable : TestUtils.UNSTORABLE_PROPERTIES) {
      Map<String, String> properties = unstorable.properties();
      if (properties.containsValue(null)) {
        continue;
      }
      properties.put("kept", "changed");
      DeltaCommit commit2 = createCommitObject(tableId, 2L, tableInfo.getStorageLocation());
      commit2.getMetadata().setProperties(constructProperties(tableId, false, properties));
      assertApiException(
          () -> deltaCommitsApi.commit(commit2), ErrorCode.INVALID_ARGUMENT, unstorable.message());
      assertThat(tableOperations.getTable(TestUtils.TABLE_FULL_NAME).getProperties())
          .isEqualTo(before);
      assertThat(commitVersions(UUID.fromString(tableId))).isEqualTo(List.of(1L));
    }
  }

  @Test
  public void testPagination() throws ApiException {
    // Create 10 commits
    for (long i = 1; i <= 10; i++) {
      deltaCommitsApi.commit(
          createCommitObject(tableInfo.getTableId(), i, tableInfo.getStorageLocation()));
    }

    // Get commits with pagination: start_version=0, end_version=3
    DeltaGetCommitsResponse response =
        getAllCommits(tableInfo.getTableId(), tableInfo.getStorageLocation(), 0L, Optional.of(3L));
    verifyDeltaGetCommitsResponse(
        response, /* expectedLatestTableVersion= */ 10, /* expectedCommits= */ 3, 2, 1);

    // Get next page: start_version=4, end_version=7
    response =
        getAllCommits(tableInfo.getTableId(), tableInfo.getStorageLocation(), 4L, Optional.of(7L));
    verifyDeltaGetCommitsResponse(
        response, /* expectedLatestTableVersion= */ 10, /* expectedCommits= */ 7, 6, 5, 4);

    // Get last page: start_version=8, end_version=null
    response =
        getAllCommits(tableInfo.getTableId(), tableInfo.getStorageLocation(), 8L, Optional.empty());
    verifyDeltaGetCommitsResponse(
        response, /* expectedLatestTableVersion= */ 10, /* expectedCommits= */ 10, 9, 8);

    // Get commits starting from a version that doesn't exist yet
    response =
        getAllCommits(
            tableInfo.getTableId(), tableInfo.getStorageLocation(), 11L, Optional.empty());
    verifyDeltaGetCommitsResponse(response, /* expectedLatestTableVersion= */ 10);

    // Get commits with start_version = end_version
    response =
        getAllCommits(tableInfo.getTableId(), tableInfo.getStorageLocation(), 3L, Optional.of(3L));
    verifyDeltaGetCommitsResponse(
        response, /* expectedLatestTableVersion= */ 10, /* expectedCommits= */ 3);
  }

  @Test
  public void testCommitWithMetadata() throws ApiException {
    List<ColumnInfo> originalColumns =
        tableOperations.getTable(TestUtils.TABLE_FULL_NAME).getColumns();
    // Commit with metadata properties
    Map<String, String> properties1 = new HashMap<>();
    properties1.put(TableProperties.UC_TABLE_ID, tableInfo.getTableId());
    properties1.put("customProperty", "customValue");
    properties1.put("delta.feature.test", "enabled");

    DeltaCommitMetadataProperties metadataProperties =
        new DeltaCommitMetadataProperties().properties(properties1);
    DeltaMetadata metadata = new DeltaMetadata().properties(metadataProperties);

    DeltaCommit commit =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .metadata(metadata);
    deltaCommitsApi.commit(commit);

    // Retrieve the table and verify properties were updated
    TableInfo updatedTable1 = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertNotNull(updatedTable1.getProperties());
    assertEquals(
        tableInfo.getTableId(), updatedTable1.getProperties().get(TableProperties.UC_TABLE_ID));
    assertEquals("customValue", updatedTable1.getProperties().get("customProperty"));
    assertEquals("enabled", updatedTable1.getProperties().get("delta.feature.test"));
    assertEquals(originalColumns, updatedTable1.getColumns());

    // Commit again with only a description change
    commit =
        createCommitObject(tableInfo.getTableId(), 2L, tableInfo.getStorageLocation())
            .metadata(new DeltaMetadata().description("Updated table description via commit"));
    deltaCommitsApi.commit(commit);

    // Retrieve the table and verify that only description was updated.
    TableInfo updatedTable2 = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertEquals("Updated table description via commit", updatedTable2.getComment());
    assertEquals(updatedTable1.getProperties(), updatedTable2.getProperties());
    assertEquals(originalColumns, updatedTable2.getColumns());

    ColumnInfo newColumn1 =
        new ColumnInfo()
            .name("new_column_1")
            .typeName(ColumnTypeName.STRING)
            .typeText("string")
            .typeJson("{\"type\":\"string\"}")
            .position(0)
            .nullable(true);
    ColumnInfo newColumn2 =
        new ColumnInfo()
            .name("new_column_2")
            .typeName(ColumnTypeName.INT)
            .typeText("int")
            .typeJson("{\"type\":\"integer\"}")
            .position(1)
            .nullable(false);
    ColumnInfos columnInfos =
        new ColumnInfos().addColumnsItem(newColumn1).addColumnsItem(newColumn2);
    commit =
        createCommitObject(tableInfo.getTableId(), 3L, tableInfo.getStorageLocation())
            .metadata(new DeltaMetadata().schema(columnInfos));
    deltaCommitsApi.commit(commit);

    // Retrieve the table and verify schema was updated
    TableInfo updatedTable3 = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertNotNull(updatedTable3.getColumns());
    assertEquals(2, updatedTable3.getColumns().size());
    assertEquals("new_column_1", updatedTable3.getColumns().get(0).getName());
    assertEquals("new_column_2", updatedTable3.getColumns().get(1).getName());
    assertEquals(updatedTable2.getProperties(), updatedTable3.getProperties());
    assertEquals(updatedTable2.getComment(), updatedTable3.getComment());

    // Commit with all metadata fields
    Map<String, String> properties2 = new HashMap<>();
    properties2.put(TableProperties.UC_TABLE_ID, tableInfo.getTableId());
    properties2.put("customProperty", "customValueNew");
    metadataProperties = new DeltaCommitMetadataProperties().properties(properties2);
    columnInfos =
        new ColumnInfos()
            .addColumnsItem(
                new ColumnInfo()
                    .name("test_column_new")
                    .typeName(ColumnTypeName.STRING)
                    .typeText("string")
                    .typeJson("{\"type\":\"string\"}")
                    .position(0)
                    .nullable(true)
                    .comment("Test column comment new"));
    metadata =
        new DeltaMetadata()
            .properties(metadataProperties)
            .description("Complete metadata test table")
            .schema(columnInfos);
    commit =
        createCommitObject(tableInfo.getTableId(), 4L, tableInfo.getStorageLocation())
            .metadata(metadata);
    deltaCommitsApi.commit(commit);

    // Retrieve the table and verify all metadata was updated
    TableInfo updatedTable4 = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertEquals("Complete metadata test table", updatedTable4.getComment());
    assertNotNull(updatedTable4.getProperties());
    assertFalse(updatedTable4.getProperties().containsKey("delta.feature.test")); // removed
    assertEquals("customValueNew", updatedTable4.getProperties().get("customProperty"));
    assertNotNull(updatedTable4.getColumns());
    assertEquals(1, updatedTable4.getColumns().size());
    assertEquals("test_column_new", updatedTable4.getColumns().get(0).getName());
    assertEquals("Test column comment new", updatedTable4.getColumns().get(0).getComment());

    // Commit with empty metadata (no properties, description, or schema)
    checkCommitInvalidParameter(
        5L,
        c -> c.setMetadata(new DeltaMetadata()),
        "At least one of description, properties, or schema must be set in commit.metadata");
  }

  @Test
  public void testCommitWithUniform() throws ApiException {
    // Enable uniform by setting the property
    DeltaMetadata metadata =
        new DeltaMetadata()
            .properties(constructProperties(tableInfo.getTableId(), true /* isUniFormEnabled */));
    String timestamp1 = Instant.now().toString();
    DeltaUniform uniform = new DeltaUniform();
    DeltaUniformIceberg icebergMetadata =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(tableInfo.getStorageLocation() + "/_u/v1.json"))
            .convertedDeltaVersion(1L) // Must match commit version
            .convertedDeltaTimestamp(timestamp1);
    uniform.setIceberg(icebergMetadata);

    // Create a commit with uniform metadata
    DeltaCommit commit1 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .metadata(metadata)
            .uniform(uniform);
    deltaCommitsApi.commit(commit1);

    // Verify the commit was stored
    verifyDeltaCommits(1, 1);

    // Verify the table's uniform metadata was updated
    verifyTableInfoDAO(
        dao ->
            verifyUniformFields(
                dao, tableInfo.getStorageLocation() + "/_u/v1.json", 1L, timestamp1));

    // Update uniform metadata with a new commit
    String timestamp2 = Instant.now().toString();
    DeltaUniformIceberg icebergMetadata2 =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(tableInfo.getStorageLocation() + "/_u/v2.json"))
            .convertedDeltaVersion(2L) // Must match commit version
            .convertedDeltaTimestamp(timestamp2);
    DeltaUniform uniform2 = new DeltaUniform();
    uniform2.setIceberg(icebergMetadata2);

    DeltaCommit commit2 =
        createCommitObject(tableInfo.getTableId(), 2L, tableInfo.getStorageLocation())
            .metadata(metadata)
            .uniform(uniform2);
    deltaCommitsApi.commit(commit2);

    // Verify the table's uniform metadata was updated to the latest
    verifyTableInfoDAO(
        dao ->
            verifyUniformFields(
                dao, tableInfo.getStorageLocation() + "/_u/v2.json", 2L, timestamp2));
  }

  @Test
  public void testCommitWithMetadataAndUniform() throws ApiException {
    String timestamp1 = Instant.now().toString();
    DeltaUniform uniform = new DeltaUniform();
    DeltaUniformIceberg icebergMetadata =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(tableInfo.getStorageLocation() + "/_u/v1.json"))
            .convertedDeltaVersion(1L) // Must match commit version
            .convertedDeltaTimestamp(timestamp1);
    uniform.setIceberg(icebergMetadata);

    // Create metadata with description and properties
    DeltaMetadata metadata = new DeltaMetadata();
    metadata.setDescription("Test table with both metadata and uniform");
    metadata.setProperties(
        constructProperties(
            tableInfo.getTableId(),
            true /* isUniFormEnabled */,
            Map.of("custom.property", "custom.value") /* additionalProperties */));

    // Create a commit with BOTH metadata and uniform
    DeltaCommit commit1 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .metadata(metadata)
            .uniform(uniform);
    deltaCommitsApi.commit(commit1);

    // Verify the commit was stored
    verifyDeltaCommits(1, 1);

    // Verify metadata were updated correctly
    TableInfo updatedTable = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertEquals("Test table with both metadata and uniform", updatedTable.getComment());
    assertNotNull(updatedTable.getProperties());
    assertEquals("custom.value", updatedTable.getProperties().get("custom.property"));

    // Also verify metadata and uniform metadata was stored in the database
    verifyTableInfoDAO(
        dao -> {
          // Verify metadata fields
          assertEquals("Test table with both metadata and uniform", dao.getComment());
          // Verify uniform fields
          verifyUniformFields(dao, tableInfo.getStorageLocation() + "/_u/v1.json", 1L, timestamp1);
        });

    // Now update with new metadata and uniform in a second commit
    DeltaMetadata metadata2 = new DeltaMetadata();
    metadata2.setDescription("Updated description");
    metadata2.setProperties(
        constructProperties(
            tableInfo.getTableId(),
            true /* isUniFormEnabled */,
            Map.of("custom.property", "updated.value") /* additionalProperties */));

    String timestamp2 = Instant.now().toString();
    DeltaUniformIceberg icebergMetadata2 =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(tableInfo.getStorageLocation() + "/_u/v2.json"))
            .convertedDeltaVersion(2L) // Must match commit version
            .convertedDeltaTimestamp(timestamp2);
    DeltaUniform uniform2 = new DeltaUniform();
    uniform2.setIceberg(icebergMetadata2);

    DeltaCommit commit2 =
        createCommitObject(tableInfo.getTableId(), 2L, tableInfo.getStorageLocation())
            .metadata(metadata2)
            .uniform(uniform2);
    deltaCommitsApi.commit(commit2);

    // Verify metadata updates took effect
    TableInfo updatedTable2 = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertEquals("Updated description", updatedTable2.getComment());
    assertEquals("updated.value", updatedTable2.getProperties().get("custom.property"));

    // Also verify metadata and uniform metadata was stored in the databasemet
    verifyTableInfoDAO(
        dao -> {
          // Verify both metadata and uniform were updated to latest values
          assertEquals("Updated description", dao.getComment());
          verifyUniformFields(dao, tableInfo.getStorageLocation() + "/_u/v2.json", 2L, timestamp2);
        });
  }

  /**
   * The stored Iceberg metadata follows each commit that turns UniForm on or off.
   *
   * <p>A commit without properties is checked against the table's current ones, which a later
   * commit may have changed. At a taken version that must not matter: a resend of the accepted
   * commit is a no-op success, and another writer's commit is a conflict it can rebase on, not a
   * 400.
   */
  @Test
  public void testCommitsTurningUniformOffAndOn() throws ApiException {
    String enabledFormats = TableProperties.UNIVERSAL_FORMAT_ENABLED_FORMATS;
    deltaCommitsApi.commit(
        commitWithProperties(1L, Map.of(enabledFormats, "iceberg")).uniform(uniformAt(1L)));
    verifyIcebergMetadata(Optional.of(1L));

    DeltaCommit withUniform = commitKeepingProperties(2L).uniform(uniformAt(2L));
    deltaCommitsApi.commit(withUniform);
    DeltaCommit turnOff = commitWithProperties(3L, Map.of());
    deltaCommitsApi.commit(turnOff);
    verifyIcebergMetadata(Optional.empty());

    // UniForm is now off, and version 2 was accepted with a uniform block.
    deltaCommitsApi.commit(withUniform);
    assertTakenByAnotherWriter(commitKeepingProperties(2L).uniform(uniformAt(2L)));
    // A writer that lost version 3 to the commit that turned UniForm off.
    assertTakenByAnotherWriter(commitKeepingProperties(3L).uniform(uniformAt(3L)));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 3, 3, 2, 1);
    verifyIcebergMetadata(Optional.empty());

    DeltaCommit withoutUniform = commitKeepingProperties(4L);
    deltaCommitsApi.commit(withoutUniform);
    deltaCommitsApi.commit(
        commitWithProperties(5L, Map.of(enabledFormats, "iceberg,hudi")).uniform(uniformAt(5L)));
    verifyIcebergMetadata(Optional.of(5L));

    deltaCommitsApi.commit(turnOff);
    verifyIcebergMetadata(Optional.of(5L));

    // UniForm is now on, and version 4 was accepted without a uniform block.
    deltaCommitsApi.commit(withoutUniform);
    assertTakenByAnotherWriter(commitKeepingProperties(4L));
    // The request's own properties need a uniform block it lacks, but the version is still taken.
    assertTakenByAnotherWriter(commitWithProperties(4L, Map.of(enabledFormats, "iceberg")));
    // A resend is matched by its file name, so it is a no-op even without the uniform block.
    deltaCommitsApi.commit(commitKeepingProperties(2L));
    // A free version is still checked against the current properties.
    assertApiException(
        () -> deltaCommitsApi.commit(commitKeepingProperties(6L)),
        ErrorCode.INVALID_ARGUMENT,
        "Uniform metadata must be set");
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 5, 5, withoutUniform, 3, withUniform, 1);
    verifyIcebergMetadata(Optional.of(5L));

    deltaCommitsApi.commit(commitWithProperties(6L, Map.of(enabledFormats, "hudi")));
    verifyIcebergMetadata(Optional.empty());
  }

  /** A data-only commit to a UniForm table stores its Iceberg metadata but changes no metadata. */
  @Test
  public void testDataOnlyUniformCommitKeepsUpdatedTime() throws ApiException {
    deltaCommitsApi.commit(
        commitWithProperties(
                1L, Map.of(TableProperties.UNIVERSAL_FORMAT_ENABLED_FORMATS, "iceberg"))
            .uniform(uniformAt(1L)));
    seedUpdated();
    deltaCommitsApi.commit(commitKeepingProperties(2L).uniform(uniformAt(2L)));
    verifyIcebergMetadata(Optional.of(2L));
    assertUpdatedIsSeeded();
  }

  /**
   * Values no request writes, so an overwrite of the table's updated time and principal shows even
   * within the same millisecond and by the same principal.
   */
  private void seedUpdated() {
    hibernateConfigurator
        .getSessionFactory()
        .inTransaction(
            session -> {
              TableInfoDAO dao =
                  session.get(TableInfoDAO.class, UUID.fromString(tableInfo.getTableId()));
              dao.setUpdatedAt(SEEDED_UPDATED_AT);
              dao.setUpdatedBy("seeded@example.com");
            });
  }

  private void assertUpdatedIsSeeded() throws ApiException {
    TableInfo table = tableOperations.getTable(TestUtils.TABLE_FULL_NAME);
    assertEquals(SEEDED_UPDATED_AT.getTime(), table.getUpdatedAt());
    assertEquals("seeded@example.com", table.getUpdatedBy());
  }

  /**
   * An incremental conversion names the converted version it started from. When that is not the
   * table's stored converted version, the converter worked from stale Iceberg metadata, and the
   * commit is a 409 that changes nothing.
   */
  @Test
  public void testCommitWithBaseConvertedDeltaVersion() throws ApiException {
    String enabledFormats = TableProperties.UNIVERSAL_FORMAT_ENABLED_FORMATS;
    assertApiException(
        () ->
            deltaCommitsApi.commit(
                commitWithProperties(1L, Map.of(enabledFormats, "iceberg"))
                    .uniform(uniformAt(1L, 0L))),
        ErrorCode.UPDATE_REQUIREMENT_CONFLICT,
        "UniForm base converted Delta version 0 does not match the table's converted Delta"
            + " version (none)");
    deltaCommitsApi.commit(
        commitWithProperties(1L, Map.of(enabledFormats, "iceberg")).uniform(uniformAt(1L)));
    DeltaCommit commit2 = commitKeepingProperties(2L).uniform(uniformAt(2L, 1L));
    deltaCommitsApi.commit(commit2);
    verifyIcebergMetadata(Optional.of(2L));

    // A replay is still a no-op success, although its base is no longer the stored version.
    deltaCommitsApi.commit(commit2);
    assertApiException(
        () -> deltaCommitsApi.commit(commitKeepingProperties(3L).uniform(uniformAt(3L, 1L))),
        ErrorCode.UPDATE_REQUIREMENT_CONFLICT,
        "UniForm base converted Delta version 1 does not match the table's converted Delta"
            + " version 2");
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 2, 2, 1);
    verifyIcebergMetadata(Optional.of(2L));

    // A full conversion names no base, so it does not depend on the stored version.
    deltaCommitsApi.commit(commitKeepingProperties(3L).uniform(uniformAt(3L)));
    verifyIcebergMetadata(Optional.of(3L));
  }

  /** A stale base also rejects the metadata change the commit carries. */
  @Test
  public void testStaleBaseRejectsTheCommitsMetadataChange() throws ApiException {
    String enabledFormats = TableProperties.UNIVERSAL_FORMAT_ENABLED_FORMATS;
    deltaCommitsApi.commit(
        commitWithProperties(1L, Map.of(enabledFormats, "iceberg")).uniform(uniformAt(1L)));
    seedUpdated();
    Map<String, String> properties =
        tableOperations.getTable(TestUtils.TABLE_FULL_NAME).getProperties();
    assertApiException(
        () ->
            deltaCommitsApi.commit(
                commitWithProperties(2L, Map.of(enabledFormats, "iceberg", "custom.property", "v"))
                    .uniform(uniformAt(2L, 0L))),
        ErrorCode.UPDATE_REQUIREMENT_CONFLICT,
        "UniForm base converted Delta version 0 does not match the table's converted Delta"
            + " version 1");
    assertEquals(properties, tableOperations.getTable(TestUtils.TABLE_FULL_NAME).getProperties());
    assertUpdatedIsSeeded();
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 1, 1);
    verifyIcebergMetadata(Optional.of(1L));
  }

  /**
   * A backfill-only request carries no commit, so it has no Iceberg conversion to report. It must
   * work on a UniForm table without a uniform block, or a table at the commit limit can never be
   * backfilled and stays unwritable.
   */
  @Test
  public void testBackfillOnlyCommitOnUniformTable() throws ApiException, IOException {
    String enabledFormats = TableProperties.UNIVERSAL_FORMAT_ENABLED_FORMATS;
    // Before UniForm is on, a uniform block without a commit is rejected the same way, also when
    // its timestamp can't be parsed or it has no iceberg block.
    assertApiException(
        () -> deltaCommitsApi.commit(createBackfillOnlyCommitObject(1L).uniform(uniformAt(1L))),
        ErrorCode.INVALID_ARGUMENT,
        "Uniform metadata requires an accompanying commit.");
    assertApiException(
        () ->
            deltaCommitsApi.commit(createBackfillOnlyCommitObject(1L).uniform(new DeltaUniform())),
        ErrorCode.INVALID_ARGUMENT,
        "Uniform metadata requires an accompanying commit.");
    DeltaUniform unparseableTimestamp = uniformAt(1L);
    unparseableTimestamp.getIceberg().convertedDeltaTimestamp("not-a-timestamp");
    assertApiException(
        () ->
            deltaCommitsApi.commit(
                createBackfillOnlyCommitObject(1L).uniform(unparseableTimestamp)),
        ErrorCode.INVALID_ARGUMENT,
        "Uniform metadata requires an accompanying commit.");
    deltaCommitsApi.commit(
        commitWithProperties(1L, Map.of(enabledFormats, "iceberg")).uniform(uniformAt(1L)));
    for (long v = 2; v <= 10; v++) {
      deltaCommitsApi.commit(commitKeepingProperties(v).uniform(uniformAt(v)));
    }
    assertApiException(
        () -> deltaCommitsApi.commit(commitKeepingProperties(11L).uniform(uniformAt(11L))),
        ErrorCode.RESOURCE_EXHAUSTED,
        "Max number of commits per table reached");
    writePublishedCommitFiles(1L, 10L);

    // The uniform block is rejected before it is read, so its version doesn't matter here.
    assertApiException(
        () -> deltaCommitsApi.commit(createBackfillOnlyCommitObject(10L).uniform(uniformAt(9L))),
        ErrorCode.INVALID_ARGUMENT,
        "Uniform metadata requires an accompanying commit.");
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 10, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1);
    verifyIcebergMetadata(Optional.of(10L));

    deltaCommitsApi.commit(createBackfillOnlyCommitObject(10L));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 10);
    verifyIcebergMetadata(Optional.of(10L));

    assertApiException(
        () -> deltaCommitsApi.commit(commitKeepingProperties(11L)),
        ErrorCode.INVALID_ARGUMENT,
        "Uniform metadata must be set");
    deltaCommitsApi.commit(commitKeepingProperties(11L).uniform(uniformAt(11L)));
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 11, 11);
    verifyIcebergMetadata(Optional.of(11L));
  }

  /** A commit with no metadata, so the stored table properties stay as they are. */
  private DeltaCommit commitKeepingProperties(long version) {
    return createCommitObject(tableInfo.getTableId(), version, tableInfo.getStorageLocation())
        .metadata(null);
  }

  /** A commit that replaces the table properties with the table ID plus {@code properties}. */
  private DeltaCommit commitWithProperties(long version, Map<String, String> properties) {
    return createCommitObject(tableInfo.getTableId(), version, tableInfo.getStorageLocation())
        .metadata(
            new DeltaMetadata()
                .properties(constructProperties(tableInfo.getTableId(), false, properties)));
  }

  /** Renames the commit's file, so the server sees another writer's commit, and sends it. */
  private void assertTakenByAnotherWriter(DeltaCommit commit) {
    commit.getCommitInfo().setFileName("other_writer_" + UUID.randomUUID());
    assertApiException(
        () -> deltaCommitsApi.commit(commit),
        ErrorCode.COMMIT_VERSION_CONFLICT,
        "Commit version already accepted.");
  }

  private DeltaUniform uniformAt(long version) {
    return new DeltaUniform()
        .iceberg(
            new DeltaUniformIceberg()
                .metadataLocation(URI.create(uniformMetadataLocation(version)))
                .convertedDeltaVersion(version)
                .convertedDeltaTimestamp(uniformTimestamp(version).toString()));
  }

  /** {@link #uniformAt(long)} converted incrementally from {@code baseVersion}. */
  private DeltaUniform uniformAt(long version, long baseVersion) {
    DeltaUniform uniform = uniformAt(version);
    uniform.getIceberg().baseConvertedDeltaVersion(baseVersion);
    return uniform;
  }

  private String uniformMetadataLocation(long version) {
    return tableInfo.getStorageLocation() + "/_u/v" + version + ".json";
  }

  private static Instant uniformTimestamp(long version) {
    return Instant.ofEpochMilli(1700000000000L + version);
  }

  /**
   * Verify the stored UniForm Iceberg fields and what the Delta loadTable and the Iceberg REST
   * catalog serve from them. Empty means UniForm is off and nothing is stored or served.
   */
  private void verifyIcebergMetadata(Optional<Long> convertedVersion) throws ApiException {
    Optional<String> location = convertedVersion.map(this::uniformMetadataLocation);
    verifyTableInfoDAO(
        dao -> {
          assertEquals(location.orElse(null), dao.getIcebergMetadataLocation());
          assertEquals(convertedVersion.orElse(null), dao.getUniformIcebergConvertedDeltaVersion());
          assertEquals(
              convertedVersion.map(SdkDeltaCommitsCRUDTest::uniformTimestamp),
              Optional.ofNullable(dao.getUniformIcebergConvertedDeltaTimestamp())
                  .map(Date::toInstant));
        });
    DeltaLoadTableResponse loaded =
        new DeltaTablesApi(TestUtils.createApiClient(serverConfig))
            .loadTable(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME);
    assertEquals(
        location,
        Optional.ofNullable(loaded.getUniform()).map(u -> u.getIceberg().getMetadataLocation()));
    assertEquals(
        location.isPresent(),
        new IcebergRestClient(serverConfig)
            .tableExists(TestUtils.CATALOG_NAME, TestUtils.SCHEMA_NAME, TestUtils.TABLE_NAME));
  }

  @Test
  public void testCommitWithInvalidUniform() throws ApiException {
    // Test validation of uniform metadata
    // Test 0: Uniform with null iceberg
    DeltaUniform invalidUniform0 = new DeltaUniform().iceberg(null);
    DeltaCommit commit0 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .uniform(invalidUniform0);
    assertApiException(
        () -> deltaCommitsApi.commit(commit0), ErrorCode.INVALID_ARGUMENT, "iceberg");

    // Test 1: Missing metadata_location
    DeltaUniformIceberg invalidIceberg1 =
        new DeltaUniformIceberg()
            .convertedDeltaVersion(100L)
            .convertedDeltaTimestamp(Instant.now().toString());
    DeltaUniform invalidUniform1 = new DeltaUniform().iceberg(invalidIceberg1);
    DeltaCommit commit1 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .uniform(invalidUniform1);
    assertApiException(
        () -> deltaCommitsApi.commit(commit1),
        ErrorCode.INVALID_ARGUMENT,
        "uniform.iceberg.metadata_location is required when uniform is set.");

    // Test 2: Missing converted_delta_version
    DeltaUniformIceberg invalidIceberg2 =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(tableInfo.getStorageLocation() + "/_u/v1.json"))
            .convertedDeltaTimestamp(Instant.now().toString());
    DeltaUniform invalidUniform2 = new DeltaUniform().iceberg(invalidIceberg2);
    DeltaCommit commit2 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .uniform(invalidUniform2);
    assertApiException(
        () -> deltaCommitsApi.commit(commit2),
        ErrorCode.INVALID_ARGUMENT,
        "uniform.iceberg.converted_delta_version is required when uniform is set.");

    // Test 3: Missing converted_delta_timestamp
    DeltaUniformIceberg invalidIceberg3 =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(tableInfo.getStorageLocation() + "/_u/v1.json"))
            .convertedDeltaVersion(100L);
    DeltaUniform invalidUniform3 = new DeltaUniform().iceberg(invalidIceberg3);
    DeltaCommit commit3 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .uniform(invalidUniform3);
    assertApiException(
        () -> deltaCommitsApi.commit(commit3),
        ErrorCode.INVALID_ARGUMENT,
        "uniform.iceberg.converted_delta_timestamp is required when uniform is set.");

    // Test 4: Size exceeds limit
    // Create a very long metadata location that exceeds the maximum allowed size
    String longLocation =
        tableInfo.getStorageLocation()
            + "/_u/"
            + "x".repeat(DeltaUniformUtils.MAX_METADATA_LOCATION_CHARS);
    DeltaUniformIceberg invalidIceberg4 =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(longLocation))
            .convertedDeltaVersion(1L) // Must match commit version
            .convertedDeltaTimestamp(Instant.now().toString());
    DeltaUniform invalidUniform4 = new DeltaUniform().iceberg(invalidIceberg4);
    DeltaCommit commit4 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .uniform(invalidUniform4);
    assertApiException(
        () -> deltaCommitsApi.commit(commit4),
        ErrorCode.INVALID_ARGUMENT,
        "uniform.iceberg.metadata_location length");

    // Test 5: converted_delta_version doesn't match commit version
    DeltaUniformIceberg invalidIceberg5 =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(tableInfo.getStorageLocation() + "/_u/v1.json"))
            .convertedDeltaVersion(999L) // Wrong version - commit is version 1
            .convertedDeltaTimestamp(Instant.now().toString());
    DeltaUniform invalidUniform5 = new DeltaUniform().iceberg(invalidIceberg5);
    DeltaCommit commit5 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .uniform(invalidUniform5);
    assertApiException(
        () -> deltaCommitsApi.commit(commit5),
        ErrorCode.INVALID_ARGUMENT,
        "uniform.iceberg.converted_delta_version (999) must equal commit version (1)");

    // Test 6: metadata_location not a subpath of the table's storage root
    // Mirrors the create-time check (DeltaUniformUtils.requireMetadataLocationSubpath) so a
    // commit's Iceberg sidecar can't escape the table's storage tree -- otherwise table-level
    // credential vending and lifecycle (delete/rename) wouldn't cover it. The commit enables
    // UniForm via metadata, so the location is the only thing wrong with it.
    DeltaMetadata uniformEnablingMetadata =
        new DeltaMetadata()
            .properties(constructProperties(tableInfo.getTableId(), true /* isUniFormEnabled */));
    DeltaUniformIceberg invalidIceberg6 =
        new DeltaUniformIceberg()
            // Sibling location, not under tableInfo.getStorageLocation().
            .metadataLocation(URI.create("s3://elsewhere/iceberg/v1.json"))
            .convertedDeltaVersion(1L)
            .convertedDeltaTimestamp(Instant.now().toString());
    DeltaUniform invalidUniform6 = new DeltaUniform().iceberg(invalidIceberg6);
    DeltaCommit commit6 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .metadata(uniformEnablingMetadata)
            .uniform(invalidUniform6);
    assertApiException(
        () -> deltaCommitsApi.commit(commit6),
        ErrorCode.INVALID_ARGUMENT,
        "uniform.iceberg.metadata_location ('s3://elsewhere/iceberg/v1.json') must be a subpath");

    // Test 7: converted_delta_timestamp without the trailing Z
    DeltaUniformIceberg invalidIceberg7 =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(uniformMetadataLocation(1L)))
            .convertedDeltaVersion(1L)
            .convertedDeltaTimestamp("2025-01-04T03:13:11.423");
    DeltaCommit commit7 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .metadata(uniformEnablingMetadata)
            .uniform(new DeltaUniform().iceberg(invalidIceberg7));
    assertApiException(
        () -> deltaCommitsApi.commit(commit7),
        ErrorCode.INVALID_ARGUMENT,
        "uniform.iceberg.converted_delta_timestamp must be an ISO 8601 UTC instant from year 1000"
            + " to 9999, such as 2025-01-04T03:13:11.423Z, but was '2025-01-04T03:13:11.423'.");

    verifyDeltaCommits(/* expectedLatestTableVersion= */ 0);

    // The location is checked before a taken version is settled, so version 1 gets the same answer.
    deltaCommitsApi.commit(
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation()));
    assertApiException(
        () -> deltaCommitsApi.commit(commit6),
        ErrorCode.INVALID_ARGUMENT,
        "uniform.iceberg.metadata_location ('s3://elsewhere/iceberg/v1.json') must be a subpath");
    verifyDeltaCommits(/* expectedLatestTableVersion= */ 1, 1);
    verifyIcebergMetadata(Optional.empty());
  }

  @Test
  public void testUniformPresenceValidationWhenEnabled() throws ApiException {
    // Test 1:
    // Existing Table: uniform disabled;
    // Property Change: enable uniform;
    // Uniform metadata existence in commit: yes;
    // - should succeed
    DeltaCommitMetadataProperties uniformEnabledProperties =
        constructProperties(tableInfo.getTableId(), true /* isUniFormEnabled */);
    DeltaMetadata uniformEnabledMetadata = new DeltaMetadata().properties(uniformEnabledProperties);

    DeltaUniform uniform1 = new DeltaUniform();
    DeltaUniformIceberg icebergMetadata =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(tableInfo.getStorageLocation() + "/_u/v1.json"))
            .convertedDeltaVersion(1L)
            .convertedDeltaTimestamp(Instant.now().toString());
    uniform1.setIceberg(icebergMetadata);
    DeltaCommit commit1 =
        createCommitObject(tableInfo.getTableId(), 1L, tableInfo.getStorageLocation())
            .metadata(uniformEnabledMetadata)
            .uniform(uniform1);
    deltaCommitsApi.commit(commit1);
    verifyDeltaCommits(1, 1);
    // Test 2:
    // Existing Table: uniform enabled;
    // Property Change: no property change;
    // Uniform metadata existence in commit: no;
    // - should fail
    DeltaMetadata unchangePropertyMetadata = new DeltaMetadata().description("description");
    DeltaCommit commit2 =
        createCommitObject(tableInfo.getTableId(), 2L, tableInfo.getStorageLocation())
            .metadata(unchangePropertyMetadata)
            .uniform(null);
    assertApiException(
        () -> deltaCommitsApi.commit(commit2),
        ErrorCode.INVALID_ARGUMENT,
        "Uniform metadata must be set when 'delta.universalFormat.enabledFormats' includes"
            + " 'iceberg'.");
    // Test 3:
    // Existing Table: uniform enabled;
    // Property Change: disable uniform;
    // Uniform metadata existence in commit: yes;
    // - should fail
    DeltaUniform uniform2 = new DeltaUniform();
    DeltaMetadata uniformDisabledMetadata =
        new DeltaMetadata()
            .properties(constructProperties(tableInfo.getTableId(), false /* isUniFormEnabled */));
    DeltaUniformIceberg icebergMetadata2 =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(tableInfo.getStorageLocation() + "/_u/v2.json"))
            .convertedDeltaVersion(2L)
            .convertedDeltaTimestamp(Instant.now().toString());
    uniform2.setIceberg(icebergMetadata2);
    DeltaCommit commit3 =
        createCommitObject(tableInfo.getTableId(), 2L, tableInfo.getStorageLocation())
            .metadata(uniformDisabledMetadata)
            .uniform(uniform2);
    assertApiException(
        () -> deltaCommitsApi.commit(commit3),
        ErrorCode.INVALID_ARGUMENT,
        "Uniform metadata must not be set unless 'delta.universalFormat.enabledFormats' includes"
            + " 'iceberg'.");
    // Test 4:
    // Existing Table: uniform enabled;
    // Property Change: disable uniform;
    // Uniform metadata existence in commit: no;
    // - should succeed
    DeltaCommit commit4 =
        createCommitObject(tableInfo.getTableId(), 2L, tableInfo.getStorageLocation())
            .metadata(uniformDisabledMetadata)
            .uniform(null);
    deltaCommitsApi.commit(commit4);
    verifyDeltaCommits(2, 2, 1);
    // Test 5:
    // Existing Table: uniform disabled;
    // Property Change: no property change;
    // Uniform metadata existence in commit: yes;
    // - should fail
    String timestamp5 = Instant.now().toString();
    DeltaUniformIceberg icebergMetadata5 =
        new DeltaUniformIceberg()
            .metadataLocation(URI.create(tableInfo.getStorageLocation() + "/_u/v3.json"))
            .convertedDeltaVersion(3L)
            .convertedDeltaTimestamp(timestamp5);
    DeltaUniform uniform5 = new DeltaUniform().iceberg(icebergMetadata5);
    DeltaCommit commit5 =
        createCommitObject(tableInfo.getTableId(), 3L, tableInfo.getStorageLocation())
            .uniform(uniform5);
    assertApiException(
        () -> deltaCommitsApi.commit(commit5),
        ErrorCode.INVALID_ARGUMENT,
        "Uniform metadata must not be set unless 'delta.universalFormat.enabledFormats' includes"
            + " 'iceberg'.");
    // Test 6:
    // Existing Table: uniform disabled;
    // Property Change: enable uniform;
    // Uniform metadata existence in commit: no;
    // - should fail
    DeltaCommit commit6 =
        createCommitObject(tableInfo.getTableId(), 3L, tableInfo.getStorageLocation())
            .metadata(uniformEnabledMetadata)
            .uniform(null);
    assertApiException(
        () -> deltaCommitsApi.commit(commit6),
        ErrorCode.INVALID_ARGUMENT,
        "Uniform metadata must be set when 'delta.universalFormat.enabledFormats' includes"
            + " 'iceberg'.");
  }

  // MySQL's REPEATABLE READ answers a plain read from the transaction's first snapshot, so this
  // catches a commit that re-reads the locked table row without a locking read.
  @Test
  public void testCommitThatWaitedForTheLockReadsTheOtherCommit() {
    TableInfo table =
        createTestingTable("lock_table", TableType.MANAGED, Optional.empty(), tableOperations);
    UUID tableId = UUID.fromString(table.getTableId());
    SessionFactory sessionFactory = hibernateConfigurator.getSessionFactory();
    setMetadataLocation(sessionFactory, tableId, "m0");

    try (Session commit = sessionFactory.openSession()) {
      Transaction tx = commit.beginTransaction();
      // Each database's default isolation level. Only REPEATABLE READ answers the plain read below
      // from the transaction's first snapshot, so only MySQL can catch a missing locking read.
      assertThat(commit.doReturningWork(Connection::getTransactionIsolation))
          .isEqualTo(
              switch (SupportedDatabase.selected()) {
                case H2, POSTGRES_18 -> Connection.TRANSACTION_READ_COMMITTED;
                case MYSQL_8 -> Connection.TRANSACTION_REPEATABLE_READ;
              });
      // The first read takes this transaction's snapshot: m0.
      TableInfoDAO dao = commit.get(TableInfoDAO.class, tableId);
      assertThat(dao.getIcebergMetadataLocation()).isEqualTo("m0");
      // Another commit lands m1 before this one takes the lock.
      setMetadataLocation(sessionFactory, tableId, "m1");

      RepositoryUtils.lockTableForCommit(
          commit, dao, tableId, Optional.empty(), ErrorCode.UPDATE_REQUIREMENT_CONFLICT);

      assertThat(dao.getIcebergMetadataLocation()).isEqualTo("m1");
      tx.rollback();
    }
  }

  private static void setMetadataLocation(
      SessionFactory sessionFactory, UUID tableId, String location) {
    try (Session session = sessionFactory.openSession()) {
      Transaction tx = session.beginTransaction();
      session.get(TableInfoDAO.class, tableId).setIcebergMetadataLocation(location);
      tx.commit();
    }
  }
}
