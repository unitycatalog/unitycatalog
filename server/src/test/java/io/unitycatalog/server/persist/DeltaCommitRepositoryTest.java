package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.delta.model.DeltaCreateTableRequest;
import io.unitycatalog.server.delta.model.DeltaProtocol;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnInfos;
import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.model.DeltaCommit;
import io.unitycatalog.server.model.DeltaCommitInfo;
import io.unitycatalog.server.model.DeltaCommitMetadataProperties;
import io.unitycatalog.server.model.DeltaGetCommits;
import io.unitycatalog.server.model.DeltaMetadata;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.service.delta.DeltaPropertyMapper;
import io.unitycatalog.server.service.delta.UcManagedDeltaContract;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Stream;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;

public class DeltaCommitRepositoryTest {

  @TempDir Path tempDir;
  @TempDatabase private TestDatabase testDatabase;
  private Repositories repositories;
  private UUID tableId;
  private String tableUri;
  private SafeCloseable requestContext;

  @BeforeEach
  public void setUp() {
    SessionFactory sessionFactory = testDatabase.sessionFactory();
    Properties serverProperties = new Properties();
    serverProperties.setProperty("server.env", "test");
    repositories = new Repositories(sessionFactory, new ServerProperties(serverProperties));
    tableId = UUID.randomUUID();
    tableUri = NormalizedURL.from(tempDir.resolve("t").toUri()).toString();
    Map<String, String> configuration =
        new HashMap<>(UcManagedDeltaContract.REQUIRED_FIXED_PROPERTIES);
    configuration.put(TableProperties.UC_TABLE_ID, tableId.toString());
    seedDeltaRestTable(sessionFactory, tableId, tableUri, configuration);
    requestContext = ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push();
  }

  @AfterEach
  public void tearDown() {
    if (requestContext != null) {
      requestContext.close();
    }
  }

  /**
   * Generated clients drop a null field, so only a hand-written request can send a properties
   * object without its map.
   */
  @Test
  public void metadataCommitWithNullPropertiesMapIsRejected() {
    TableRepository tables = repositories.getTableRepository();
    Map<String, String> before = properties(tables);
    DeltaCommit commit =
        commit(
            1L,
            new DeltaMetadata()
                .description("commented")
                .properties(new DeltaCommitMetadataProperties().properties(null)));

    assertThatThrownBy(() -> repositories.getDeltaCommitRepository().postCommit(commit))
        .isInstanceOf(BaseException.class)
        .hasFieldOrPropertyWithValue("errorCode", ErrorCode.INVALID_ARGUMENT)
        .hasMessageContaining(TableProperties.UC_TABLE_ID);
    assertThat(properties(tables)).isEqualTo(before);
  }

  private static Stream<Arguments> invalidSchemaColumns() {
    return Stream.of(
        Arguments.of(null, "Column cannot be null."),
        Arguments.of(column().name(null), "Column name is required."),
        Arguments.of(column().name("   "), "Column name is required."),
        Arguments.of(column().typeText(null), "type_text is required for column c."),
        Arguments.of(column().typeJson(null), "type_json is required for column c."),
        Arguments.of(column().typeName(null), "type_name is required for column c."),
        Arguments.of(column().position(null), "position is required for column c."));
  }

  /** A schema column that ColumnInfoDAO cannot store is rejected before anything is written. */
  @ParameterizedTest
  @MethodSource("invalidSchemaColumns")
  public void metadataCommitWithInvalidSchemaColumnIsRejected(ColumnInfo column, String message) {
    assertInvalidSchemaCommitRejected(schema(column), "metadata.schema.columns[0]: " + message);
  }

  @Test
  public void metadataCommitWithInvalidSecondSchemaColumnIncludesIndex() {
    assertInvalidSchemaCommitRejected(
        schema(column(), column().name(null).position(1)),
        "metadata.schema.columns[1]: Column name is required.");
  }

  @ParameterizedTest
  @NullAndEmptySource
  public void metadataCommitWithoutSchemaColumnsIsRejected(List<ColumnInfo> columns) {
    assertInvalidSchemaCommitRejected(
        new ColumnInfos().columns(columns), "metadata.schema must contain at least one column");
  }

  @ParameterizedTest
  @NullAndEmptySource
  public void takenCommitWithEmptySchemaResolvesAsReplayOrConflict(List<ColumnInfo> columns) {
    DeltaCommitRepository commits = repositories.getDeltaCommitRepository();
    DeltaCommit first = commit(1L, new DeltaMetadata().schema(schema(column())));
    commits.postCommit(first);
    List<ColumnInfo> before = columns();
    ColumnInfos emptySchema = new ColumnInfos().columns(columns);
    List<DeltaMetadata> metadataCases =
        List.of(
            new DeltaMetadata().description("replayed"),
            new DeltaMetadata()
                .properties(
                    new DeltaCommitMetadataProperties()
                        .properties(Map.of(TableProperties.UC_TABLE_ID, tableId.toString()))));
    for (DeltaMetadata metadata : metadataCases) {
      DeltaCommit replay = commit(1L, metadata.schema(emptySchema));
      replay.getCommitInfo().setFileName(first.getCommitInfo().getFileName());
      commits.postCommit(replay);
      assertThat(columns()).isEqualTo(before);
    }

    // Schema-only empty metadata is rejected before replay handling or table lookup.
    DeltaCommit schemaOnlyReplay = commit(1L, new DeltaMetadata().schema(emptySchema));
    schemaOnlyReplay.getCommitInfo().setFileName(first.getCommitInfo().getFileName());
    assertThatThrownBy(() -> commits.postCommit(schemaOnlyReplay))
        .isInstanceOf(BaseException.class)
        .hasFieldOrPropertyWithValue("errorCode", ErrorCode.INVALID_ARGUMENT)
        .hasMessage("metadata.schema must contain at least one column");
    DeltaCommit schemaOnlyMissingTable =
        commit(1L, new DeltaMetadata().schema(emptySchema)).tableId(UUID.randomUUID().toString());
    assertThatThrownBy(() -> commits.postCommit(schemaOnlyMissingTable))
        .isInstanceOf(BaseException.class)
        .hasFieldOrPropertyWithValue("errorCode", ErrorCode.INVALID_ARGUMENT)
        .hasMessage("metadata.schema must contain at least one column");

    DeltaCommit conflict =
        commit(1L, new DeltaMetadata().description("conflict").schema(emptySchema));
    assertThatThrownBy(() -> commits.postCommit(conflict))
        .isInstanceOf(BaseException.class)
        .hasFieldOrPropertyWithValue("errorCode", ErrorCode.COMMIT_VERSION_CONFLICT);
    assertThat(columns()).isEqualTo(before);
    DeltaGetCommits getCommits =
        new DeltaGetCommits().tableId(tableId.toString()).tableUri(tableUri).startVersion(0L);
    assertThat(commits.getCommits(getCommits).getLatestTableVersion()).isEqualTo(1L);
  }

  private void assertInvalidSchemaCommitRejected(ColumnInfos invalidSchema, String message) {
    DeltaCommitRepository commits = repositories.getDeltaCommitRepository();
    commits.postCommit(commit(1L, new DeltaMetadata().schema(schema(column()))));
    List<ColumnInfo> before = columns();
    // An invalid schema gets the same error with and without another metadata field.
    for (DeltaMetadata metadata :
        List.of(new DeltaMetadata().description("new"), new DeltaMetadata())) {
      DeltaCommit invalid = commit(2L, metadata.schema(invalidSchema));
      assertThatThrownBy(() -> commits.postCommit(invalid), "%s", metadata)
          .isInstanceOf(BaseException.class)
          .hasFieldOrPropertyWithValue("errorCode", ErrorCode.INVALID_ARGUMENT)
          .hasMessage(message);
    }
    assertThat(before).extracting(ColumnInfo::getName).containsExactly("c");
    assertThat(columns()).isEqualTo(before);
    DeltaGetCommits getCommits =
        new DeltaGetCommits().tableId(tableId.toString()).tableUri(tableUri).startVersion(0L);
    assertThat(commits.getCommits(getCommits).getLatestTableVersion()).isEqualTo(1L);
  }

  @Test
  public void applyCommitWithoutNewestCommitsIsRejected() {
    DeltaCommitRepository commits = repositories.getDeltaCommitRepository();
    commits.postCommit(commit(1L, new DeltaMetadata().schema(schema(column()))));

    TransactionManager.executeWithTransaction(
        testDatabase.sessionFactory(),
        session -> {
          TableInfoDAO dao = session.get(TableInfoDAO.class, tableId);
          for (long version : List.of(1L, 2L)) {
            assertThatThrownBy(
                    () ->
                        commits.applyCommitAndBackfillInSession(
                            session,
                            dao,
                            Optional.of(commit(version, null).getCommitInfo()),
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty(),
                            /* filesChecked= */ true))
                .isInstanceOf(BaseException.class)
                .hasFieldOrPropertyWithValue("errorCode", ErrorCode.INTERNAL)
                .hasMessage("The commit version must be checked before applying an add-commit.");
          }
          return null;
        },
        "Failed to test applyCommitAndBackfillInSession",
        /* readOnly= */ false);

    DeltaGetCommits getCommits =
        new DeltaGetCommits().tableId(tableId.toString()).tableUri(tableUri).startVersion(0L);
    var afterReject = commits.getCommits(getCommits);
    assertThat(afterReject.getLatestTableVersion()).isEqualTo(1L);
    assertThat(afterReject.getCommits()).hasSize(1);

    TransactionManager.executeWithTransaction(
        testDatabase.sessionFactory(),
        session -> {
          TableInfoDAO dao = session.get(TableInfoDAO.class, tableId);
          commits.applyCommitAndBackfillInSession(
              session,
              dao,
              Optional.empty(),
              Optional.empty(),
              Optional.of(1L),
              Optional.empty(),
              /* filesChecked= */ true);
          return null;
        },
        "Failed to test backfill-only applyCommitAndBackfillInSession",
        /* readOnly= */ false);

    var afterBackfill = commits.getCommits(getCommits);
    assertThat(afterBackfill.getLatestTableVersion()).isEqualTo(1L);
    assertThat(afterBackfill.getCommits()).isNullOrEmpty();
  }

  private DeltaCommit commit(long version, DeltaMetadata metadata) {
    return new DeltaCommit()
        .tableId(tableId.toString())
        .tableUri(tableUri)
        .commitInfo(
            new DeltaCommitInfo()
                .version(version)
                .timestamp(1000L + version)
                .fileName(String.format("%020d.%s.json", version, UUID.randomUUID()))
                .fileSize(10L)
                .fileModificationTimestamp(1000L + version))
        .metadata(metadata);
  }

  private static ColumnInfo column() {
    return new ColumnInfo()
        .name("c")
        .typeName(ColumnTypeName.STRING)
        .typeText("string")
        .typeJson("{\"type\":\"string\"}")
        .position(0)
        .nullable(true);
  }

  private static ColumnInfos schema(ColumnInfo... columns) {
    ColumnInfos schema = new ColumnInfos();
    for (ColumnInfo column : columns) {
      schema.addColumnsItem(column);
    }
    return schema;
  }

  private List<ColumnInfo> columns() {
    return repositories.getTableRepository().getTable("c.s.t").getColumns();
  }

  private static void seedDeltaRestTable(
      SessionFactory sessionFactory,
      UUID tableId,
      String tableUri,
      Map<String, String> configuration) {
    Map<String, String> stored =
        DeltaPropertyMapper.buildStoredProperties(
            new DeltaCreateTableRequest()
                .protocol(
                    new DeltaProtocol()
                        .minReaderVersion(UcManagedDeltaContract.REQUIRED_MIN_READER_VERSION)
                        .minWriterVersion(UcManagedDeltaContract.REQUIRED_MIN_WRITER_VERSION)
                        .readerFeatures(UcManagedDeltaContract.REQUIRED_READER_FEATURES)
                        .writerFeatures(UcManagedDeltaContract.REQUIRED_WRITER_FEATURES))
                .lastCommitTimestampMs(1L)
                .properties(configuration));
    UUID catalogId = UUID.randomUUID();
    UUID schemaId = UUID.randomUUID();
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          session.persist(
              CatalogInfoDAO.builder().id(catalogId).name("c").createdAt(new Date()).build());
          session.persist(
              SchemaInfoDAO.builder()
                  .id(schemaId)
                  .catalogId(catalogId)
                  .name("s")
                  .createdAt(new Date())
                  .build());
          session.persist(
              TableInfoDAO.builder()
                  .id(tableId)
                  .schemaId(schemaId)
                  .name("t")
                  .type("MANAGED")
                  .dataSourceFormat("DELTA")
                  .url(tableUri)
                  .createdAt(new Date())
                  .columns(new ArrayList<>())
                  .build());
          PropertyDAO.from(stored, tableId, Constants.TABLE).forEach(session::persist);
          return null;
        },
        "Failed to seed table",
        /* readOnly= */ false);
  }

  private static Map<String, String> properties(TableRepository tables) {
    return tables.loadTableForDelta("c", "s", "t").getMetadata().getProperties();
  }
}
