package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.delta.model.DeltaAssertTableUUID;
import io.unitycatalog.server.delta.model.DeltaSetPropertiesUpdate;
import io.unitycatalog.server.delta.model.DeltaUpdateTableRequest;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CatalogInfo;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.CreateStagingTable;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.Dependency;
import io.unitycatalog.server.model.DependencyList;
import io.unitycatalog.server.model.SchemaInfo;
import io.unitycatalog.server.model.StagingTableInfo;
import io.unitycatalog.server.model.TableDependency;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.UpdateTable;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.dao.DependencyDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.nio.file.Path;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.tuple.Pair;
import org.hibernate.Session;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TableRepositoryTest {
  private static final String SOURCE = "c.s.source";
  private static final String VIEW = "c.s.v";
  private static final List<ColumnInfo> COLUMNS =
      List.of(
          new ColumnInfo()
              .name("id")
              .typeName(ColumnTypeName.INT)
              .typeText("int")
              .typeJson("{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}")
              .nullable(true)
              .position(0));

  @TempDatabase private TestDatabase testDatabase;
  @TempDir private Path tempDir;

  private ServerProperties serverProperties;
  private Repositories repositories;
  private SafeCloseable requestContext;

  @BeforeEach
  void setUp() {
    requestContext = ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push();
    serverProperties = new ServerProperties(new Properties());
    repositories = new Repositories(testDatabase.sessionFactory(), serverProperties);
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    repositories.getCatalogRepository().addCatalog(new CreateCatalog().name("c"));
    repositories.getSchemaRepository().createSchema(new CreateSchema().catalogName("c").name("s"));
    TableRepository tables = repositories.getTableRepository();
    tables.createTable(
        new CreateTable()
            .catalogName("c")
            .schemaName("s")
            .name("source")
            .tableType(TableType.EXTERNAL)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(tempDir.resolve("source").toUri().toString())
            .columns(COLUMNS));
    tables.createTable(
        new CreateTable()
            .catalogName("c")
            .schemaName("s")
            .name("v")
            .tableType(TableType.VIEW)
            .viewDefinition("SELECT id FROM " + SOURCE)
            .viewDependencies(
                new DependencyList()
                    .dependencies(
                        List.of(
                            new Dependency().table(new TableDependency().tableFullName(SOURCE)))))
            .columns(COLUMNS));
  }

  @AfterEach
  void tearDown() {
    requestContext.close();
  }

  /**
   * A staging table ID resolves to its catalog and schema while it is uncommitted and while the
   * table created from it exists, but not once that table is dropped.
   */
  @Test
  void stagingTableIdResolvesOnlyWhileItsTableExists() {
    CatalogInfo catalog =
        repositories
            .getCatalogRepository()
            .addCatalog(
                new CreateCatalog().name("m").storageRoot(tempDir.resolve("m").toUri().toString()));
    SchemaInfo schema =
        repositories
            .getSchemaRepository()
            .createSchema(new CreateSchema().catalogName("m").name("s"));
    StagingTableInfo staging =
        repositories
            .getStagingTableRepository()
            .createStagingTable(
                new CreateStagingTable().catalogName("m").schemaName("s").name("t"),
                StorageLimits.Extent.MANAGED_DELTA_TABLE);
    UUID id = UUID.fromString(staging.getId());
    Pair<UUID, UUID> catalogAndSchemaIds =
        Pair.of(UUID.fromString(catalog.getId()), UUID.fromString(schema.getSchemaId()));
    TableRepository tables = repositories.getTableRepository();
    assertThat(tables.getCatalogSchemaIdsByTableOrStagingTableId(id))
        .isEqualTo(catalogAndSchemaIds);

    tables.createTable(
        new CreateTable()
            .catalogName("m")
            .schemaName("s")
            .name("t")
            .tableType(TableType.MANAGED)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(staging.getStagingLocation())
            .properties(Map.of(TableProperties.UC_TABLE_ID, staging.getId()))
            .columns(COLUMNS));
    assertThat(tables.getCatalogSchemaIdsByTableOrStagingTableId(id))
        .isEqualTo(catalogAndSchemaIds);

    tables.deleteTable("m.s.t");
    assertThatThrownBy(() -> tables.getCatalogSchemaIdsByTableOrStagingTableId(id))
        .isInstanceOf(BaseException.class)
        .hasMessage("Neither table nor staging table found with id: " + id)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.TABLE_NOT_FOUND);
  }

  /**
   * A replace that commits after getTable read the view row, and before it read the dependencies,
   * does not mix the old definition with the new dependencies.
   */
  @Test
  void getTableReadsOneSnapshotDuringAViewReplace() throws Exception {
    CountDownLatch paused = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    DependencyRepository dependencies = spy(repositories.getDependencyRepository());
    doAnswer(
            invocation -> {
              paused.countDown();
              assertThat(resume.await(30, TimeUnit.SECONDS)).isTrue();
              return invocation.callRealMethod();
            })
        .when(dependencies)
        .getDependencies(
            any(Session.class), any(UUID.class), any(DependencyDAO.DependentType.class));
    Repositories pausing = spy(repositories);
    doReturn(dependencies).when(pausing).getDependencyRepository();
    TableRepository pausedTables =
        new TableRepository(
            pausing, testDatabase.sessionFactory(), serverProperties, UnityCatalogMetrics.noop());

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<TableInfo> read = executor.submit(() -> pausedTables.getTable(VIEW));
      assertThat(paused.await(30, TimeUnit.SECONDS)).isTrue();
      // A new definition without dependencies stores none.
      repositories
          .getTableRepository()
          .updateTable(VIEW, new UpdateTable().viewDefinition("SELECT 1 AS id"), true, () -> {});
      resume.countDown();

      TableInfo view = read.get(30, TimeUnit.SECONDS);
      assertThat(view.getViewDefinition()).isEqualTo("SELECT id FROM " + SOURCE);
      assertThat(view.getViewDependencies().getDependencies())
          .extracting(dependency -> dependency.getTable().getTableFullName())
          .containsExactly(SOURCE);
    } finally {
      resume.countDown();
      executor.shutdownNow();
    }
  }

  /**
   * Each change stores a later updated_at than the stored one, also when the clock is behind it.
   */
  @Test
  void everyChangeAdvancesUpdatedAt() {
    TableRepository tables = repositories.getTableRepository();
    UUID sourceId = UUID.fromString(tables.getTable(SOURCE).getTableId());
    assertAdvancesUpdatedAt(
        VIEW,
        VIEW,
        () -> tables.updateTable(VIEW, new UpdateTable().comment("changed"), true, () -> {}));
    assertAdvancesUpdatedAt(
        SOURCE,
        SOURCE,
        () ->
            tables.updateTableForDelta(
                "c",
                "s",
                "source",
                new DeltaUpdateTableRequest()
                    .addRequirementsItem(new DeltaAssertTableUUID().uuid(sourceId))
                    .addUpdatesItem(new DeltaSetPropertiesUpdate().updates(Map.of("k", "v")))));
    assertAdvancesUpdatedAt(
        SOURCE, "c.s.renamed", () -> tables.renameTable("c", "s", "source", "renamed"));

    setTableColumn("c.s.renamed", "dataSourceFormat", DataSourceFormat.ICEBERG.toString());
    assertAdvancesUpdatedAt(
        "c.s.renamed",
        "c.s.renamed",
        () ->
            tables.commitIcebergTable(
                "c",
                "s",
                "renamed",
                /* expectedMetadataLocation= */ null,
                NormalizedURL.from(tempDir.resolve("v1.metadata.json").toUri()),
                COLUMNS,
                Map.of()));
  }

  /** A recreated view has another etag than the dropped one, also with the same updated_at. */
  @Test
  void staleConditionalUpdateDoesNotModifyRecreatedView() {
    TableRepository tables = repositories.getTableRepository();
    TableInfo read = tables.getTable(VIEW);
    tables.deleteTable(VIEW);
    tables.createTable(
        new CreateTable()
            .catalogName("c")
            .schemaName("s")
            .name("v")
            .tableType(TableType.VIEW)
            .viewDefinition(read.getViewDefinition())
            .viewDependencies(read.getViewDependencies())
            .columns(COLUMNS));
    setTableColumn(VIEW, "updatedAt", new Date(read.getUpdatedAt()));
    TableInfo recreated = tables.getTable(VIEW);
    assertThat(recreated.getUpdatedAt()).isEqualTo(read.getUpdatedAt());

    UpdateTable stale = new UpdateTable().comment("stale").expectedEtag(read.getEtag());
    assertThatThrownBy(() -> tables.updateTable(VIEW, stale, true, () -> {}))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UPDATE_REQUIREMENT_CONFLICT));
    assertThat(tables.getTable(VIEW)).isEqualTo(recreated);
  }

  /** A row written without updated_at also has an etag, and an update changes it. */
  @Test
  void conditionalUpdateOfViewWithoutUpdatedAt() {
    TableRepository tables = repositories.getTableRepository();
    setTableColumn(VIEW, "updatedAt", null);
    String etag = tables.getTable(VIEW).getEtag();

    UpdateTable update = new UpdateTable().comment("changed").expectedEtag(etag);
    assertThat(tables.updateTable(VIEW, update, true, () -> {}).getEtag())
        .isNotNull()
        .isNotEqualTo(etag);
  }

  private void assertAdvancesUpdatedAt(String name, String nameAfter, Runnable change) {
    long stored = System.currentTimeMillis() + TimeUnit.HOURS.toMillis(1);
    setTableColumn(name, "updatedAt", new Date(stored));
    change.run();
    assertThat(repositories.getTableRepository().getTable(nameAfter).getUpdatedAt())
        .isEqualTo(stored + 1);
  }

  private void setTableColumn(String name, String attribute, Object value) {
    UUID id = UUID.fromString(repositories.getTableRepository().getTable(name).getTableId());
    TransactionManager.executeWithTransaction(
        testDatabase.sessionFactory(),
        session -> {
          TestDatabase.setColumn(session, TableInfoDAO.class, id, attribute, value);
          return null;
        },
        "Failed to set " + attribute,
        /* readOnly= */ false);
  }

  /** A commit that fails after the view writes, in the ownership hook, rolls all of them back. */
  @Test
  void failedCommitRollsBackViewChanges() {
    repositories
        .getUserRepository()
        .createUser(CreateUser.builder().name("new").email("new@example.com").active(true).build());
    TableRepository tables = repositories.getTableRepository();
    TableInfo before = tables.getTable(VIEW);
    UpdateTable update =
        new UpdateTable()
            .owner("new@example.com")
            .comment("changed")
            .properties(Map.of("k", "v"))
            .viewDefinition("SELECT 1 AS id");

    assertThatThrownBy(
            () ->
                tables.updateTable(
                    VIEW,
                    update,
                    /* canTransferViewToRecipient= */ true,
                    () -> {
                      throw new IllegalStateException("commit failed");
                    }))
        .isInstanceOf(RuntimeException.class);
    assertThat(tables.getTable(VIEW)).isEqualTo(before);
  }
}
