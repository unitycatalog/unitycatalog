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
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.Dependency;
import io.unitycatalog.server.model.DependencyList;
import io.unitycatalog.server.model.TableDependency;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.UpdateTable;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.dao.DependencyDAO;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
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
            .storageLocation(tempDir.toUri().toString())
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
