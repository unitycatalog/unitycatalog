package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import com.google.common.util.concurrent.Uninterruptibles;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.UpdateTable;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Concurrent creates and renames in one schema can't both claim a table name. {@code uc_tables} has
 * no unique constraint on the name, so the schema row lock that each takes before its name check is
 * what keeps a second row from being written.
 */
class TableNameRaceTest {
  private static final String CATALOG = "cat";
  private static final String SCHEMA = "sch";

  @TempDatabase private TestDatabase testDatabase;

  private final ServerProperties serverProperties = new ServerProperties(new Properties());
  private Repositories repositories;

  @BeforeEach
  void setUp() throws Exception {
    repositories = new Repositories(testDatabase.sessionFactory(), serverProperties);
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    inRequest(
        HttpMethod.POST,
        () -> {
          repositories.getCatalogRepository().addCatalog(new CreateCatalog().name(CATALOG));
          repositories
              .getSchemaRepository()
              .createSchema(new CreateSchema().name(SCHEMA).catalogName(CATALOG));
          return createView(repositories.getTableRepository(), "src");
        });
  }

  /**
   * A create or rename that checks the name {@code t} while a create of {@code t} is not yet
   * committed waits for that create, then is refused, and {@code t} names one table.
   */
  @ParameterizedTest
  @ValueSource(strings = {"create", "rename", "updateTable"})
  void changeRacingACreateOfTheSameNameIsRefused(String change) throws Exception {
    CountDownLatch paused = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    // Holds the create after it added its table to the session, before it commits.
    OwnershipRepository ownership = spy(repositories.getOwnershipRepository());
    doAnswer(
            invocation -> {
              paused.countDown();
              assertThat(resume.await(30, TimeUnit.SECONDS)).isTrue();
              return invocation.callRealMethod();
            })
        .when(ownership)
        .initializeOwner(any(Session.class), any(UUID.class), any(), any(UUID.class));
    Repositories pausing = spy(repositories);
    doReturn(ownership).when(pausing).getOwnershipRepository();
    TableRepository pausedTables =
        new TableRepository(
            pausing, testDatabase.sessionFactory(), serverProperties, UnityCatalogMetrics.noop());
    // Waits for the paused create well past any slow runner, rather than H2's short default.
    Callable<Object> racingChange = racingChange(change, tablesWithLockTimeout(30_000));

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<Object> first =
          executor.submit(() -> inRequest(HttpMethod.POST, () -> createView(pausedTables, "t")));
      assertThat(paused.await(30, TimeUnit.SECONDS)).isTrue();
      Future<Object> racing = executor.submit(racingChange);
      testDatabase.awaitLockWaitOrDone(racing);
      resume.countDown();

      first.get(30, TimeUnit.SECONDS);
      assertThatThrownBy(() -> racing.get(30, TimeUnit.SECONDS))
          .cause()
          .isInstanceOf(BaseException.class)
          .hasMessageContaining("Table already exists")
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.TABLE_ALREADY_EXISTS);
      assertThat(tableNames()).containsExactlyInAnyOrder("src", "t");
    } finally {
      resume.countDown();
      executor.shutdownNow();
    }
  }

  /**
   * A create or rename that waits for the schema lock while the schema is renamed is refused,
   * rather than writing a table into the renamed schema.
   */
  @ParameterizedTest
  @ValueSource(strings = {"create", "rename", "updateTable"})
  void changeWaitingForASchemaRenameIsRefused(String change) throws Exception {
    UUID schemaId = repositories.getSchemaRepository().getSchemaIdOrThrow(CATALOG, SCHEMA);
    Callable<Object> racing = racingChange(change, tablesWithLockTimeout(30_000));
    assertThatThrownBy(
            () ->
                testDatabase.runBlockedByHeldWrite(
                    s ->
                        TestDatabase.setColumn(s, SchemaInfoDAO.class, schemaId, "name", "renamed"),
                    racing))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.SCHEMA_NOT_FOUND);
    assertThat(tableNames()).containsExactly("src");
  }

  /** A rename that waits for a drop of its table finds no table. */
  @ParameterizedTest
  @ValueSource(strings = {"rename", "updateTable"})
  void renameWaitingForADropIsNotFound(String change) throws Exception {
    UUID schemaId = repositories.getSchemaRepository().getSchemaIdOrThrow(CATALOG, SCHEMA);
    Callable<Object> racing = racingChange(change, tablesWithLockTimeout(30_000));
    assertThatThrownBy(
            () ->
                testDatabase.runBlockedByHeldWrite(
                    s -> repositories.getTableRepository().deleteTable(s, schemaId, "src"), racing))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.TABLE_NOT_FOUND);
    assertThat(tableNames()).isEmpty();
  }

  /**
   * A conditional owner change that waits for another one compares its expected time with the
   * committed row, so it is refused rather than overwriting that change.
   */
  @Test
  void conditionalOwnerChangeWaitingForAnotherIsRefused() throws Exception {
    for (String email : List.of("a@example.com", "b@example.com")) {
      repositories
          .getUserRepository()
          .createUser(CreateUser.builder().name(email).email(email).active(true).build());
    }
    String fullName = CATALOG + "." + SCHEMA + ".src";
    long expected = repositories.getTableRepository().getTable(fullName).getUpdatedAt();
    CountDownLatch paused = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    TableRepository tables = tablesWithLockTimeout(30_000);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<TableInfo> first =
          executor.submit(
              () ->
                  changeOwner(
                      tables,
                      "a@example.com",
                      expected,
                      () -> {
                        paused.countDown();
                        Uninterruptibles.awaitUninterruptibly(resume, 30, TimeUnit.SECONDS);
                      }));
      assertThat(paused.await(30, TimeUnit.SECONDS)).isTrue();
      Future<TableInfo> second =
          executor.submit(() -> changeOwner(tables, "b@example.com", expected, () -> {}));
      testDatabase.awaitLockWaitOrDone(second);
      resume.countDown();

      first.get(30, TimeUnit.SECONDS);
      assertThatThrownBy(() -> second.get(30, TimeUnit.SECONDS))
          .cause()
          .isInstanceOf(BaseException.class)
          .extracting(e -> ((BaseException) e).getErrorCode())
          .isEqualTo(ErrorCode.UPDATE_REQUIREMENT_CONFLICT);
      assertThat(repositories.getTableRepository().getTable(fullName).getOwner())
          .isEqualTo("a@example.com");
    } finally {
      resume.countDown();
      executor.shutdownNow();
    }
  }

  private static TableInfo changeOwner(
      TableRepository tables, String owner, long expectedUpdatedAt, Runnable beforeCommit)
      throws Exception {
    return inRequest(
        HttpMethod.PATCH,
        () ->
            tables.updateTable(
                CATALOG + "." + SCHEMA + ".src",
                new UpdateTable().owner(owner).expectedUpdatedAt(expectedUpdatedAt),
                /* canTransferViewToRecipient= */ true,
                beforeCommit));
  }

  /** Creates {@code t}, or renames {@code src} to {@code t}, in a request. */
  private static Callable<Object> racingChange(String change, TableRepository tables) {
    return switch (change) {
      case "create" -> () -> inRequest(HttpMethod.POST, () -> createView(tables, "t"));
      case "rename" ->
          () ->
              inRequest(
                  HttpMethod.POST,
                  () -> {
                    tables.renameTable(CATALOG, SCHEMA, "src", "t");
                    return null;
                  });
      case "updateTable" ->
          () ->
              inRequest(
                  HttpMethod.PATCH,
                  () ->
                      tables.updateTable(
                          CATALOG + "." + SCHEMA + ".src",
                          new UpdateTable().newName("t"),
                          /* canTransferViewToRecipient= */ true,
                          () -> {}));
      default -> throw new IllegalArgumentException("Unknown change: " + change);
    };
  }

  private List<String> tableNames() {
    try (Session session = testDatabase.sessionFactory().openSession()) {
      return session.createSelectionQuery("SELECT name FROM TableInfoDAO", String.class).list();
    }
  }

  private TableRepository tablesWithLockTimeout(int millis) {
    Properties properties = testDatabase.hibernatePropertiesWithLockTimeout(millis);
    return new TableRepository(
        repositories,
        testDatabase.openHibernateConfigurator(properties).getSessionFactory(),
        serverProperties,
        UnityCatalogMetrics.noop());
  }

  private static Object createView(TableRepository tables, String name) {
    return tables.createTable(
        new CreateTable()
            .name(name)
            .catalogName(CATALOG)
            .schemaName(SCHEMA)
            .tableType(TableType.VIEW)
            .viewDefinition("SELECT 1 AS c")
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("c")
                        .typeName(ColumnTypeName.INT)
                        .typeText("int")
                        .typeJson(
                            "{\"name\":\"c\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}")
                        .position(0)
                        .nullable(true))));
  }

  private static <T> T inRequest(HttpMethod method, Callable<T> call) throws Exception {
    try (SafeCloseable ignored = ServiceRequestContext.of(HttpRequest.of(method, "/")).push()) {
      return call.call();
    }
  }
}
