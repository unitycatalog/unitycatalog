package io.unitycatalog.server.auth;

import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.zaxxer.hikari.HikariDataSource;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.io.StringWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.WriterAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class JCasbinAuthorizerTest {
  private UnityCatalogAuthorizer authenticator;
  private HibernateConfigurator hibernateConfigurator;
  private ServerProperties serverProperties;
  @TempDatabase private TestDatabase testDatabase;

  @BeforeEach
  void setUp() throws Exception {
    Properties properties = new Properties();
    properties.setProperty(Property.SERVER_ENV.getKey(), "test");
    // Single-instance tests do not need background polling.
    properties.setProperty(Property.POLICY_REFRESH_ENABLED.getKey(), "false");
    serverProperties = new ServerProperties(properties);
    hibernateConfigurator = testDatabase.hibernateConfigurator();
    authenticator = new JCasbinAuthorizer(hibernateConfigurator, serverProperties);
  }

  @AfterEach
  void tearDown() {
    if (authenticator instanceof AutoCloseable closeable) {
      try {
        closeable.close();
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Test
  void casbinCheckoutEnablesAutocommitWithoutChangingThePoolDefault() throws Exception {
    assertThat(hibernateConfigurator.getDataSource().isAutoCommit()).isFalse();
    try (Connection casbin =
            JCasbinAuthorizer.autocommitOnCheckout(hibernateConfigurator.getDataSource())
                .getConnection();
        Connection hibernate = hibernateConfigurator.getDataSource().getConnection()) {
      assertThat(casbin.getAutoCommit()).isTrue();
      assertThat(hibernate.getAutoCommit()).isFalse();
    }
  }

  @Test
  void testGrantAuthorization() {
    UUID principal = UUID.randomUUID();
    UUID resource = UUID.randomUUID();
    Privileges action = Privileges.CREATE_CATALOG;

    authenticator.grantAuthorization(principal, resource, action);
    assertThat(authenticator.authorize(principal, METASTORE, resource, action)).isTrue();
  }

  @Test
  void startupIndexesExistingOwnerPolicies() throws Exception {
    UUID principal = UUID.randomUUID();
    UUID resource = UUID.randomUUID();
    authenticator.grantAuthorization(principal, resource, Privileges.OWNER);
    dropOwnerLookupIndex();
    Properties properties = new Properties();
    properties.setProperty(Property.SERVER_ENV.getKey(), "test");
    properties.setProperty(Property.POLICY_REFRESH_ENABLED.getKey(), "false");
    try (JCasbinAuthorizer restarted =
        new JCasbinAuthorizer(hibernateConfigurator, new ServerProperties(properties))) {
      assertThat(restarted.listAuthorizations(principal, resource))
          .containsExactly(Privileges.OWNER);
    }
    // Dropping the index proves that startup recreated it on the existing policy table.
    dropOwnerLookupIndex();
  }

  @Test
  void simultaneousStartupCreatesLookupIndex() throws Exception {
    UUID principal = UUID.randomUUID();
    UUID resource = UUID.randomUUID();
    authenticator.grantAuthorization(principal, resource, Privileges.OWNER);
    dropOwnerLookupIndex();
    CountDownLatch creators = new CountDownLatch(2);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try (Connection firstConnection = hibernateConfigurator.getDataSource().getConnection();
        Connection secondConnection = hibernateConfigurator.getDataSource().getConnection()) {
      List<Connection> checkouts = new ArrayList<>();
      for (Connection realConnection : List.of(firstConnection, secondConnection)) {
        Connection connection = mock(Connection.class, delegatesTo(realConnection));
        doAnswer(
                createStatement -> {
                  Statement realStatement = realConnection.createStatement();
                  Statement statement = mock(Statement.class, delegatesTo(realStatement));
                  doAnswer(
                          createIndex -> {
                            creators.countDown();
                            if (!creators.await(10, TimeUnit.SECONDS)) {
                              throw new SQLException("Concurrent index creation did not start");
                            }
                            return realStatement.executeUpdate(createIndex.getArgument(0));
                          })
                      .when(statement)
                      .executeUpdate(
                          "CREATE INDEX idx_casbin_rule_resource ON casbin_rule (ptype, v1, v2)");
                  return statement;
                })
            .when(connection)
            .createStatement();
        checkouts.add(connection);
      }
      HikariDataSource dataSource = mock(HikariDataSource.class);
      doReturn(checkouts.get(0), checkouts.get(1)).when(dataSource).getConnection();
      HibernateConfigurator config =
          mock(HibernateConfigurator.class, delegatesTo(hibernateConfigurator));
      doReturn(dataSource).when(config).getDataSource();
      Callable<Void> start =
          () -> {
            try (JCasbinAuthorizer instance = new JCasbinAuthorizer(config, serverProperties)) {
              assertThat(instance.listAuthorizations(principal, resource))
                  .containsExactly(Privileges.OWNER);
            }
            return null;
          };
      var first = executor.submit(start);
      var second = executor.submit(start);
      first.get(20, TimeUnit.SECONDS);
      second.get(20, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void failedIndexSetupWarnsAndKeepsStarting(boolean recheckFails) throws Exception {
    UUID principal = UUID.randomUUID();
    UUID resource = UUID.randomUUID();
    authenticator.grantAuthorization(principal, resource, Privileges.OWNER);
    dropOwnerLookupIndex();
    SQLException indexError = new SQLException("index creation denied");
    SQLException recheckError = new SQLException("index metadata recheck failed");
    AtomicBoolean createFailed = new AtomicBoolean();
    StringWriter warnings = new StringWriter();
    WriterAppender appender =
        WriterAppender.newBuilder()
            .setName("JCasbinAuthorizerTest")
            .setLayout(PatternLayout.newBuilder().setPattern("%level %msg%n%throwable").build())
            .setTarget(warnings)
            .build();
    Logger logger = (Logger) LogManager.getLogger(JCasbinAuthorizer.class);
    Level previousLevel = logger.getLevel();
    appender.start();
    try (Connection realConnection = hibernateConfigurator.getDataSource().getConnection()) {
      Configurator.setLevel(logger.getName(), Level.WARN);
      logger.addAppender(appender);
      Connection connection = mock(Connection.class, delegatesTo(realConnection));
      doAnswer(
              invocation -> {
                Statement statement =
                    mock(Statement.class, delegatesTo(realConnection.createStatement()));
                doAnswer(
                        create -> {
                          createFailed.set(true);
                          throw indexError;
                        })
                    .when(statement)
                    .executeUpdate(
                        "CREATE INDEX idx_casbin_rule_resource ON casbin_rule (ptype, v1, v2)");
                return statement;
              })
          .when(connection)
          .createStatement();
      if (recheckFails) {
        doAnswer(
                invocation -> {
                  if (createFailed.get()) {
                    throw recheckError;
                  }
                  return realConnection.getMetaData();
                })
            .when(connection)
            .getMetaData();
      }
      HikariDataSource dataSource = mock(HikariDataSource.class);
      doReturn(connection).when(dataSource).getConnection();
      HibernateConfigurator config =
          mock(HibernateConfigurator.class, delegatesTo(hibernateConfigurator));
      doReturn(dataSource).when(config).getDataSource();

      try (JCasbinAuthorizer restarted = new JCasbinAuthorizer(config, serverProperties)) {
        assertThat(restarted.listAuthorizations(principal, resource))
            .containsExactly(Privileges.OWNER);
        assertThat(restarted.authorize(UUID.randomUUID(), METASTORE, resource, Privileges.OWNER))
            .isFalse();
        verify(connection, never()).close();
        assertThat(realConnection.isClosed()).isFalse();
      }
      verify(connection).close();
      assertThat(realConnection.isClosed()).isTrue();
      assertThat(warnings.toString())
          .contains(
              "WARN Could not verify or create the permission lookup index",
              "Ownership transfers may block unrelated grants and revokes",
              "CREATE INDEX idx_casbin_rule_resource ON casbin_rule (ptype, v1, v2)",
              indexError.getMessage());
      assertThat(indexError.getSuppressed())
          .containsExactly(recheckFails ? new Throwable[] {recheckError} : new Throwable[0]);
      if (recheckFails) {
        assertThat(warnings.toString()).contains(recheckError.getMessage());
      }
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previousLevel);
      appender.stop();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void failedPolicyTableSetupClosesConnectionAndPreservesError(boolean closeFails)
      throws Exception {
    SQLException setupError = new SQLException("policy table setup failed");
    SQLException closeError = new SQLException("connection close failed");
    try (Connection realConnection = hibernateConfigurator.getDataSource().getConnection()) {
      Connection connection = mock(Connection.class, delegatesTo(realConnection));
      doThrow(setupError).when(connection).createStatement();
      doAnswer(
              invocation -> {
                realConnection.close();
                if (closeFails) {
                  throw closeError;
                }
                return null;
              })
          .when(connection)
          .close();
      HikariDataSource dataSource =
          mock(HikariDataSource.class, delegatesTo(hibernateConfigurator.getDataSource()));
      doReturn(connection).when(dataSource).getConnection();
      HibernateConfigurator config =
          mock(HibernateConfigurator.class, delegatesTo(hibernateConfigurator));
      doReturn(dataSource).when(config).getDataSource();

      assertThatThrownBy(() -> new JCasbinAuthorizer(config, serverProperties))
          .isSameAs(setupError);
      verify(connection).close();
      assertThat(realConnection.isClosed()).isTrue();
      assertThat(setupError.getSuppressed())
          .containsExactly(closeFails ? new Throwable[] {closeError} : new Throwable[0]);
    }
  }

  @Test
  void loadsOnlyCommittedCreationPoliciesWithoutWritingThem() {
    UUID resource = UUID.randomUUID();
    UUID parent = UUID.randomUUID();
    UUID previousOwner = UUID.randomUUID();
    UUID currentOwner = UUID.randomUUID();
    UUID otherResource = UUID.randomUUID();
    SessionFactory sessionFactory = hibernateConfigurator.getSessionFactory();
    authenticator.grantAuthorization(previousOwner, resource, Privileges.READ_METADATA);
    sessionFactory.inTransaction(
        session -> {
          JCasbinAuthorizer.replaceOwner(session, resource, previousOwner);
          JCasbinAuthorizer.replaceOwner(session, resource, currentOwner);
          JCasbinAuthorizer.replaceOwner(session, otherResource, previousOwner);
          JCasbinAuthorizer.addHierarchyChild(session, parent, resource);
          JCasbinAuthorizer.addHierarchyChild(session, UUID.randomUUID(), otherResource);
        });
    List<Long> storedIds =
        sessionFactory.fromSession(
            session ->
                session
                    .createNativeQuery("SELECT id FROM casbin_rule ORDER BY id", Long.class)
                    .getResultList());

    assertThat(authenticator.getHierarchyParent(resource)).isNull();
    authenticator.loadOwner(resource);
    authenticator.loadOwner(UUID.randomUUID());

    assertThat(authenticator.getHierarchyParent(resource)).isEqualTo(parent);
    assertThat(authenticator.getHierarchyParent(otherResource)).isNull();
    assertThat(authenticator.addHierarchyChild(parent, resource)).isFalse();
    assertThat(authenticator.listAuthorizations(currentOwner, resource))
        .containsExactly(Privileges.OWNER);
    assertThat(authenticator.listAuthorizations(previousOwner, resource))
        .containsExactly(Privileges.READ_METADATA);
    assertThat(authenticator.listAuthorizations(previousOwner, otherResource)).isEmpty();
    List<Long> actualIds =
        sessionFactory.fromSession(
            session ->
                session
                    .createNativeQuery("SELECT id FROM casbin_rule ORDER BY id", Long.class)
                    .getResultList());
    assertThat(actualIds).containsExactlyElementsOf(storedIds);

    authenticator.grantAuthorization(currentOwner, resource, Privileges.SELECT);
    List<String> storedPrivileges =
        sessionFactory.fromSession(
            session ->
                session
                    .createNativeQuery(
                        "SELECT v2 FROM casbin_rule WHERE v0 = :principal AND v1 = :resource",
                        String.class)
                    .setParameter("principal", currentOwner.toString())
                    .setParameter("resource", resource.toString())
                    .getResultList());
    assertThat(storedPrivileges).containsExactlyInAnyOrder("OWNER", "SELECT");
  }

  /** After an ownership change, the load replaces the owner the live policy still names. */
  @Test
  void loadOwnerReplacesTheOwnerInTheLivePolicy() {
    UUID resource = UUID.randomUUID();
    UUID previousOwner = UUID.randomUUID();
    UUID currentOwner = UUID.randomUUID();
    SessionFactory sessionFactory = hibernateConfigurator.getSessionFactory();
    sessionFactory.inTransaction(
        session -> JCasbinAuthorizer.replaceOwner(session, resource, previousOwner));
    authenticator.loadOwner(resource);
    authenticator.grantAuthorization(previousOwner, resource, Privileges.SELECT);
    assertThat(authenticator.listAuthorizations(previousOwner, resource))
        .containsExactlyInAnyOrder(Privileges.OWNER, Privileges.SELECT);
    sessionFactory.inTransaction(
        session -> JCasbinAuthorizer.replaceOwner(session, resource, currentOwner));
    List<Long> storedIds = storedPolicyIds();

    authenticator.loadOwner(resource);

    assertThat(authenticator.listAuthorizations(currentOwner, resource))
        .containsExactly(Privileges.OWNER);
    // The previous owner keeps what it was granted besides.
    assertThat(authenticator.listAuthorizations(previousOwner, resource))
        .containsExactly(Privileges.SELECT);
    // The load writes nothing.
    assertThat(storedPolicyIds()).containsExactlyElementsOf(storedIds);
  }

  /** A failed read of the saved owner leaves the resource without an owner, not with the last. */
  @Test
  void loadOwnerLeavesNoOwnerWhenTheSavedOneCannotBeRead() {
    UUID resource = UUID.randomUUID();
    UUID previousOwner = UUID.randomUUID();
    UUID currentOwner = UUID.randomUUID();
    SessionFactory sessionFactory = hibernateConfigurator.getSessionFactory();
    sessionFactory.inTransaction(
        session -> JCasbinAuthorizer.replaceOwner(session, resource, previousOwner));
    authenticator.loadOwner(resource);
    sessionFactory.inTransaction(
        session -> JCasbinAuthorizer.replaceOwner(session, resource, currentOwner));
    sessionFactory.inTransaction(
        session ->
            session
                .createNativeMutationQuery("ALTER TABLE casbin_rule RENAME TO unavailable_policy")
                .executeUpdate());
    try {
      assertThatThrownBy(() -> authenticator.loadOwner(resource))
          .isInstanceOfSatisfying(
              BaseException.class,
              exception -> assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));

      assertThat(authenticator.authorize(previousOwner, SCHEMA, resource, Privileges.OWNER))
          .isFalse();
    } finally {
      sessionFactory.inTransaction(
          session ->
              session
                  .createNativeMutationQuery("ALTER TABLE unavailable_policy RENAME TO casbin_rule")
                  .executeUpdate());
    }
    // The reload that the failure asks for loads the saved owner.
    assertThat(authenticator.refreshAuthorizations(System.nanoTime())).isTrue();
    assertThat(authenticator.listAuthorizations(resource))
        .isEqualTo(Map.of(currentOwner, List.of(Privileges.OWNER)));
  }

  /**
   * The owner loaded after an ownership change is the new owner, also while the owners of other
   * resources change. On H2 2.2.224 a query that is run again can get the result of a run that
   * overlapped a commit, without that commit, and a reload of the whole policy is the same query
   * after every change.
   */
  @Test
  void loadOwnerIsNotMisledByOwnershipChangesOfOtherResources() throws Exception {
    SessionFactory sessionFactory = hibernateConfigurator.getSessionFactory();
    Callable<Void> ownerChanges =
        () -> {
          UUID resource = UUID.randomUUID();
          for (int change = 0; change < 500; change++) {
            UUID owner = UUID.randomUUID();
            // At READ COMMITTED, as ownership changes run, MySQL takes no gap locks here.
            TransactionManager.executeWithTransaction(
                sessionFactory,
                session -> JCasbinAuthorizer.replaceOwner(session, resource, owner),
                "Failed to change the owner",
                /* readOnly= */ false,
                Optional.of(Connection.TRANSACTION_READ_COMMITTED));
            authenticator.loadOwner(resource);
            assertThat(authenticator.listAuthorizations(resource))
                .as("change %s", change)
                .isEqualTo(Map.of(owner, List.of(Privileges.OWNER)));
          }
          return null;
        };
    ExecutorService requests = Executors.newFixedThreadPool(2);
    try {
      for (Future<Void> request : requests.invokeAll(List.of(ownerChanges, ownerChanges))) {
        request.get();
      }
    } finally {
      requests.shutdownNow();
    }
  }

  private List<Long> storedPolicyIds() {
    return hibernateConfigurator
        .getSessionFactory()
        .fromSession(
            session ->
                session
                    .createNativeQuery("SELECT id FROM casbin_rule ORDER BY id", Long.class)
                    .getResultList());
  }

  @Test
  void testRevokeAuthorization() {
    UUID principal = UUID.randomUUID();
    UUID resource = UUID.randomUUID();
    Privileges action = Privileges.CREATE_CATALOG;

    authenticator.grantAuthorization(principal, resource, action);
    assertThat(authenticator.authorize(principal, METASTORE, resource, action)).isTrue();
    authenticator.revokeAuthorization(principal, resource, action);
    assertThat(authenticator.authorize(principal, METASTORE, resource, action)).isFalse();
  }

  @Test
  void testClearAuthorizationsForPrincipal() {
    UUID principal = UUID.randomUUID();
    UUID principal2 = UUID.randomUUID();
    UUID resource = UUID.randomUUID();
    Privileges action = Privileges.CREATE_CATALOG;

    authenticator.grantAuthorization(principal, resource, action);
    authenticator.grantAuthorization(principal2, resource, action);
    assertThat(authenticator.authorize(principal, METASTORE, resource, action)).isTrue();
    assertThat(authenticator.authorize(principal2, METASTORE, resource, action)).isTrue();

    authenticator.clearAuthorizationsForPrincipal(principal);
    assertThat(authenticator.authorize(principal, METASTORE, resource, action)).isFalse();
    assertThat(authenticator.authorize(principal2, METASTORE, resource, action)).isTrue();

    authenticator.clearAuthorizationsForPrincipal(principal2);
    assertThat(authenticator.authorize(principal2, METASTORE, resource, action)).isFalse();
  }

  @Test
  void testAddHierarchyChild() {
    UUID principal = UUID.randomUUID();
    UUID catalog = UUID.randomUUID();
    UUID schema = UUID.randomUUID();
    Privileges action = Privileges.SELECT;

    authenticator.addHierarchyChild(catalog, schema);
    authenticator.grantAuthorization(principal, catalog, action);
    assertThat(authenticator.authorize(principal, SCHEMA, schema, action)).isTrue();
  }

  @Test
  void testRemoveHierarchyChild() {
    UUID principal = UUID.randomUUID();
    UUID catalog = UUID.randomUUID();
    UUID schema = UUID.randomUUID();
    Privileges action = Privileges.SELECT;

    authenticator.addHierarchyChild(catalog, schema);
    authenticator.grantAuthorization(principal, catalog, action);
    assertThat(authenticator.authorize(principal, SCHEMA, schema, action)).isTrue();
    authenticator.removeHierarchyChild(catalog, schema);
    assertThat(authenticator.authorize(principal, SCHEMA, schema, action)).isFalse();
  }

  @Test
  void testRemoveHierarchyChildren() {
    UUID principal = UUID.randomUUID();
    UUID catalog = UUID.randomUUID();
    UUID schema = UUID.randomUUID();
    Privileges action = Privileges.SELECT;

    authenticator.addHierarchyChild(catalog, schema);
    authenticator.grantAuthorization(principal, catalog, action);
    assertThat(authenticator.authorize(principal, SCHEMA, schema, action)).isTrue();
    authenticator.removeHierarchyChildren(catalog);
    assertThat(authenticator.authorize(principal, SCHEMA, schema, action)).isFalse();
  }

  @Test
  void testAuthorizeAny() {
    UUID principal = UUID.randomUUID();
    UUID resource = UUID.randomUUID();

    assertThat(
            authenticator.authorizeAny(
                principal, METASTORE, resource, Privileges.USE_CATALOG, Privileges.CREATE_CATALOG))
        .isFalse();
    authenticator.grantAuthorization(principal, resource, Privileges.USE_CATALOG);
    assertThat(
            authenticator.authorizeAny(
                principal, METASTORE, resource, Privileges.USE_CATALOG, Privileges.CREATE_CATALOG))
        .isTrue();
  }

  @Test
  void testAuthorizeAll() {
    UUID principal = UUID.randomUUID();
    UUID resource = UUID.randomUUID();

    assertThat(
            authenticator.authorizeAll(
                principal, METASTORE, resource, Privileges.USE_CATALOG, Privileges.CREATE_CATALOG))
        .isFalse();
    authenticator.grantAuthorization(principal, resource, Privileges.USE_CATALOG);
    assertThat(
            authenticator.authorizeAll(
                principal, METASTORE, resource, Privileges.USE_CATALOG, Privileges.CREATE_CATALOG))
        .isFalse();
    authenticator.grantAuthorization(principal, resource, Privileges.CREATE_CATALOG);
    assertThat(
            authenticator.authorizeAll(
                principal, METASTORE, resource, Privileges.USE_CATALOG, Privileges.CREATE_CATALOG))
        .isTrue();
  }

  @Test
  void testListAuthorizations() {
    UUID principal = UUID.randomUUID();
    UUID resource = UUID.randomUUID();
    List<Privileges> actions = Arrays.asList(Privileges.USE_CATALOG, Privileges.CREATE_CATALOG);

    assertThat(authenticator.listAuthorizations(principal, resource)).isEmpty();
    actions.forEach(action -> authenticator.grantAuthorization(principal, resource, action));
    List<Privileges> result = authenticator.listAuthorizations(principal, resource);
    assertThat(result).isEqualTo(actions);
  }

  @Test
  void testListAuthorizationsForAllUsers() {
    UUID principal = UUID.randomUUID();
    UUID principal2 = UUID.randomUUID();
    UUID resource = UUID.randomUUID();
    UUID resource2 = UUID.randomUUID();

    List<Privileges> actions = Arrays.asList(Privileges.USE_CATALOG, Privileges.CREATE_CATALOG);
    List<Privileges> actions2 = Arrays.asList(Privileges.CREATE_CATALOG, Privileges.SELECT);
    Map<UUID, List<Privileges>> empty = authenticator.listAuthorizations(resource);
    assertThat(empty).isEmpty();

    actions.forEach(action -> authenticator.grantAuthorization(principal, resource, action));
    actions.forEach(action -> authenticator.grantAuthorization(principal, resource2, action));
    actions2.forEach(action -> authenticator.grantAuthorization(principal2, resource, action));
    Map<UUID, List<Privileges>> expected = Map.of(principal, actions, principal2, actions2);
    assertThat(authenticator.listAuthorizations(resource)).isEqualTo(expected);
  }

  @Test
  void failedDeleteThrowsTheDatabaseError() throws Exception {
    UUID principal = UUID.randomUUID();
    UUID resource = UUID.randomUUID();
    authenticator.grantAuthorization(principal, resource, Privileges.OWNER);
    try (Connection connection = hibernateConfigurator.getDataSource().getConnection()) {
      connection.createStatement().execute("DROP TABLE casbin_rule");
      connection.commit();
    }
    // jdbc-adapter retries the delete, then throws an Error that wraps the SQLException.
    assertThatThrownBy(
            () -> authenticator.revokeAuthorization(principal, resource, Privileges.OWNER))
        .isInstanceOf(Error.class)
        .hasCauseInstanceOf(SQLException.class);
  }

  private void dropOwnerLookupIndex() throws SQLException {
    try (Connection connection = hibernateConfigurator.getDataSource().getConnection();
        Statement statement = connection.createStatement()) {
      statement.executeUpdate(
          "DROP INDEX idx_casbin_rule_resource"
              + (connection.getMetaData().getDatabaseProductName().equals("MySQL")
                  ? " ON casbin_rule"
                  : ""));
      connection.commit();
    }
  }
}
