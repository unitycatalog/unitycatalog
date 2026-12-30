package io.unitycatalog.server.auth;

import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;
import static io.unitycatalog.server.model.SecurableType.TABLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.testdatabase.SupportedDatabase;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.io.StringWriter;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.WriterAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.casbin.jcasbin.main.SyncedEnforcer;
import org.casbin.jcasbin.rbac.DefaultRoleManager;
import org.casbin.jcasbin.rbac.DomainManager;
import org.h2.api.TableEngine;
import org.h2.command.ddl.CreateTableData;
import org.h2.engine.SessionLocal;
import org.h2.mvstore.db.MVTable;
import org.h2.schema.Schema;
import org.h2.table.Table;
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

  /**
   * A reload that reads while an ownership transfer commits may see the old owner, but the reload
   * after the commit must see the new one. H2 2.2 counted a commit as a table change only before
   * the commit was visible, so the adapter's next identical policy query got the old result back;
   * 2.4 counts it again once the commit is visible.
   */
  @Test
  void reloadReadsAnOwnerCommittedWhileTheLastReloadRan() throws Exception {
    // The pause inside the commit is an H2 table engine.
    assumeTrue(SupportedDatabase.selected() == SupportedDatabase.H2);
    UUID resource = UUID.randomUUID();
    UUID previousOwner = UUID.randomUUID();
    UUID newOwner = UUID.randomUUID();
    authenticator.grantAuthorization(previousOwner, resource, Privileges.OWNER);
    try (Connection connection = hibernateConfigurator.getDataSource().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          "CREATE TABLE commit_gate (id INT) ENGINE \"" + CommitGate.class.getName() + "\"");
      connection.commit();
    }
    CommitGate.entered = new CountDownLatch(1);
    CommitGate.release = new CountDownLatch(1);
    CommitGate.timedOut = false;
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      // The commit stops after it marks the tables it changed, before it is visible.
      Future<?> transfer =
          executor.submit(
              () ->
                  hibernateConfigurator
                      .getSessionFactory()
                      .inTransaction(
                          session -> {
                            JCasbinAuthorizer.replaceOwner(session, resource, newOwner);
                            session
                                .createNativeMutationQuery("INSERT INTO commit_gate VALUES (1)")
                                .executeUpdate();
                          }));
      assertThat(CommitGate.entered.await(10, TimeUnit.SECONDS)).isTrue();
      // A reload while the transfer commits, before the commit is visible: it reads the old owner,
      // or the gate no longer holds the commit where the race was.
      authenticator.reloadAuthorizations();
      assertThat(authenticator.authorize(previousOwner, SCHEMA, resource, Privileges.OWNER))
          .isTrue();
      CommitGate.release.countDown();
      transfer.get(10, TimeUnit.SECONDS);
      // The gate held the commit until the release, so the reload above ran while it was held.
      assertThat(CommitGate.timedOut).isFalse();
    } finally {
      CommitGate.release.countDown();
      executor.shutdownNow();
      assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }

    // The reload after the commit reads the new owner.
    authenticator.reloadAuthorizations();
    assertThat(authenticator.authorize(newOwner, SCHEMA, resource, Privileges.OWNER)).isTrue();
    assertThat(authenticator.authorize(previousOwner, SCHEMA, resource, Privileges.OWNER))
        .isFalse();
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
  void removedHierarchyLinksReleaseTheirRoles() throws Exception {
    JCasbinAuthorizer authorizer = (JCasbinAuthorizer) authenticator;
    authorizer.setMinRemovedLinksBeforeRebuild(10);
    UUID principal = UUID.randomUUID();
    UUID catalog = UUID.randomUUID();
    UUID schema = UUID.randomUUID();
    authorizer.addHierarchyChild(catalog, schema);
    authorizer.grantAuthorization(principal, catalog, Privileges.SELECT);

    // Create and drop tables in the schema, as the server does for each table, volume, function
    // or model it creates and drops.
    for (int i = 0; i < 35; i++) {
      addAndRemoveChild(authorizer, schema);
    }

    // jCasbin keeps a role for each name a removed link held, so without a rebuild the role
    // manager would hold the catalog, the schema and all 35 dropped tables.
    assertThat(hierarchyRoles(authorizer)).isEqualTo(2 + 5);

    // The rebuilt policy keeps the live hierarchy and grants, and still saves new links.
    UUID table = UUID.randomUUID();
    authorizer.addHierarchyChild(schema, table);
    assertThat(authorizer.getHierarchyParent(schema)).isEqualTo(catalog);
    assertThat(authorizer.authorize(principal, TABLE, table, Privileges.SELECT)).isTrue();
    try (JCasbinAuthorizer restarted =
        new JCasbinAuthorizer(hibernateConfigurator, serverProperties)) {
      assertThat(restarted.authorize(principal, TABLE, table, Privileges.SELECT)).isTrue();
      assertThat(hierarchyRoles(restarted)).isEqualTo(3);
      // The copy itself is not saved again.
      assertThat(restarted.getEnforcer().getNamedGroupingPolicy("g2")).hasSize(2);
      assertThat(savedRules()).isEqualTo(3);
    }
  }

  @Test
  void removedSchemaChildrenReleaseTheirRoles() throws Exception {
    JCasbinAuthorizer authorizer = (JCasbinAuthorizer) authenticator;
    authorizer.setMinRemovedLinksBeforeRebuild(10);
    // Drop schemas of 5 tables each; removing a schema's children removes their links at once.
    for (int schemas = 0; schemas < 5; schemas++) {
      UUID schema = UUID.randomUUID();
      for (int i = 0; i < 5; i++) {
        authorizer.addHierarchyChild(schema, UUID.randomUUID());
      }
      assertThat(authorizer.removeHierarchyChildren(schema)).isTrue();
      assertThat(authorizer.removeHierarchyChildren(schema)).isFalse();
    }
    // Every second schema triggers a rebuild, so only the fifth one's roles are left.
    assertThat(hierarchyRoles(authorizer)).isEqualTo(6);
  }

  /** The drop that triggers the rebuild has committed, so a failed copy must not fail it. */
  @Test
  void failedRebuildKeepsTheLiveEnforcer() throws Exception {
    AtomicReference<Throwable> failure = new AtomicReference<>();
    AtomicInteger copies = new AtomicInteger();
    try (JCasbinAuthorizer authorizer =
        new JCasbinAuthorizer(hibernateConfigurator, serverProperties) {
          @Override
          SyncedEnforcer rebuiltFrom(SyncedEnforcer live) {
            copies.incrementAndGet();
            if (failure.get() instanceof Error error) {
              throw error;
            }
            if (failure.get() instanceof RuntimeException exception) {
              throw exception;
            }
            return super.rebuiltFrom(live);
          }
        }) {
      authorizer.setMinRemovedLinksBeforeRebuild(10);
      UUID principal = UUID.randomUUID();
      UUID schema = UUID.randomUUID();
      UUID table = UUID.randomUUID();
      authorizer.addHierarchyChild(schema, table);
      authorizer.grantAuthorization(principal, schema, Privileges.SELECT);
      SyncedEnforcer live = authorizer.getEnforcer();

      int attempts = 0;
      for (Throwable thrown : List.of(new Error("test"), new IllegalStateException("test"))) {
        failure.set(thrown);
        // The tenth removal tries the copy. After it fails, the next try waits for ten more.
        for (int i = 0; i < 10; i++) {
          assertThat(copies).hasValue(attempts);
          assertThat(addAndRemoveChild(authorizer, schema)).isTrue();
        }
        assertThat(copies).hasValue(++attempts);
        assertThat(authorizer.getEnforcer()).isSameAs(live);
        assertThat(authorizer.authorize(principal, TABLE, table, Privileges.SELECT)).isTrue();
      }

      failure.set(null);
      for (int i = 0; i < 10; i++) {
        addAndRemoveChild(authorizer, schema);
      }
      assertThat(authorizer.getEnforcer()).isNotSameAs(live);
      assertThat(authorizer.authorize(principal, TABLE, table, Privileges.SELECT)).isTrue();
      assertThat(hierarchyRoles(authorizer)).isEqualTo(2);
    }
  }

  @Test
  void rebuildWaitsForAsManyRemovalsAsLiveLinks() {
    JCasbinAuthorizer authorizer = (JCasbinAuthorizer) authenticator;
    authorizer.setMinRemovedLinksBeforeRebuild(10);
    UUID schema = UUID.randomUUID();
    for (int i = 0; i < 25; i++) {
      authorizer.addHierarchyChild(schema, UUID.randomUUID());
    }
    SyncedEnforcer live = authorizer.getEnforcer();
    for (int i = 0; i < 24; i++) {
      addAndRemoveChild(authorizer, schema);
    }
    assertThat(authorizer.getEnforcer()).isSameAs(live);
    addAndRemoveChild(authorizer, schema);
    assertThat(authorizer.getEnforcer()).isNotSameAs(live);
  }

  @Test
  void reloadResetsTheRemovedLinkCount() {
    JCasbinAuthorizer authorizer = (JCasbinAuthorizer) authenticator;
    authorizer.setMinRemovedLinksBeforeRebuild(10);
    UUID schema = UUID.randomUUID();
    for (int i = 0; i < 9; i++) {
      addAndRemoveChild(authorizer, schema);
    }
    authorizer.reloadFromStore();
    SyncedEnforcer reloaded = authorizer.getEnforcer();
    for (int i = 0; i < 9; i++) {
      addAndRemoveChild(authorizer, schema);
    }
    assertThat(authorizer.getEnforcer()).isSameAs(reloaded);
    addAndRemoveChild(authorizer, schema);
    assertThat(authorizer.getEnforcer()).isNotSameAs(reloaded);
  }

  private static boolean addAndRemoveChild(JCasbinAuthorizer authorizer, UUID parent) {
    UUID child = UUID.randomUUID();
    authorizer.addHierarchyChild(parent, child);
    return authorizer.removeHierarchyChild(parent, child);
  }

  private long savedRules() {
    return hibernateConfigurator
        .getSessionFactory()
        .fromSession(
            session ->
                session
                    .createNativeQuery("SELECT COUNT(*) FROM casbin_rule", Long.class)
                    .getSingleResult());
  }

  /**
   * Counts the roles in jCasbin's hierarchy role manager, including the ones removed links left
   * behind. jCasbin has no public way to see them, so this reads its fields.
   */
  private static int hierarchyRoles(JCasbinAuthorizer authorizer) throws Exception {
    Field domains = DomainManager.class.getDeclaredField("rmMap");
    domains.setAccessible(true);
    Field roles = DefaultRoleManager.class.getDeclaredField("allRoles");
    roles.setAccessible(true);
    int count = 0;
    for (Object roleManager :
        ((Map<?, ?>) domains.get(authorizer.getEnforcer().getNamedRoleManager("g2"))).values()) {
      count += ((Map<?, ?>) roles.get(roleManager)).size();
    }
    return count;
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

  /**
   * A failover or a firewall can drop a connection without a word: the database never answers on
   * it, and a statement blocks until the operating system gives up. Grants and reloads must notice
   * and use a new connection, or every permission check waits behind them.
   */
  @Test
  void replacesAConnectionThatTheDatabaseNoLongerAnswersOn() throws Exception {
    DroppableConnections database = new DroppableConnections(hibernateConfigurator.getDataSource());
    HikariConfig poolConfig = new HikariConfig();
    poolConfig.setDataSource(database.dataSource());
    poolConfig.setAutoCommit(false);
    poolConfig.setMaximumPoolSize(2);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (HikariDataSource pool = new HikariDataSource(poolConfig)) {
      HibernateConfigurator config =
          mock(HibernateConfigurator.class, delegatesTo(hibernateConfigurator));
      doReturn(pool).when(config).getDataSource();
      UUID principal = UUID.randomUUID();
      UUID resource = UUID.randomUUID();
      try (JCasbinAuthorizer authorizer = new JCasbinAuthorizer(config, serverProperties)) {
        List<Runnable> uses =
            List.of(
                () -> authorizer.grantAuthorization(principal, resource, Privileges.SELECT),
                () -> authorizer.grantAuthorization(principal, resource, Privileges.MODIFY),
                () -> authorizer.revokeAuthorization(principal, resource, Privileges.SELECT),
                authorizer::reloadAuthorizations);
        for (Runnable use : uses) {
          database.dropOpenConnections();
          executor.submit(use).get(30, TimeUnit.SECONDS);
        }
        assertThat(authorizer.listAuthorizations(principal, resource))
            .containsExactly(Privileges.MODIFY);
        database.dropOpenConnections();
        executor
            .submit(() -> authorizer.clearAuthorizationsForResource(resource))
            .get(30, TimeUnit.SECONDS);
        assertThat(authorizer.listAuthorizations(principal, resource)).isEmpty();
      } finally {
        database.closeAll();
      }
    } finally {
      executor.shutdownNow();
    }
  }

  /** Connections of another data source that can stop answering, all those open at a time. */
  private static final class DroppableConnections {
    private final DataSource target;
    private final List<DroppableConnection> opened = new CopyOnWriteArrayList<>();

    DroppableConnections(DataSource target) {
      this.target = target;
    }

    DataSource dataSource() throws SQLException {
      DataSource dataSource = mock(DataSource.class, delegatesTo(target));
      doAnswer(
              invocation -> {
                DroppableConnection connection = new DroppableConnection(target.getConnection());
                opened.add(connection);
                return Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[] {Connection.class}, connection);
              })
          .when(dataSource)
          .getConnection();
      return dataSource;
    }

    void dropOpenConnections() {
      opened.forEach(connection -> connection.dropped = true);
    }

    void closeAll() {
      opened.forEach(connection -> connection.closed.countDown());
    }
  }

  /** Once dropped, statements wait until the connection is closed, and then fail. */
  private static final class DroppableConnection implements InvocationHandler {
    private final Connection target;
    private final CountDownLatch closed = new CountDownLatch(1);
    private volatile boolean dropped;

    DroppableConnection(Connection target) {
      this.target = target;
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
      if (method.getName().equals("close")) {
        closed.countDown();
      } else if (dropped) {
        switch (method.getName()) {
          case "isValid" -> {
            return false;
          }
          case "createStatement", "prepareStatement", "commit", "rollback" -> {
            closed.await();
            throw new SQLException("connection lost", "08006");
          }
          default -> {}
        }
      }
      try {
        return method.invoke(target, args);
      } catch (InvocationTargetException e) {
        throw e.getCause();
      }
    }
  }

  /**
   * An H2 table engine whose tables, once armed, hold the commit of a transaction that wrote them
   * until released, at the point where H2 2.2 left a reload stale: the tables the transaction wrote
   * are marked as changed and the commit is not visible yet. H2 marks them in no set order, so the
   * gate marks casbin_rule itself before it holds.
   */
  public static final class CommitGate implements TableEngine {
    static volatile CountDownLatch entered;
    static volatile CountDownLatch release;
    static volatile boolean timedOut;

    @Override
    public Table createTable(CreateTableData data) {
      Schema schema = data.schema;
      SessionLocal session = data.session;
      return new MVTable(data, session.getDatabase().getStore()) {
        @Override
        public void setModificationDataId(long nextModificationDataId) {
          super.setModificationDataId(nextModificationDataId);
          CountDownLatch gate = release;
          if (gate != null && entered.getCount() > 0) {
            ((MVTable) schema.findTableOrView(session, "CASBIN_RULE"))
                .setModificationDataId(nextModificationDataId);
            entered.countDown();
            try {
              timedOut = !gate.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        }
      };
    }
  }

  /**
   * Every table, volume, function and model has an OWNER rule. A check must look the rules it needs
   * up rather than evaluate the model's matcher against each of them: a listing filtered for a user
   * who is not an owner makes several checks per item, so checks that cost time in proportion to
   * all rules make one page of it take seconds once there are tens of thousands of objects.
   */
  @Test
  void checksDoNotSlowDownWithTheNumberOfRules() throws Exception {
    UUID owner = UUID.randomUUID();
    try (Connection connection = hibernateConfigurator.getDataSource().getConnection();
        PreparedStatement insert =
            connection.prepareStatement(
                "INSERT INTO casbin_rule (ptype, v0, v1, v2) VALUES ('p', ?, ?, 'OWNER')")) {
      for (int i = 0; i < 30_000; i++) {
        insert.setString(1, owner.toString());
        insert.setString(2, UUID.randomUUID().toString());
        insert.addBatch();
      }
      insert.executeBatch();
      connection.commit();
    }
    UUID principal = UUID.randomUUID();
    UUID catalog = UUID.randomUUID();
    UUID schema = UUID.randomUUID();
    UUID table = UUID.randomUUID();
    try (JCasbinAuthorizer authorizer =
        new JCasbinAuthorizer(hibernateConfigurator, serverProperties)) {
      authorizer.addHierarchyChild(catalog, schema);
      authorizer.addHierarchyChild(schema, table);
      authorizer.grantAuthorization(principal, catalog, Privileges.USE_CATALOG);

      long start = System.nanoTime();
      for (int i = 0; i < 200; i++) {
        assertThat(
                authorizer.authorizeAny(
                    principal,
                    TABLE,
                    table,
                    Privileges.OWNER,
                    Privileges.MANAGE,
                    Privileges.SELECT,
                    Privileges.READ_METADATA))
            .isFalse();
        assertThat(authorizer.authorize(principal, TABLE, table, Privileges.USE_CATALOG)).isTrue();
      }
      Duration elapsed = Duration.ofNanos(System.nanoTime() - start);
      // Evaluating the matcher against every rule takes more than ten seconds here; looking the
      // rules up takes milliseconds.
      assertThat(elapsed).isLessThan(Duration.ofSeconds(2));
    }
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
