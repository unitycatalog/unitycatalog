package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.fail;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.audit.AuditRecord;
import io.unitycatalog.server.audit.Auditor;
import io.unitycatalog.server.audit.CapturingAuditSink;
import io.unitycatalog.server.auth.CasbinPolicyRefresher;
import io.unitycatalog.server.auth.JCasbinAuthorizer;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.UnityAccessEvaluator;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.AwsIamRoleRequest;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.CreateExternalLocation;
import io.unitycatalog.server.model.CreateStagingTable;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.CredentialPurpose;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.FunctionInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.model.UpdateCatalog;
import io.unitycatalog.server.model.UpdateCredentialRequest;
import io.unitycatalog.server.model.UpdateExternalLocation;
import io.unitycatalog.server.model.UpdateFunction;
import io.unitycatalog.server.model.UpdateRegisteredModel;
import io.unitycatalog.server.model.UpdateSchema;
import io.unitycatalog.server.model.UpdateTable;
import io.unitycatalog.server.model.UpdateVolumeRequestContent;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.ColumnInfoDAO;
import io.unitycatalog.server.persist.dao.CredentialDAO;
import io.unitycatalog.server.persist.dao.ExternalLocationDAO;
import io.unitycatalog.server.persist.dao.FunctionInfoDAO;
import io.unitycatalog.server.persist.dao.IdentifiableDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.RegisteredModelInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.model.UpdateUser;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.AuthDecorator;
import io.unitycatalog.server.service.CatalogService;
import io.unitycatalog.server.service.TableService;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.testdatabase.TestDatabases;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.sql.Connection;
import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

public class OwnershipRepositoryTest {
  private static final String CATALOG = "ownership_catalog";
  private static final String FIRST_OWNER = "first-owner@localhost";
  private static final String SECOND_OWNER = "second-owner@localhost";
  private static final String THIRD_OWNER = "third-owner@localhost";

  private final UUID resourceId = UUID.fromString("40000000-0000-0000-0000-000000000000");
  private final UUID firstId = UUID.randomUUID();
  private final UUID secondId = UUID.randomUUID();
  private final UUID thirdId = UUID.randomUUID();
  private final UUID childId = UUID.randomUUID();
  private TestDatabase database;
  private Properties hibernateProperties;
  private ServerProperties properties;
  private HibernateConfigurator configurator;
  private SessionFactory sessionFactory;
  private Repositories repositories;
  private JCasbinAuthorizer authorizer;
  private Auditor auditor;
  private SafeCloseable requestContext;

  @BeforeEach
  void setUp() throws Exception {
    requestContext = ServiceRequestContext.of(HttpRequest.of(HttpMethod.PATCH, "/")).push();
    Properties values = new Properties();
    values.setProperty(Property.SERVER_ENV.getKey(), "test");
    values.setProperty(Property.AUTHORIZATION_ENABLED.getKey(), "enable");
    values.setProperty(Property.POLICY_REFRESH_ENABLED.getKey(), "false");
    values.setProperty(Property.AUDIT_SINK.getKey(), CapturingAuditSink.class.getName());
    properties = new ServerProperties(values);
    CapturingAuditSink.reset();
    auditor = Auditor.fromProperties(properties).orElseThrow();
    database = TestDatabases.newDatabase();
    hibernateProperties = database.hibernateProperties();
    // Keep the data when reopening the persistence layer in the restart test.
    if ("create-drop".equals(hibernateProperties.getProperty("hibernate.hbm2ddl.auto"))) {
      hibernateProperties.setProperty("hibernate.hbm2ddl.auto", "update");
    }
    openRepositories();
    sessionFactory.inTransaction(
        session -> {
          List<String> emails = List.of(FIRST_OWNER, SECOND_OWNER, THIRD_OWNER);
          List<UUID> ids = List.of(firstId, secondId, thirdId);
          for (int i = 0; i < emails.size(); i++) {
            session.persist(
                UserDAO.builder()
                    .id(ids.get(i))
                    .name(emails.get(i))
                    .email(emails.get(i))
                    .state("ENABLED")
                    .createdAt(new Date())
                    .build());
          }
          session.persist(
              CatalogInfoDAO.builder()
                  .id(resourceId)
                  .name(CATALOG)
                  .owner(FIRST_OWNER)
                  .comment("original")
                  .createdAt(new Date())
                  .build());
          session.persist(
              CatalogInfoDAO.builder()
                  .id(UUID.randomUUID())
                  .name("occupied")
                  .owner(FIRST_OWNER)
                  .createdAt(new Date())
                  .build());
        });
    authorizer.grantAuthorization(firstId, resourceId, Privileges.OWNER);
    authorizer.grantAuthorization(thirdId, resourceId, Privileges.MANAGE);
    authorizer.addHierarchyChild(resourceId, childId);
  }

  private void openRepositories() throws Exception {
    configurator = database.openHibernateConfigurator(hibernateProperties);
    sessionFactory = configurator.getSessionFactory();
    repositories =
        new Repositories(
            sessionFactory, properties, null, UnaryOperator.identity(), null, Optional.of(auditor));
    authorizer = new JCasbinAuthorizer(configurator, properties);
  }

  @AfterEach
  void tearDown() {
    try {
      if (authorizer != null) {
        authorizer.close();
      }
      if (auditor != null) {
        auditor.close();
      }
      if (database != null) {
        database.close();
      }
    } finally {
      requestContext.close();
    }
  }

  @Test
  void failedMetadataUpdateRollsBackOwnerFieldAndPolicy() {
    assertThatThrownBy(
            () ->
                repositories
                    .getCatalogRepository()
                    .updateCatalog(
                        CATALOG, new UpdateCatalog().owner(SECOND_OWNER).newName("occupied")))
        .isInstanceOf(BaseException.class)
        .hasMessageContaining("Catalog already exists");
    authorizer.reloadAuthorizations();
    assertOwnership(FIRST_OWNER, firstId);
    assertThat(repositories.getCatalogRepository().getCatalog(CATALOG).getComment())
        .isEqualTo("original");

    UnityCatalogAuthorizer serviceAuthorizer =
        mock(UnityCatalogAuthorizer.class, delegatesTo(authorizer));
    doThrow(new IllegalStateException("policy reload must not run after rollback"))
        .when(serviceAuthorizer)
        .reloadAuthorizations();
    CatalogService service = new CatalogService(serviceAuthorizer, repositories, properties);
    assertThatExceptionOfType(BaseException.class)
        .isThrownBy(
            () ->
                service.updateCatalog(
                    CATALOG, new UpdateCatalog().owner(SECOND_OWNER).newName("occupied")))
        .extracting(BaseException::getErrorCode)
        .isEqualTo(ErrorCode.CATALOG_ALREADY_EXISTS);
    assertOwnership(FIRST_OWNER, firstId);
    for (var invalid :
        Map.of("", ErrorCode.INVALID_ARGUMENT, "missing-owner@localhost", ErrorCode.NOT_FOUND)
            .entrySet()) {
      assertThatExceptionOfType(BaseException.class)
          .isThrownBy(
              () -> service.updateCatalog(CATALOG, new UpdateCatalog().owner(invalid.getKey())))
          .extracting(BaseException::getErrorCode)
          .isEqualTo(invalid.getValue());
      assertThatExceptionOfType(BaseException.class)
          .isThrownBy(
              () ->
                  repositories
                      .getCatalogRepository()
                      .updateCatalog(CATALOG, new UpdateCatalog().owner(invalid.getKey())))
          .extracting(BaseException::getErrorCode)
          .isEqualTo(invalid.getValue());
      authorizer.reloadAuthorizations();
      assertOwnership(FIRST_OWNER, firstId);
    }
    verify(serviceAuthorizer, never()).reloadAuthorizations();
    assertThat(CapturingAuditSink.RECORDS).isEmpty();
  }

  @Test
  void committedOwnershipSurvivesRestart() throws Exception {
    CatalogService service = new CatalogService(auditor.wrap(authorizer), repositories, properties);
    try (JCasbinAuthorizer other = new JCasbinAuthorizer(configurator, properties);
        CasbinPolicyRefresher refresher =
            new CasbinPolicyRefresher(other::reloadAuthorizations, sessionFactory, Duration.ZERO)) {
      assertThat(refresher.checkAndReload()).isTrue();
      service.updateCatalog(CATALOG, new UpdateCatalog().owner(SECOND_OWNER).comment("changed"));
      assertThat(CapturingAuditSink.RECORDS)
          .extracting(
              AuditRecord::getAction,
              AuditRecord::getPrincipalId,
              AuditRecord::getResourceId,
              AuditRecord::getPrivilege)
          .containsExactly(
              tuple(AuditRecord.Action.REVOKE, firstId, resourceId, Privileges.OWNER.getValue()),
              tuple(AuditRecord.Action.GRANT, secondId, resourceId, Privileges.OWNER.getValue()));
      assertThat(other.authorize(firstId, SecurableType.CATALOG, resourceId, Privileges.OWNER))
          .isTrue();
      assertThat(refresher.checkAndReload()).isTrue();
      assertThat(other.authorize(firstId, SecurableType.CATALOG, resourceId, Privileges.OWNER))
          .isFalse();
      assertThat(other.authorize(secondId, SecurableType.CATALOG, resourceId, Privileges.OWNER))
          .isTrue();
    }
    assertOwnership(SECOND_OWNER, secondId);
    assertThat(repositories.getCatalogRepository().getCatalog(CATALOG).getComment())
        .isEqualTo("changed");
    authorizer.close();
    configurator.close();
    openRepositories();
    assertOwnership(SECOND_OWNER, secondId);
  }

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void committedOwnershipReloadsAfterCommitOrCloseFailure(
      boolean commitFails, boolean reloadFails) {
    RuntimeException updateError = new IllegalStateException("committed update failed");
    RuntimeException reloadError = new IllegalStateException("policy reload failed");
    UnityCatalogAuthorizer serviceAuthorizer =
        mock(UnityCatalogAuthorizer.class, delegatesTo(authorizer));
    if (reloadFails) {
      doThrow(reloadError).when(serviceAuthorizer).reloadAuthorizations();
    }
    try (Session realSession = sessionFactory.openSession()) {
      Session session = mock(Session.class, delegatesTo(realSession));
      if (commitFails) {
        Transaction realTransaction = realSession.beginTransaction();
        Transaction transaction = mock(Transaction.class, delegatesTo(realTransaction));
        doReturn(transaction).when(session).beginTransaction();
        doReturn(transaction).when(session).getTransaction();
        doAnswer(
                invocation -> {
                  realTransaction.commit();
                  throw updateError;
                })
            .when(transaction)
            .commit();
      } else {
        doAnswer(
                invocation -> {
                  realSession.close();
                  throw updateError;
                })
            .when(session)
            .close();
      }
      SessionFactory failingFactory = mock(SessionFactory.class);
      when(failingFactory.openSession()).thenReturn(session);
      Repositories serviceRepositories = spy(repositories);
      doReturn(new CatalogRepository(repositories, failingFactory))
          .when(serviceRepositories)
          .getCatalogRepository();
      CatalogService service =
          new CatalogService(serviceAuthorizer, serviceRepositories, properties);

      Throwable error =
          catchThrowable(
              () -> service.updateCatalog(CATALOG, new UpdateCatalog().owner(SECOND_OWNER)));
      if (commitFails) {
        assertThat(error).isInstanceOf(BaseException.class).hasCause(updateError);
      } else {
        assertThat(error).isSameAs(updateError);
      }
      verify(serviceAuthorizer).reloadAuthorizations();
      assertThat(error.getSuppressed())
          .containsExactly(reloadFails ? new Throwable[] {reloadError} : new Throwable[0]);
    }
    assertThat(repositories.getCatalogRepository().getCatalog(CATALOG).getOwner())
        .isEqualTo(SECOND_OWNER);
    if (!reloadFails) {
      assertOwnership(SECOND_OWNER, secondId);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void failedCacheReloadDeniesOldPolicyUntilRecovery(boolean loadOwner) throws Exception {
    repositories
        .getCatalogRepository()
        .updateCatalog(CATALOG, new UpdateCatalog().owner(SECOND_OWNER));
    sessionFactory.inTransaction(
        session ->
            session
                .createNativeMutationQuery("ALTER TABLE casbin_rule RENAME TO unavailable_policy")
                .executeUpdate());
    try {
      assertThatExceptionOfType(BaseException.class)
          .isThrownBy(authorizer::reloadAuthorizations)
          .extracting(BaseException::getErrorCode)
          .isEqualTo(ErrorCode.UNAVAILABLE);
      for (UUID id : List.of(firstId, secondId, thirdId)) {
        assertThat(authorizer.authorize(id, SecurableType.CATALOG, resourceId, Privileges.OWNER))
            .isFalse();
        assertThat(authorizer.authorize(id, SecurableType.CATALOG, resourceId, Privileges.MANAGE))
            .isFalse();
      }
      // Operations must refuse the incomplete policy while the store is unavailable.
      assertThat(
              new UnityAccessEvaluator(authorizer, true)
                  .evaluate(
                      firstId,
                      "#authorize(#principal, #catalog, OWNER)",
                      Map.of(SecurableType.CATALOG, resourceId),
                      Map.of()))
          .isFalse();
      List<Runnable> blocked =
          List.of(
              () -> authorizer.refreshAuthorizations(System.nanoTime()),
              () -> authorizer.grantAuthorization(thirdId, resourceId, Privileges.MANAGE),
              () -> authorizer.revokeAuthorization(secondId, resourceId, Privileges.OWNER),
              () -> authorizer.clearAuthorizationsForPrincipal(secondId),
              () -> authorizer.clearAuthorizationsForResource(resourceId),
              () -> authorizer.addHierarchyChild(resourceId, UUID.randomUUID()),
              () -> authorizer.removeHierarchyChild(resourceId, childId),
              () -> authorizer.removeHierarchyChildren(resourceId),
              () -> authorizer.listAuthorizations(resourceId),
              () -> authorizer.listAuthorizations(secondId, resourceId),
              () -> authorizer.getHierarchyParent(childId));
      for (Runnable operation : blocked) {
        assertThatExceptionOfType(BaseException.class)
            .isThrownBy(operation::run)
            .extracting(BaseException::getErrorCode)
            .isEqualTo(ErrorCode.UNAVAILABLE);
      }
    } finally {
      sessionFactory.inTransaction(
          session ->
              session
                  .createNativeMutationQuery("ALTER TABLE unavailable_policy RENAME TO casbin_rule")
                  .executeUpdate());
    }
    if (loadOwner) {
      authorizer.loadOwner(resourceId);
    } else {
      assertThat(authorizer.refreshAuthorizations(System.nanoTime())).isTrue();
    }
    assertOwnership(SECOND_OWNER, secondId);
    try (Session session = sessionFactory.openSession()) {
      assertThat(
              session
                  .createNativeQuery(
                      "select v2 from casbin_rule where ptype = 'p' and v0 = :principal and v1 ="
                          + " :id",
                      String.class)
                  .setParameter("principal", thirdId.toString())
                  .setParameter("id", resourceId.toString())
                  .getResultList())
          .containsExactly("MANAGE");
    }
    assertThat(authorizer.authorize(thirdId, SecurableType.CATALOG, resourceId, Privileges.SELECT))
        .isFalse();
  }

  @Test
  void creatingOwnerDoesNotBlockUnrelatedGrants() throws Exception {
    UUID created = UUID.randomUUID();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (Session session = sessionFactory.openSession()) {
      Transaction transaction = session.beginTransaction();
      try {
        repositories.getOwnershipRepository().initializeOwner(session, created, FIRST_OWNER);
        Future<Boolean> grant =
            executor.submit(
                () -> authorizer.grantAuthorization(thirdId, resourceId, Privileges.SELECT));
        assertThat(grant.get(10, TimeUnit.SECONDS)).isTrue();
        transaction.commit();
      } finally {
        if (transaction.isActive()) {
          transaction.rollback();
        }
      }
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
    authorizer.loadOwner(created);
    assertThat(authorizer.listAuthorizations(firstId, created)).containsExactly(Privileges.OWNER);
    assertThat(authorizer.listAuthorizations(thirdId, resourceId))
        .containsExactlyInAnyOrder(Privileges.MANAGE, Privileges.SELECT);
    assertThat(CapturingAuditSink.RECORDS)
        .extracting(AuditRecord::getAction, AuditRecord::getPrincipalId, AuditRecord::getResourceId)
        .containsExactly(tuple(AuditRecord.Action.GRANT, firstId, created));
  }

  @Test
  void stagingTableByAnAdmittedUserWhoseEmailMovedAfterAdmissionIsRefused() {
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    sessionFactory.inTransaction(
        session ->
            session.persist(
                SchemaInfoDAO.builder()
                    .id(UUID.randomUUID())
                    .name("staging_schema")
                    .catalogId(resourceId)
                    .storageLocation("file:///tmp/ownership-staging")
                    .createdAt(new Date())
                    .build()));
    ServiceRequestContext request = ServiceRequestContext.current();
    request.setAttr(
        AuthDecorator.DECODED_JWT_ATTR,
        JWT.decode(JWT.create().withSubject(FIRST_OWNER).sign(Algorithm.none())));
    request.setAttr(AuthDecorator.PRINCIPAL_ID_ATTR, firstId);
    // The admitted user's email moves on, and a second user takes the old one.
    sessionFactory.inTransaction(
        session -> session.get(UserDAO.class, firstId).setEmail("first-moved@localhost"));
    sessionFactory.inTransaction(
        session -> session.get(UserDAO.class, secondId).setEmail(FIRST_OWNER));

    assertThatThrownBy(
            () ->
                repositories
                    .getStagingTableRepository()
                    .createStagingTable(
                        new CreateStagingTable()
                            .catalogName(CATALOG)
                            .schemaName("staging_schema")
                            .name("staged"),
                        StorageLimits.Extent.MANAGED_DELTA_TABLE))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAUTHENTICATED));

    List<StagingTableDAO> staged =
        sessionFactory.fromTransaction(
            session -> session.createQuery("FROM StagingTableDAO", StagingTableDAO.class).list());
    assertThat(staged).isEmpty();
  }

  @Test
  void createByAnAdmittedUserWhoWasDeletedIsNotFound() {
    ServiceRequestContext request = ServiceRequestContext.current();
    request.setAttr(
        AuthDecorator.DECODED_JWT_ATTR,
        JWT.decode(JWT.create().withSubject(FIRST_OWNER).sign(Algorithm.none())));
    request.setAttr(AuthDecorator.PRINCIPAL_ID_ATTR, firstId);
    sessionFactory.inTransaction(session -> session.remove(session.get(UserDAO.class, firstId)));

    assertThatThrownBy(
            () -> repositories.getCatalogRepository().addCatalog(new CreateCatalog().name("late")))
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.NOT_FOUND));
  }

  @Test
  void createWaitsForAnEmailChangeOfTheAdmittedUserAndIsRefused() throws Exception {
    ServiceRequestContext request = ServiceRequestContext.current();
    request.setAttr(
        AuthDecorator.DECODED_JWT_ATTR,
        JWT.decode(JWT.create().withSubject(FIRST_OWNER).sign(Algorithm.none())));
    request.setAttr(AuthDecorator.PRINCIPAL_ID_ATTR, firstId);

    // The email change is held uncommitted while the create runs, so the create's OWNER row would
    // not exist when the change carries labels over.
    Throwable refused =
        catchThrowable(
            () ->
                database.runBlockedByHeldWrite(
                    session ->
                        TestDatabase.setColumn(
                            session, UserDAO.class, firstId, "email", "first-moved@localhost"),
                    request.makeContextAware(
                        () ->
                            repositories
                                .getCatalogRepository()
                                .addCatalog(new CreateCatalog().name("raced")))));

    assertThat(refused)
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAUTHENTICATED));
    List<CatalogInfoDAO> raced =
        sessionFactory.fromTransaction(
            session ->
                session
                    .createQuery("FROM CatalogInfoDAO WHERE name = 'raced'", CatalogInfoDAO.class)
                    .list());
    assertThat(raced).isEmpty();
  }

  @Test
  void createRefusedWhenEmailMovedAfterTheSessionLoadedTheUser() {
    admitAs(FIRST_OWNER, firstId);

    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          // A create loads the admitted user first, as findCreatorId does.
          repositories.getUserRepository().getUserById(session, firstId.toString());
          sessionFactory.inTransaction(
              other -> other.get(UserDAO.class, firstId).setEmail("first-moved@localhost"));

          assertThatThrownBy(
                  () ->
                      repositories
                          .getOwnershipRepository()
                          .initializeOwner(session, UUID.randomUUID(), FIRST_OWNER))
              .isInstanceOfSatisfying(
                  BaseException.class,
                  e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAUTHENTICATED));
          return null;
        },
        "create",
        /* readOnly= */ false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  @Test
  void createLockTimeoutOnTheAdmittedUserIsUnavailable() {
    admitAs(FIRST_OWNER, firstId);
    SessionFactory impatient =
        database
            .openHibernateConfigurator(database.hibernatePropertiesWithLockTimeout(50))
            .getSessionFactory();
    try (Session held = sessionFactory.openSession()) {
      Transaction transaction = held.beginTransaction();
      try {
        held.get(UserDAO.class, firstId, LockMode.PESSIMISTIC_WRITE);
        assertThatExceptionOfType(BaseException.class)
            .isThrownBy(
                () ->
                    TransactionManager.executeWithTransaction(
                        impatient,
                        session -> {
                          repositories
                              .getOwnershipRepository()
                              .initializeOwner(session, UUID.randomUUID(), FIRST_OWNER);
                          return null;
                        },
                        "create",
                        /* readOnly= */ false,
                        Optional.of(Connection.TRANSACTION_READ_COMMITTED)))
            .extracting(BaseException::getErrorCode)
            .isEqualTo(ErrorCode.UNAVAILABLE);
      } finally {
        transaction.rollback();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"VIEW", "TABLE_RENAME", "CREDENTIAL", "EXTERNAL_LOCATION"})
  void ownerUpdateDoesNotDeadlockWithTheOwnersEmailChange(String update) throws Exception {
    UUID targetId = UUID.randomUUID();
    String table =
        switch (update) {
          case "CREDENTIAL" -> "uc_credentials";
          case "EXTERNAL_LOCATION" -> "uc_external_locations";
          default -> "uc_tables";
        };
    sessionFactory.inTransaction(
        session -> {
          UUID schemaId = UUID.randomUUID();
          session.persist(
              SchemaInfoDAO.builder()
                  .id(schemaId)
                  .name("schema")
                  .catalogId(resourceId)
                  .owner(FIRST_OWNER)
                  .createdAt(new Date())
                  .build());
          TableInfoDAO tableDao =
              TableInfoDAO.builder()
                  .id(table.equals("uc_tables") ? targetId : UUID.randomUUID())
                  .name("target")
                  .schemaId(schemaId)
                  .owner(FIRST_OWNER)
                  .type(
                      update.equals("VIEW")
                          ? TableType.VIEW.getValue()
                          : TableType.EXTERNAL.getValue())
                  .viewDefinition("SELECT 1")
                  .build();
          session.persist(tableDao);
          // A view keeps at least one column.
          session.persist(
              ColumnInfoDAO.builder()
                  .id(UUID.randomUUID())
                  .name("c")
                  .table(tableDao)
                  .typeText("int")
                  .typeJson("{\"name\":\"c\",\"type\":\"integer\",\"nullable\":true}")
                  .typeName("INT")
                  .nullable(true)
                  .build());
          UUID credentialId = update.equals("CREDENTIAL") ? targetId : UUID.randomUUID();
          CredentialDAO credential =
              CredentialDAO.builder()
                  .id(credentialId)
                  .name("target")
                  .purpose(CredentialPurpose.STORAGE)
                  .owner(FIRST_OWNER)
                  .createdAt(new Date())
                  .build();
          credential.setAwsIamRole(
              new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r"));
          session.persist(credential);
          session.persist(
              ExternalLocationDAO.builder()
                  .id(update.equals("EXTERNAL_LOCATION") ? targetId : UUID.randomUUID())
                  .name("target")
                  .url("s3://test-bucket/location")
                  .credentialId(credentialId)
                  .owner(FIRST_OWNER)
                  .createdAt(new Date())
                  .build());
        });
    authorizer.grantAuthorization(firstId, targetId, Privileges.OWNER);
    Session[] emailChange = new Session[1];
    String owner =
        database.runBlockedByHeldWrite(
            // An email change of the owner locks the user row first...
            session -> {
              emailChange[0] = session;
              TestDatabase.setColumn(session, UserDAO.class, firstId, "name", "moved");
            },
            // ...and then rewrites the owner label of each resource the user owns.
            () ->
                emailChange[0]
                    .createNativeMutationQuery(
                        "UPDATE " + table + " SET owner = :owner WHERE id = :id")
                    .setParameter("owner", FIRST_OWNER)
                    .setParameter("id", targetId)
                    .executeUpdate(),
            ServiceRequestContext.current()
                .makeContextAware(
                    () ->
                        switch (update) {
                          case "VIEW" ->
                              repositories
                                  .getTableRepository()
                                  .updateTable(
                                      CATALOG + ".schema.target",
                                      new UpdateTable().owner(FIRST_OWNER).comment("updated"),
                                      true,
                                      () -> {})
                                  .getOwner();
                          case "TABLE_RENAME" ->
                              repositories
                                  .getTableRepository()
                                  .updateTable(
                                      CATALOG + ".schema.target",
                                      new UpdateTable().owner(FIRST_OWNER).newName("renamed"),
                                      true,
                                      () -> {})
                                  .getOwner();
                          case "CREDENTIAL" ->
                              repositories
                                  .getCredentialRepository()
                                  .updateCredential(
                                      "target", new UpdateCredentialRequest().owner(FIRST_OWNER))
                                  .getOwner();
                          default ->
                              repositories
                                  .getExternalLocationRepository()
                                  .updateExternalLocation(
                                      "target", new UpdateExternalLocation().owner(FIRST_OWNER))
                                  .getOwner();
                        }));
    assertThat(owner).isEqualTo(FIRST_OWNER);
  }

  @ParameterizedTest
  @ValueSource(strings = {"VIEW", "EXTERNAL_LOCATION"})
  void createUnderAnOwnedRowDoesNotDeadlockWithTheOwnersEmailChange(String create)
      throws Exception {
    UUID parentId = UUID.randomUUID();
    String parentTable = create.equals("VIEW") ? "uc_schemas" : "uc_credentials";
    sessionFactory.inTransaction(
        session -> {
          if (create.equals("VIEW")) {
            session.persist(
                SchemaInfoDAO.builder()
                    .id(parentId)
                    .name("schema")
                    .catalogId(resourceId)
                    .owner(FIRST_OWNER)
                    .createdAt(new Date())
                    .build());
          } else {
            CredentialDAO credential =
                CredentialDAO.builder()
                    .id(parentId)
                    .name("owned")
                    .purpose(CredentialPurpose.STORAGE)
                    .owner(FIRST_OWNER)
                    .createdAt(new Date())
                    .build();
            credential.setAwsIamRole(
                new AwsIamRoleRequest().roleArn("arn:aws:iam::123456789012:role/r"));
            session.persist(credential);
          }
        });
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    admitAs(FIRST_OWNER, firstId);
    CreateTable createView =
        new CreateTable()
            .catalogName(CATALOG)
            .schemaName("schema")
            .name("created")
            .tableType(TableType.VIEW)
            .viewDefinition("SELECT 1")
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("c")
                        .typeText("int")
                        .typeJson(
                            "{\"name\":\"c\",\"type\":\"integer\",\"nullable\":true,"
                                + "\"metadata\":{}}")
                        .typeName(ColumnTypeName.INT)
                        .position(0)
                        .nullable(true)));
    Session[] emailChange = new Session[1];
    String created =
        database.runBlockedByHeldWrite(
            // An email change of the owner locks the user row first...
            session -> {
              emailChange[0] = session;
              TestDatabase.setColumn(session, UserDAO.class, firstId, "name", "moved");
            },
            // ...and then rewrites the owner label of each row the user owns.
            () ->
                emailChange[0]
                    .createNativeMutationQuery(
                        "UPDATE " + parentTable + " SET owner = :owner WHERE id = :id")
                    .setParameter("owner", FIRST_OWNER)
                    .setParameter("id", parentId)
                    .executeUpdate(),
            ServiceRequestContext.current()
                .makeContextAware(
                    () ->
                        create.equals("VIEW")
                            ? repositories.getTableRepository().createTable(createView).getName()
                            : repositories
                                .getExternalLocationRepository()
                                .addExternalLocation(
                                    new CreateExternalLocation()
                                        .name("created")
                                        .url("s3://test-bucket/created")
                                        .credentialName("owned"))
                                .getName()));
    assertThat(created).isEqualTo("created");
  }

  @Test
  void stagedManagedCreateDoesNotDeadlockWithTheOwnersEmailChange() throws Exception {
    UUID schemaId = UUID.randomUUID();
    UUID stagingId = UUID.randomUUID();
    String location = "file:///tmp/ownership-staged/" + stagingId;
    sessionFactory.inTransaction(
        session -> {
          session.persist(
              SchemaInfoDAO.builder()
                  .id(schemaId)
                  .name("schema")
                  .catalogId(resourceId)
                  .owner(FIRST_OWNER)
                  .createdAt(new Date())
                  .build());
          // A staging row from before the creator id was stored.
          StagingTableDAO staging = new StagingTableDAO();
          staging.setDefaultFields();
          staging.setId(stagingId);
          staging.setSchemaId(schemaId);
          staging.setName("created");
          staging.setStagingLocation(location);
          staging.setCreatedBy(FIRST_OWNER);
          session.persist(staging);
        });
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    admitAs(FIRST_OWNER, firstId);
    CreateTable createTable =
        new CreateTable()
            .catalogName(CATALOG)
            .schemaName("schema")
            .name("created")
            .tableType(TableType.MANAGED)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .storageLocation(location)
            .properties(Map.of("io.unitycatalog.tableId", stagingId.toString()))
            .columns(
                List.of(
                    new ColumnInfo()
                        .name("c")
                        .typeText("int")
                        .typeJson(
                            "{\"name\":\"c\",\"type\":\"integer\",\"nullable\":true,"
                                + "\"metadata\":{}}")
                        .typeName(ColumnTypeName.INT)
                        .position(0)
                        .nullable(true)));
    Session[] emailChange = new Session[1];
    String created =
        database.runBlockedByHeldWrite(
            // An email change locks the user row and writes the creator id of its staging rows...
            session -> {
              emailChange[0] = session;
              TestDatabase.setColumn(session, UserDAO.class, firstId, "name", "moved");
              TestDatabase.setColumn(
                  session, StagingTableDAO.class, stagingId, "createdById", firstId);
            },
            // ...and then rewrites the owner label of each schema the user owns.
            () ->
                emailChange[0]
                    .createNativeMutationQuery(
                        "UPDATE uc_schemas SET owner = :owner WHERE id = :id")
                    .setParameter("owner", FIRST_OWNER)
                    .setParameter("id", schemaId)
                    .executeUpdate(),
            ServiceRequestContext.current()
                .makeContextAware(
                    () -> repositories.getTableRepository().createTable(createTable).getName()));
    assertThat(created).isEqualTo("created");
  }

  private void admitAs(String email, UUID principalId) {
    ServiceRequestContext request = ServiceRequestContext.current();
    request.setAttr(
        AuthDecorator.DECODED_JWT_ATTR,
        JWT.decode(JWT.create().withSubject(email).sign(Algorithm.none())));
    request.setAttr(AuthDecorator.PRINCIPAL_ID_ATTR, principalId);
  }

  @ParameterizedTest
  @EnumSource(
      value = SecurableType.class,
      names = {"CATALOG", "SCHEMA", "VOLUME", "TABLE", "FUNCTION", "REGISTERED_MODEL"})
  void transferringOwnerDoesNotBlockUnrelatedGrantsOrRevokes(SecurableType type) throws Exception {
    UUID targetId = UUID.fromString("50000000-0000-0000-0000-000000000000");
    IdentifiableDAO target =
        sessionFactory.fromTransaction(
            session -> {
              UUID schemaId = UUID.randomUUID();
              if (type != SecurableType.CATALOG && type != SecurableType.SCHEMA) {
                session.persist(
                    SchemaInfoDAO.builder()
                        .id(schemaId)
                        .name("schema")
                        .catalogId(resourceId)
                        .owner(FIRST_OWNER)
                        .createdAt(new Date())
                        .build());
              }
              IdentifiableDAO dao =
                  switch (type) {
                    case CATALOG ->
                        CatalogInfoDAO.builder()
                            .id(targetId)
                            .name("target")
                            .owner(FIRST_OWNER)
                            .createdAt(new Date())
                            .build();
                    case SCHEMA ->
                        SchemaInfoDAO.builder()
                            .id(targetId)
                            .name("target")
                            .catalogId(resourceId)
                            .owner(FIRST_OWNER)
                            .createdAt(new Date())
                            .build();
                    case VOLUME ->
                        VolumeInfoDAO.builder()
                            .id(targetId)
                            .name("target")
                            .schemaId(schemaId)
                            .owner(FIRST_OWNER)
                            .createdAt(new Date())
                            .storageLocation("s3://test-bucket/volume")
                            .volumeType("EXTERNAL")
                            .build();
                    case TABLE ->
                        TableInfoDAO.builder()
                            .id(targetId)
                            .name("target")
                            .schemaId(schemaId)
                            .owner(FIRST_OWNER)
                            .type(TableType.EXTERNAL.getValue())
                            .build();
                    case FUNCTION ->
                        FunctionInfoDAO.builder()
                            .id(targetId)
                            .name("target")
                            .schemaId(schemaId)
                            .owner(FIRST_OWNER)
                            .build();
                    case REGISTERED_MODEL ->
                        RegisteredModelInfoDAO.builder()
                            .id(targetId)
                            .name("target")
                            .schemaId(schemaId)
                            .owner(FIRST_OWNER)
                            .build();
                    default -> throw new IllegalArgumentException("Unsupported target: " + type);
                  };
              session.persist(dao);
              return dao;
            });
    authorizer.grantAuthorization(firstId, targetId, Privileges.OWNER);
    authorizer.grantAuthorization(thirdId, targetId, Privileges.MANAGE);
    UUID adjacent = UUID.fromString("60000000-0000-0000-0000-000000000000");
    UUID unrelated = UUID.fromString("80000000-0000-0000-0000-000000000000");
    authorizer.grantAuthorization(thirdId, unrelated, Privileges.MANAGE);
    authorizer.grantAuthorization(thirdId, unrelated, Privileges.SELECT);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Runnable beforeCommit =
          () -> {
            Future<?> changes =
                executor.submit(
                    () -> {
                      // This resource falls in the index gap after the transferred OWNER.
                      assertThat(
                              authorizer.grantAuthorization(thirdId, adjacent, Privileges.MODIFY))
                          .isTrue();
                      assertThat(
                              authorizer.grantAuthorization(thirdId, unrelated, Privileges.MODIFY))
                          .isTrue();
                      assertThat(
                              authorizer.revokeAuthorization(thirdId, unrelated, Privileges.SELECT))
                          .isTrue();
                    });
            assertThatCode(() -> changes.get(10, TimeUnit.SECONDS)).doesNotThrowAnyException();
          };
      String fullName = CATALOG + ".schema.target";
      switch (type) {
        case CATALOG ->
            repositories
                .getCatalogRepository()
                .updateCatalog("target", new UpdateCatalog().owner(SECOND_OWNER), beforeCommit);
        case SCHEMA ->
            repositories
                .getSchemaRepository()
                .updateSchema(
                    CATALOG + ".target", new UpdateSchema().owner(SECOND_OWNER), beforeCommit);
        case VOLUME ->
            repositories
                .getVolumeRepository()
                .updateVolume(
                    fullName, new UpdateVolumeRequestContent().owner(SECOND_OWNER), beforeCommit);
        case TABLE ->
            repositories
                .getTableRepository()
                .updateTable(fullName, new UpdateTable().owner(SECOND_OWNER), true, beforeCommit);
        case FUNCTION ->
            repositories
                .getFunctionRepository()
                .updateFunction(fullName, new UpdateFunction().owner(SECOND_OWNER), beforeCommit);
        case REGISTERED_MODEL ->
            repositories
                .getModelRepository()
                .updateRegisteredModel(
                    fullName, new UpdateRegisteredModel().owner(SECOND_OWNER), beforeCommit);
        default -> throw new IllegalArgumentException("Unsupported target: " + type);
      }
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
    authorizer.reloadAuthorizations();
    String savedOwner =
        sessionFactory.fromSession(
            session ->
                session
                    .createSelectionQuery(
                        "select owner from "
                            + target.getClass().getSimpleName()
                            + " where id = :id",
                        String.class)
                    .setParameter("id", targetId)
                    .getSingleResult());
    assertThat(savedOwner).isEqualTo(SECOND_OWNER);
    assertThat(authorizer.listAuthorizations(firstId, targetId)).isEmpty();
    assertThat(authorizer.listAuthorizations(secondId, targetId)).containsExactly(Privileges.OWNER);
    assertThat(authorizer.listAuthorizations(thirdId, targetId)).containsExactly(Privileges.MANAGE);
    assertThat(authorizer.listAuthorizations(thirdId, adjacent)).containsExactly(Privileges.MODIFY);
    assertThat(authorizer.listAuthorizations(thirdId, unrelated))
        .containsExactlyInAnyOrder(Privileges.MANAGE, Privileges.MODIFY);
  }

  @Test
  void concurrentTransfersLeaveOneOwner() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountDownLatch loaded = new CountDownLatch(1);
    CountDownLatch transfer = new CountDownLatch(1);
    try (Session first = sessionFactory.openSession()) {
      Transaction tx = first.beginTransaction();
      CatalogInfoDAO firstCopy = first.get(CatalogInfoDAO.class, resourceId);
      Future<?> second =
          executor.submit(
              () -> {
                try (Session session = sessionFactory.openSession()) {
                  Transaction other = session.beginTransaction();
                  CatalogInfoDAO staleCopy = session.get(CatalogInfoDAO.class, resourceId);
                  loaded.countDown();
                  assertThat(transfer.await(10, TimeUnit.SECONDS)).isTrue();
                  staleCopy.setOwner(
                      repositories
                          .getOwnershipRepository()
                          .updateOwner(session, staleCopy, FIRST_OWNER));
                  other.commit();
                }
                return null;
              });
      assertThat(loaded.await(10, TimeUnit.SECONDS)).isTrue();
      firstCopy.setOwner(
          repositories.getOwnershipRepository().updateOwner(first, firstCopy, SECOND_OWNER));
      assertThat(CapturingAuditSink.RECORDS).isEmpty();
      transfer.countDown();
      tx.commit();
      second.get(10, TimeUnit.SECONDS);
      authorizer.reloadAuthorizations();
      assertOwnership(FIRST_OWNER, firstId);
      assertThat(CapturingAuditSink.RECORDS)
          .extracting(AuditRecord::getAction, AuditRecord::getPrincipalId)
          .containsExactlyInAnyOrder(
              tuple(AuditRecord.Action.REVOKE, firstId),
              tuple(AuditRecord.Action.GRANT, secondId),
              tuple(AuditRecord.Action.REVOKE, secondId),
              tuple(AuditRecord.Action.GRANT, firstId));
    } finally {
      transfer.countDown();
      executor.shutdownNow();
      assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void concurrentTransfersRefreshCollectionsAfterLock(boolean function) throws Exception {
    UUID schemaId = UUID.randomUUID();
    UUID targetId = UUID.randomUUID();
    Class<? extends IdentifiableDAO> entityType =
        function ? FunctionInfoDAO.class : TableInfoDAO.class;
    String fullName = CATALOG + ".schema.target";
    sessionFactory.inTransaction(
        session -> {
          session.persist(
              SchemaInfoDAO.builder().id(schemaId).name("schema").catalogId(resourceId).build());
          session.persist(
              function
                  ? FunctionInfoDAO.builder()
                      .id(targetId)
                      .name("target")
                      .schemaId(schemaId)
                      .owner(FIRST_OWNER)
                      .build()
                  : TableInfoDAO.builder()
                      .id(targetId)
                      .name("target")
                      .schemaId(schemaId)
                      .type(TableType.EXTERNAL.getValue())
                      .owner(FIRST_OWNER)
                      .build());
        });
    authorizer.grantAuthorization(firstId, targetId, Privileges.OWNER);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (Session first = sessionFactory.openSession()) {
      Transaction transaction = first.beginTransaction();
      try {
        IdentifiableDAO resource = first.get(entityType, targetId);
        String owner =
            repositories.getOwnershipRepository().updateOwner(first, resource, SECOND_OWNER);
        TestDatabase.setColumn(first, entityType, targetId, "owner", owner);
        Future<String> second =
            executor.submit(
                () -> {
                  try (SafeCloseable ignored =
                      ServiceRequestContext.of(HttpRequest.of(HttpMethod.PATCH, "/")).push()) {
                    return function
                        ? repositories
                            .getFunctionRepository()
                            .updateFunction(fullName, new UpdateFunction().owner(FIRST_OWNER))
                            .getOwner()
                        : repositories
                            .getTableRepository()
                            .updateTable(
                                fullName, new UpdateTable().owner(FIRST_OWNER), true, () -> {})
                            .getOwner();
                  }
                });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!database.hasLockWaiter()) {
          if (second.isDone()) {
            second.get();
            fail("The second transfer did not wait for the row lock");
          }
          assertThat(System.nanoTime()).isLessThan(deadline);
          Thread.sleep(100);
        }
        transaction.commit();
        assertThat(second.get(30, TimeUnit.SECONDS)).isEqualTo(FIRST_OWNER);
      } finally {
        if (transaction.isActive()) {
          transaction.rollback();
        }
      }
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
    String storedOwner =
        sessionFactory.fromSession(
            session ->
                session
                    .createSelectionQuery(
                        "select owner from " + entityType.getSimpleName() + " where id = :id",
                        String.class)
                    .setParameter("id", targetId)
                    .getSingleResult());
    assertThat(storedOwner).isEqualTo(FIRST_OWNER);
    authorizer.reloadAuthorizations();
    assertThat(authorizer.listAuthorizations(firstId, targetId)).containsExactly(Privileges.OWNER);
    assertThat(authorizer.listAuthorizations(secondId, targetId)).isEmpty();
  }

  @Test
  void functionTransferKeepsProperties() {
    UUID schemaId = UUID.randomUUID();
    UUID functionId = UUID.randomUUID();
    String fullName = CATALOG + ".schema.function";
    sessionFactory.inTransaction(
        session -> {
          session.persist(
              SchemaInfoDAO.builder().id(schemaId).name("schema").catalogId(resourceId).build());
          session.persist(
              FunctionInfoDAO.builder()
                  .id(functionId)
                  .name("function")
                  .schemaId(schemaId)
                  .owner(FIRST_OWNER)
                  .build());
          PropertyDAO.from(Map.of("tier", "gold", "team", "ml"), functionId, Constants.FUNCTION)
              .forEach(session::persist);
        });
    authorizer.grantAuthorization(firstId, functionId, Privileges.OWNER);
    String expectedProperties = "{\"team\":\"ml\",\"tier\":\"gold\"}";

    FunctionInfo updated =
        repositories
            .getFunctionRepository()
            .updateFunction(fullName, new UpdateFunction().owner(SECOND_OWNER));

    FunctionInfo stored = repositories.getFunctionRepository().getFunction(fullName);
    assertThat(updated.getOwner()).isEqualTo(SECOND_OWNER);
    assertThat(stored.getOwner()).isEqualTo(SECOND_OWNER);
    assertThat(stored.getProperties()).isEqualTo(expectedProperties);
    assertThat(updated.getProperties()).isEqualTo(expectedProperties);
    authorizer.reloadAuthorizations();
    assertThat(authorizer.listAuthorizations(firstId, functionId)).isEmpty();
    assertThat(authorizer.listAuthorizations(secondId, functionId))
        .containsExactly(Privileges.OWNER);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void transferLockTimeoutIsUnavailableAndRollsBack(boolean policyLock) {
    Properties impatient = database.hibernatePropertiesWithLockTimeout(50);
    CatalogRepository updates =
        new CatalogRepository(
            repositories, database.openHibernateConfigurator(impatient).getSessionFactory());
    try (Session held = sessionFactory.openSession()) {
      Transaction transaction = held.beginTransaction();
      try {
        if (policyLock) {
          held.createNativeQuery(
                  "SELECT v0 FROM casbin_rule WHERE ptype = 'p' AND v1 = :id AND v2 = 'OWNER'"
                      + " FOR UPDATE",
                  String.class)
              .setParameter("id", resourceId.toString())
              .getResultList();
        } else {
          held.get(CatalogInfoDAO.class, resourceId, LockMode.PESSIMISTIC_WRITE);
        }
        assertThatExceptionOfType(BaseException.class)
            .isThrownBy(
                () -> updates.updateCatalog(CATALOG, new UpdateCatalog().owner(SECOND_OWNER)))
            .extracting(BaseException::getErrorCode)
            .isEqualTo(ErrorCode.UNAVAILABLE);
      } finally {
        transaction.rollback();
      }
    }
    authorizer.reloadAuthorizations();
    assertOwnership(FIRST_OWNER, firstId);
    assertThat(CapturingAuditSink.RECORDS).isEmpty();
  }

  @Test
  void viewTransferValidatesTheLockedResource() {
    UUID schemaId = UUID.randomUUID();
    UUID tableId = UUID.randomUUID();
    String fullName = CATALOG + ".schema.table";
    sessionFactory.inTransaction(
        session -> {
          session.persist(
              SchemaInfoDAO.builder().id(schemaId).name("schema").catalogId(resourceId).build());
          session.persist(
              TableInfoDAO.builder()
                  .id(tableId)
                  .name("table")
                  .schemaId(schemaId)
                  .type(TableType.VIEW.getValue())
                  .owner(FIRST_OWNER)
                  .build());
        });
    authorizer.grantAuthorization(firstId, tableId, Privileges.OWNER);
    TableRepository tableRepository = spy(repositories.getTableRepository());
    // The old pre-update lookup could see an external table before a DROP and CREATE VIEW.
    doReturn(new TableInfo().tableType(TableType.EXTERNAL))
        .when(tableRepository)
        .getTable(fullName);
    Repositories serviceRepositories = spy(repositories);
    doReturn(tableRepository).when(serviceRepositories).getTableRepository();
    TableService service =
        new TableService(authorizer, serviceRepositories, properties) {
          @Override
          protected boolean canTransferOwnerTo(String newOwner) {
            return false;
          }
        };

    assertThatExceptionOfType(BaseException.class)
        .isThrownBy(() -> service.updateTable(fullName, new UpdateTable().owner(SECOND_OWNER)))
        .extracting(BaseException::getErrorCode)
        .isEqualTo(ErrorCode.PERMISSION_DENIED);
    String storedOwner =
        sessionFactory.fromSession(session -> session.get(TableInfoDAO.class, tableId).getOwner());
    assertThat(storedOwner).isEqualTo(FIRST_OWNER);
    assertThat(authorizer.listAuthorizations(firstId, tableId)).contains(Privileges.OWNER);
    assertThat(authorizer.listAuthorizations(secondId, tableId)).doesNotContain(Privileges.OWNER);
    assertThat(CapturingAuditSink.RECORDS).isEmpty();
  }

  @Test
  void staleMetadataUpdateDoesNotRestorePreviousOwner() {
    try (Session stale = sessionFactory.openSession()) {
      Transaction tx = stale.beginTransaction();
      CatalogInfoDAO staleCopy = stale.get(CatalogInfoDAO.class, resourceId);
      new CatalogService(authorizer, repositories, properties)
          .updateCatalog(CATALOG, new UpdateCatalog().owner(SECOND_OWNER));
      staleCopy.setComment("concurrent metadata");
      tx.commit();
    }
    authorizer.reloadAuthorizations();
    assertOwnership(SECOND_OWNER, secondId);
    assertThat(repositories.getCatalogRepository().getCatalog(CATALOG).getComment())
        .isEqualTo("concurrent metadata");
  }

  @Test
  void transferCommittingAfterRecipientEmailChangeStoresTheNewEmail() throws Exception {
    String renamed = "second-renamed@localhost";
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (Session held = sessionFactory.openSession()) {
      Transaction transaction = held.beginTransaction();
      CatalogInfoDAO catalog = held.get(CatalogInfoDAO.class, resourceId);
      catalog.setOwner(
          repositories.getOwnershipRepository().updateOwner(held, catalog, SECOND_OWNER));
      held.flush();
      Future<?> rename =
          executor.submit(
              () ->
                  repositories
                      .getUserRepository()
                      .updateUser(
                          secondId.toString(), UpdateUser.builder().email(renamed).build()));
      database.awaitLockWaitOrDone(rename);
      transaction.commit();
      rename.get(30, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
    assertThat(repositories.getCatalogRepository().getCatalog(CATALOG).getOwner())
        .isEqualTo(renamed);
  }

  @Test
  void transferToTheCallersOwnEmailAfterItMovedToAnotherUserIsRefused() {
    admitAs(FIRST_OWNER, firstId);
    // The admitted user's email moves on, and a second user takes the old one.
    sessionFactory.inTransaction(
        session -> session.get(UserDAO.class, firstId).setEmail("first-moved@localhost"));
    sessionFactory.inTransaction(
        session -> session.get(UserDAO.class, secondId).setEmail(FIRST_OWNER));

    assertThatThrownBy(
            () ->
                repositories
                    .getCatalogRepository()
                    .updateCatalog(CATALOG, new UpdateCatalog().owner(FIRST_OWNER)))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAUTHENTICATED));
    authorizer.reloadAuthorizations();
    assertThat(authorizer.authorize(secondId, SecurableType.CATALOG, resourceId, Privileges.OWNER))
        .isFalse();
  }

  private void assertOwnership(String email, UUID principal) {
    assertThat(repositories.getCatalogRepository().getCatalog(CATALOG).getOwner()).isEqualTo(email);
    for (UUID id : List.of(firstId, secondId, thirdId)) {
      assertThat(authorizer.authorize(id, SecurableType.CATALOG, resourceId, Privileges.OWNER))
          .isEqualTo(id.equals(principal));
    }
    assertThat(authorizer.listAuthorizations(thirdId, resourceId)).contains(Privileges.MANAGE);
    assertThat(authorizer.getHierarchyParent(childId)).isEqualTo(resourceId);
    try (Session session = sessionFactory.openSession()) {
      assertThat(
              session
                  .createNativeQuery(
                      "select v0 from casbin_rule where ptype = 'p' and v1 = :id and v2 = 'OWNER'",
                      String.class)
                  .setParameter("id", resourceId.toString())
                  .getResultList())
          .containsExactly(principal.toString());
    }
  }
}
