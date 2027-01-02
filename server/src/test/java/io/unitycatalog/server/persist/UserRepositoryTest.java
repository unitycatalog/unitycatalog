package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.unitycatalog.control.model.User;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.UnityAccessUtil;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.model.UpdateUser;
import io.unitycatalog.server.persist.utils.UniqueViolations;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.hibernate.LockMode;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.exception.ConstraintViolationException;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;

class UserRepositoryTest {

  private static SessionFactory sessionFactory;
  private static UserRepository userRepository;
  @TempDatabase private static TestDatabase testDatabase;

  @BeforeAll
  static void setUp() {
    sessionFactory = testDatabase.sessionFactory();
    userRepository = new UserRepository(null, sessionFactory);
  }

  @Test
  void createUserRejectsDuplicateExternalId() {
    userRepository.createUser(
        CreateUser.builder()
            .name("Service A")
            .email("service-a@example.com")
            .externalId("oauth-client-a")
            .build());

    assertThatThrownBy(
            () ->
                userRepository.createUser(
                    CreateUser.builder()
                        .name("Service B")
                        .email("service-b@example.com")
                        .externalId("oauth-client-a")
                        .build()))
        .isInstanceOf(BaseException.class)
        .satisfies(
            e ->
                assertThat(((BaseException) e).getErrorCode()).isEqualTo(ErrorCode.ALREADY_EXISTS));
  }

  @Test
  void createUserRejectsAnEmailThatOutgrowsTheColumnWhenLowerCased() {
    // 255 characters; the dotted capital I lower-cases to two, so the stored value would be 256.
    String email = "İ" + "a".repeat(242) + "@example.com";
    assertThatThrownBy(
            () -> userRepository.createUser(CreateUser.builder().name("Long").email(email).build()))
        .isInstanceOf(BaseException.class)
        .satisfies(
            e ->
                assertThat(((BaseException) e).getErrorCode())
                    .isEqualTo(ErrorCode.INVALID_ARGUMENT));
    assertThatThrownBy(() -> userRepository.getUserByEmail(email))
        .satisfies(
            e -> assertThat(((BaseException) e).getErrorCode()).isEqualTo(ErrorCode.NOT_FOUND));
  }

  @Test
  void createUserAllowsMultipleNullExternalIds() {
    userRepository.createUser(
        CreateUser.builder().name("Human A").email("human-a@example.com").build());
    userRepository.createUser(
        CreateUser.builder().name("Human B").email("human-b@example.com").build());
  }

  @Test
  void createUserStoresTheRequestedActiveStatus() {
    assertThat(createdState("inactive@example.com", false)).isEqualTo(User.StateEnum.DISABLED);
    assertThat(createdState("active@example.com", true)).isEqualTo(User.StateEnum.ENABLED);
    // A request that leaves active out creates an enabled user.
    assertThat(createdState("unset@example.com", null)).isEqualTo(User.StateEnum.ENABLED);
  }

  /** The stored state of a new user, which is also the state that createUser returns. */
  private static User.StateEnum createdState(String email, Boolean active) {
    User created =
        userRepository.createUser(
            CreateUser.builder().name(email).email(email).active(active).build());
    User stored = userRepository.getUser(created.getId());
    assertThat(created.getState()).isEqualTo(stored.getState());
    return stored.getState();
  }

  @Test
  void updateUserRejectsDuplicateExternalIdOnAnotherUser() {
    var first =
        userRepository.createUser(
            CreateUser.builder()
                .name("Service A")
                .email("update-a@example.com")
                .externalId("oauth-client-update-a")
                .build());
    userRepository.createUser(
        CreateUser.builder()
            .name("Service B")
            .email("update-b@example.com")
            .externalId("oauth-client-update-b")
            .build());

    assertThatThrownBy(
            () ->
                userRepository.updateUser(
                    first.getId(),
                    UpdateUser.builder().externalId("oauth-client-update-b").build()))
        .isInstanceOf(BaseException.class)
        .satisfies(
            e ->
                assertThat(((BaseException) e).getErrorCode()).isEqualTo(ErrorCode.ALREADY_EXISTS));
  }

  @Test
  void updateUserWithNoChangesLeavesUserUnchanged() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Before").email("empty-update@example.com").build());

    userRepository.updateUser(user.getId(), UpdateUser.builder().build());

    var after = userRepository.getUser(user.getId());
    assertThat(after.getName()).isEqualTo("Before");
    assertThat(after.getState()).isEqualTo(user.getState());
    assertThat(after.getExternalId()).isEqualTo(user.getExternalId());
  }

  /** A disable that waits for a concurrent rename of the user keeps that rename. */
  @Test
  void updateUserKeepsAConcurrentNameEdit() throws Exception {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Before").email("edit-race@example.com").build());

    testDatabase.runBlockedByHeldWrite(
        held ->
            TestDatabase.setColumn(
                held, UserDAO.class, UUID.fromString(user.getId()), "name", "Held"),
        () -> userRepository.updateUser(user.getId(), UpdateUser.builder().active(false).build()));

    var updated = userRepository.getUser(user.getId());
    assertThat(updated.getName()).isEqualTo("Held");
    assertThat(updated.getState()).isEqualTo(User.StateEnum.DISABLED);
  }

  /** A rename that waits for a concurrent disable of the user keeps the user disabled. */
  @Test
  void updateUserKeepsAConcurrentDeactivation() throws Exception {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Before").email("disable-race@example.com").build());

    testDatabase.runBlockedByHeldWrite(
        held ->
            TestDatabase.setColumn(
                held,
                UserDAO.class,
                UUID.fromString(user.getId()),
                "state",
                User.StateEnum.DISABLED.toString()),
        () -> userRepository.updateUser(user.getId(), UpdateUser.builder().name("After").build()));

    var updated = userRepository.getUser(user.getId());
    assertThat(updated.getName()).isEqualTo("After");
    assertThat(updated.getState()).isEqualTo(User.StateEnum.DISABLED);
  }

  /**
   * An update that waits for a held write of the same values returns the user as the write left it
   * and issues no UPDATE of its own.
   */
  @Test
  void updateUserAfterWaitingForSameValuesReturnsTheCurrentRowAndWritesNothing() throws Exception {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Before").email("same-values@example.com").build());
    UUID id = UUID.fromString(user.getId());
    AtomicInteger updates = new AtomicInteger();
    Properties counting = testDatabase.hibernateProperties();
    counting.put(
        AvailableSettings.STATEMENT_INSPECTOR,
        (StatementInspector)
            sql -> {
              if (sql.toLowerCase().startsWith("update uc_users")) {
                updates.incrementAndGet();
              }
              return sql;
            });
    SessionFactory countingFactory =
        testDatabase.openHibernateConfigurator(counting).getSessionFactory();
    User returned;
    try {
      UserRepository countingRepository = new UserRepository(null, countingFactory);

      returned =
          testDatabase.runBlockedByHeldWrite(
              held -> {
                TestDatabase.setColumn(held, UserDAO.class, id, "name", "Same");
                TestDatabase.setColumn(
                    held, UserDAO.class, id, "state", User.StateEnum.DISABLED.toString());
                TestDatabase.setColumn(held, UserDAO.class, id, "externalId", "held-external");
              },
              () ->
                  countingRepository.updateUser(
                      user.getId(),
                      UpdateUser.builder()
                          .name("Same")
                          .active(false)
                          .externalId("held-external")
                          .build()));
    } finally {
      countingFactory.close();
    }

    User stored = userRepository.getUser(user.getId());
    assertThat(stored.getName()).isEqualTo("Same");
    assertThat(stored.getState()).isEqualTo(User.StateEnum.DISABLED);
    assertThat(stored.getExternalId()).isEqualTo("held-external");
    assertThat(returned.getName()).isEqualTo("Same");
    assertThat(returned.getState()).isEqualTo(User.StateEnum.DISABLED);
    assertThat(returned.getExternalId()).isEqualTo("held-external");
    assertThat(updates.get()).isZero();
  }

  /** An update that cannot get the user row lock in time is UNAVAILABLE and writes nothing. */
  @Test
  void updateUserLockTimeoutIsUnavailable() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Before").email("lock-timeout@example.com").build());
    Properties impatient = testDatabase.hibernatePropertiesWithLockTimeout(50);
    UserRepository impatientRepository =
        new UserRepository(
            null, testDatabase.openHibernateConfigurator(impatient).getSessionFactory());

    try (Session held = sessionFactory.openSession()) {
      Transaction transaction = held.beginTransaction();
      try {
        held.get(UserDAO.class, UUID.fromString(user.getId()), LockMode.PESSIMISTIC_WRITE);
        assertThatThrownBy(
                () ->
                    impatientRepository.updateUser(
                        user.getId(), UpdateUser.builder().name("After").build()))
            .isInstanceOfSatisfying(
                BaseException.class,
                e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));
      } finally {
        transaction.rollback();
      }
    }

    assertThat(userRepository.getUser(user.getId()).getName()).isEqualTo("Before");
  }

  @Test
  void localizedPostgresViolationStillMapsToTheConflict() {
    // On a server with a non-English lc_messages Hibernate finds no constraint name in the message
    // text, so the name comes from the driver's structured field.
    ServerErrorMessage server =
        new ServerErrorMessage(
            "SERROR\0C23505\0Mdoppelter Schlüsselwert verletzt Unique-Constraint"
                + " »uc_users_email_key«\0nuc_users_email_key\0\0");
    Session session = mock(Session.class);
    doThrow(new ConstraintViolationException("localized", new PSQLException(server), null))
        .when(session)
        .flush();

    assertThatThrownBy(
            () ->
                UniqueViolations.flushOrAlreadyExists(
                    session,
                    Map.of(
                        "uc_users_email_key",
                        new UniqueViolations.Conflict(ErrorCode.ALREADY_EXISTS, "email taken"))))
        .isInstanceOfSatisfying(
            BaseException.class,
            e -> {
              assertThat(e.getErrorCode()).isEqualTo(ErrorCode.ALREADY_EXISTS);
              assertThat(e.getMessage()).contains("email taken");
            });
  }

  @Test
  void bootstrapCreatesTheAdminWhenTheLookupFindsNone() {
    UUID metastoreId = UUID.randomUUID();
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);

    bootstrap(userRepository, metastoreId).initializeAdmin(authorizer);

    var admin = userRepository.getUserByEmail("admin");
    verify(authorizer)
        .grantAuthorization(UUID.fromString(admin.getId()), metastoreId, Privileges.OWNER);
  }

  @Test
  void bootstrapFailsWhenTheAdminLookupFails() {
    UserRepository failing = spy(userRepository);
    BaseException lookupError = new BaseException(ErrorCode.INTERNAL, "Failed to get user");
    doThrow(lookupError).when(failing).getUserByEmail("admin");

    assertThatThrownBy(
            () ->
                bootstrap(failing, UUID.randomUUID())
                    .initializeAdmin(mock(UnityCatalogAuthorizer.class)))
        .isSameAs(lookupError);
    verify(failing, never()).createUser(any());
  }

  @Test
  void setIdpNameMarksTheUserAndKeepsIt() {
    var user =
        userRepository.createUser(CreateUser.builder().name("Okta").email("okta-scim").build());

    assertThat(userRepository.setIdpName("okta-scim", "okta").getId()).isEqualTo(user.getId());
    // Minting again for the same IdP is allowed.
    userRepository.setIdpName("okta-scim", "okta");
    assertThat(userRepository.getUser(user.getId()).getIdpName()).isEqualTo("okta");
    // A SCIM update leaves the mark in place.
    userRepository.updateUser(user.getId(), UpdateUser.builder().name("Okta SCIM").build());
    assertThat(userRepository.getUserByEmail("okta-scim").getIdpName()).isEqualTo("okta");
  }

  /** Setting the IdP name while a concurrent deactivation is pending keeps the user disabled. */
  @Test
  void setIdpNameKeepsAConcurrentDeactivation() throws Exception {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Okta").email("idp-disable-race@example.com").build());

    testDatabase.runBlockedByHeldWrite(
        held ->
            TestDatabase.setColumn(
                held,
                UserDAO.class,
                UUID.fromString(user.getId()),
                "state",
                User.StateEnum.DISABLED.toString()),
        () -> userRepository.setIdpName("idp-disable-race@example.com", "okta"));

    var updated = userRepository.getUser(user.getId());
    assertThat(updated.getIdpName()).isEqualTo("okta");
    assertThat(updated.getState()).isEqualTo(User.StateEnum.DISABLED);
  }

  @Test
  void setIdpNameRefusesAMissingUserTheAdminAndAnotherIdp() {
    if (userRepository.listUsers(0, 100, u -> "admin".equals(u.getEmail())).isEmpty()) {
      userRepository.createUser(CreateUser.builder().name("admin").email("admin").build());
    }
    userRepository.createUser(CreateUser.builder().name("Entra").email("entra-scim").build());
    userRepository.setIdpName("entra-scim", "entra");

    assertSetIdpNameRefused("nobody-scim", ErrorCode.NOT_FOUND, "User not found: nobody-scim");
    assertSetIdpNameRefused(
        "admin", ErrorCode.INVALID_ARGUMENT, "The admin user can't be an IdP principal.");
    assertSetIdpNameRefused(
        "entra-scim",
        ErrorCode.FAILED_PRECONDITION,
        "User entra-scim is already the IdP principal of entra, not okta.");
    assertThat(userRepository.getUserByEmail("entra-scim").getIdpName()).isEqualTo("entra");
    assertThat(userRepository.getUserByEmail("admin").getIdpName()).isNull();
  }

  @Test
  void setIdpNameRefusesAConcurrentAssignmentToAnotherIdp() throws Exception {
    var user =
        userRepository.createUser(CreateUser.builder().name("Race").email("race-scim").build());
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try (Session held = sessionFactory.openSession()) {
      Transaction transaction = held.beginTransaction();
      // The mint for okta has written idp_name but not yet committed.
      UserDAO locked =
          held.get(UserDAO.class, UUID.fromString(user.getId()), LockMode.PESSIMISTIC_WRITE);
      locked.setIdpName("okta");
      held.flush();
      Future<?> entra = pool.submit(() -> userRepository.setIdpName("race-scim", "entra"));
      Thread.sleep(1500);
      transaction.commit();
      // The second mint must be refused: the user is now the principal of okta.
      assertThatThrownBy(() -> entra.get(20, TimeUnit.SECONDS))
          .hasRootCauseInstanceOf(BaseException.class);
    } finally {
      pool.shutdownNow();
    }
    assertThat(userRepository.getUserByEmail("race-scim").getIdpName()).isEqualTo("okta");
  }

  private static void assertSetIdpNameRefused(String email, ErrorCode code, String message) {
    assertThatThrownBy(() -> userRepository.setIdpName(email, "okta"))
        .isInstanceOf(BaseException.class)
        .hasMessage(message)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(code);
  }

  @Test
  void bootstrapLeavesAnAdminThatAnotherServerCreatedAfterTheLookup() {
    // The users table is shared by the tests: start and end without an admin.
    deleteAdmin();
    try {
      // Another server creates the admin between this server's lookup and its create.
      UserRepository racing = spy(userRepository);
      doAnswer(
              invocation -> {
                userRepository.createUser(
                    CreateUser.builder().email("admin").name("Admin").build());
                throw new BaseException(ErrorCode.NOT_FOUND, "User not found: admin");
              })
          .doCallRealMethod()
          .when(racing)
          .getUserByEmail("admin");
      UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);

      bootstrap(racing, UUID.randomUUID()).initializeAdmin(authorizer);

      assertThat(userRepository.getUserByEmail("admin").getName()).isEqualTo("Admin");
      // The server that created the admin grants it OWNER.
      verifyNoInteractions(authorizer);
    } finally {
      deleteAdmin();
    }
  }

  /** Removes the admin row; deleting a user through the repository only disables it. */
  private static void deleteAdmin() {
    sessionFactory.inTransaction(
        session ->
            session
                .createNativeMutationQuery("DELETE FROM uc_users WHERE email = 'admin'")
                .executeUpdate());
  }

  /** The metastore is a mock; only its ID is read. */
  private static UnityAccessUtil bootstrap(UserRepository users, UUID metastoreId) {
    MetastoreRepository metastoreRepository = mock(MetastoreRepository.class);
    when(metastoreRepository.getMetastoreId()).thenReturn(metastoreId);
    Repositories repositories = mock(Repositories.class);
    when(repositories.getUserRepository()).thenReturn(users);
    when(repositories.getMetastoreRepository()).thenReturn(metastoreRepository);
    return new UnityAccessUtil(repositories);
  }

  @Test
  void updateUserWritesTheNewNameAndExternalId() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Before").email("write-back@example.com").build());

    userRepository.updateUser(
        user.getId(), UpdateUser.builder().name("After").externalId("oauth-client-new").build());

    var updated = userRepository.getUser(user.getId());
    assertThat(updated.getName()).isEqualTo("After");
    assertThat(updated.getExternalId()).isEqualTo("oauth-client-new");
  }

  /** A delete that waits for a concurrent rename of the user keeps that rename and disables it. */
  @Test
  void deleteUserKeepsAConcurrentNameEdit() throws Exception {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Before").email("delete-race@example.com").build());

    testDatabase.runBlockedByHeldWrite(
        held ->
            TestDatabase.setColumn(
                held, UserDAO.class, UUID.fromString(user.getId()), "name", "Held"),
        () -> {
          userRepository.deleteUser(user.getId());
          return null;
        });

    var deleted = userRepository.getUser(user.getId());
    assertThat(deleted.getName()).isEqualTo("Held");
    assertThat(deleted.getState()).isEqualTo(User.StateEnum.DISABLED);
  }
}
