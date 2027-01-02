package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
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
import io.unitycatalog.server.persist.model.UserLink;
import io.unitycatalog.server.persist.utils.UniqueViolations;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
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

  private static final String ISSUER = "https://idp.example.com";
  private static final String IDP = "okta";

  @Test
  void linkUserLinksAnUnlinkedEnabledRowOnceThenFindsItByTheLink() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Link").email("link@example.com").build());
    UserLink link = new UserLink(ISSUER, "sub", "subject-link");

    assertThat(userRepository.findLinkedUser(link, null)).isNull();
    // A token without iat links a row that was never reactivated.
    assertThat(userRepository.linkUser(IDP, "link@example.com", link, null).getId())
        .isEqualTo(user.getId());
    assertThat(userRepository.findLinkedUser(link, null).getId()).isEqualTo(user.getId());
    // The same claim value from another issuer, or as another claim kind, is another identity.
    assertThat(
            userRepository.findLinkedUser(
                new UserLink("https://other.example.com", "sub", "subject-link"), null))
        .isNull();
    assertThat(userRepository.findLinkedUser(new UserLink(ISSUER, "uid", "subject-link"), null))
        .isNull();
    // A linked row is never linked again, by another identity or by the same one.
    assertThat(
            userRepository.linkUser(
                IDP, "link@example.com", new UserLink(ISSUER, "sub", "other"), null))
        .isNull();
    assertThat(userRepository.linkUser(IDP, "link@example.com", link, null)).isNull();
    assertThat(userRepository.findLinkedUser(link, null).getId()).isEqualTo(user.getId());
  }

  @Test
  void linkUserFindsAMixedCaseEmailThatIsStoredLowerCase() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Mixed").email("Mixed.Case@Example.com").build());
    UserLink link = new UserLink(ISSUER, "sub", "subject-mixed");

    // The row holds the lower-cased email; the token's spelling still reaches it on every lookup.
    assertThat(user.getEmail()).isEqualTo("mixed.case@example.com");
    assertThat(userRepository.isNotPinnedTo(IDP, "Mixed.Case@Example.com", ISSUER)).isTrue();
    assertThat(userRepository.linkUser(IDP, "Mixed.Case@Example.com", link, null).getId())
        .isEqualTo(user.getId());
    assertThat(userRepository.findLinkedUser(link, null).getId()).isEqualTo(user.getId());
  }

  @Test
  void updateUserReactivatesAndChangesTheIssuerPinOfALinkedRowInOneRequest() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Repin").email("repin@example.com").build());
    UserLink link = new UserLink(ISSUER, "sub", "subject-repin");
    userRepository.linkUser(IDP, "repin@example.com", link, null);
    userRepository.updateUser(user.getId(), UpdateUser.builder().active(false).build());

    // The reactivation clears the link, so the pin may change in the same request.
    userRepository.updateUser(
        user.getId(),
        UpdateUser.builder().active(true).issuer("https://other.example.com").build());

    assertThat(userRepository.findLinkedUser(link, null)).isNull();
    assertThat(userRepository.getUser(user.getId()).getIssuer())
        .isEqualTo("https://other.example.com");
    // Without a reactivation a linked row's pin still can't change.
    UserLink relink = new UserLink("https://other.example.com", "sub", "subject-relink");
    Instant issuedNow = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    assertThat(userRepository.linkUser(IDP, "repin@example.com", relink, issuedNow, true))
        .isNotNull();
    UpdateUser repin = UpdateUser.builder().issuer("https://third.example.com").build();
    assertThatThrownBy(() -> userRepository.updateUser(user.getId(), repin))
        .isInstanceOf(BaseException.class)
        .satisfies(
            e ->
                assertThat(((BaseException) e).getErrorCode())
                    .isEqualTo(ErrorCode.INVALID_ARGUMENT));
  }

  @Test
  void linkUserByExternalIdLinksOnlyAnEnabledUnlinkedRowOfThatExternalId() {
    var machine =
        userRepository.createUser(
            CreateUser.builder()
                .name("Machine")
                .email("machine-link@example.com")
                .externalId("ext-machine")
                .build());
    UserLink link = new UserLink(ISSUER, "sub", "ext-machine");

    // Another external id, and no row at all, link nothing.
    assertThat(
            userRepository.linkUserByExternalId(
                IDP, "ext-other", new UserLink(ISSUER, "sub", "ext-other"), null))
        .isNull();
    assertThat(userRepository.findLinkedUser(link, null)).isNull();
    assertThat(userRepository.linkUserByExternalId(IDP, "ext-machine", link, null).getId())
        .isEqualTo(machine.getId());
    assertThat(userRepository.findLinkedUser(link, null).getId()).isEqualTo(machine.getId());
    // A linked row is never linked again.
    assertThat(
            userRepository.linkUserByExternalId(
                IDP, "ext-machine", new UserLink(ISSUER, "sub", "other"), null))
        .isNull();

    // Disabled and IdP principal rows are refused.
    var disabled =
        userRepository.createUser(
            CreateUser.builder()
                .name("Disabled")
                .email("disabled-machine@example.com")
                .externalId("ext-disabled")
                .build());
    userRepository.updateUser(disabled.getId(), UpdateUser.builder().active(false).build());
    userRepository.createUser(
        CreateUser.builder().name("Okta").email("okta-machine").externalId("ext-okta").build());
    userRepository.setIdpName("okta-machine", "okta");
    // An IdP's row isn't linked through another IdP; the admin's is (ext-machine above).
    userRepository.createUser(
        CreateUser.builder()
            .name("Okta owned")
            .email("okta-owned-machine@example.com")
            .externalId("ext-okta-owned")
            .owner(IDP)
            .build());
    UserLink entraLink = new UserLink("https://entra.example.com", "oid", "ext-okta-owned");
    assertThat(userRepository.linkUserByExternalId("entra", "ext-okta-owned", entraLink, null))
        .isNull();
    assertThat(userRepository.findLinkedUser(entraLink, null)).isNull();
    var adminOwned =
        userRepository.createUser(
            CreateUser.builder()
                .name("Admin owned")
                .email("admin-owned-machine@example.com")
                .externalId("ext-admin-owned")
                .build());
    assertThat(
            userRepository
                .linkUserByExternalId(
                    "entra",
                    "ext-admin-owned",
                    new UserLink("https://entra.example.com", "oid", "ext-admin-owned"),
                    null)
                .getId())
        .isEqualTo(adminOwned.getId());
    for (String externalId : new String[] {"ext-disabled", "ext-okta"}) {
      UserLink refused = new UserLink(ISSUER, "sub", externalId);
      assertThat(userRepository.linkUserByExternalId(IDP, externalId, refused, null))
          .as(externalId)
          .isNull();
      assertThat(userRepository.findLinkedUser(refused, null)).as(externalId).isNull();
    }
  }

  @Test
  void linkUserByExternalIdMatchesTheExternalIdExactlyOnAnyCollation() {
    // MySQL's default collation ignores case and accents; the test database's doesn't.
    boolean isMySql = testDatabase.jdbcUrl().startsWith("jdbc:mysql");
    if (isMySql) {
      alterExternalIdCollation("utf8mb4_0900_ai_ci");
    }
    try {
      var user =
          userRepository.createUser(
              CreateUser.builder()
                  .name("Spark")
                  .email("collation-machine@example.com")
                  .externalId("spark-b")
                  .build());
      for (String value : new String[] {"Spark-B", "spärk-b"}) {
        assertThat(
                userRepository.linkUserByExternalId(
                    IDP, value, new UserLink(ISSUER, "sub", value), null))
            .as(value)
            .isNull();
        assertThat(userRepository.findLinkedUser(new UserLink(ISSUER, "sub", value), null))
            .as(value)
            .isNull();
      }
      UserLink exact = new UserLink(ISSUER, "sub", "spark-b");
      assertThat(userRepository.linkUserByExternalId(IDP, "spark-b", exact, null).getId())
          .isEqualTo(user.getId());
    } finally {
      if (isMySql) {
        alterExternalIdCollation("utf8mb4_0900_bin");
      }
    }
  }

  private static void alterExternalIdCollation(String collation) {
    try (var session = sessionFactory.openSession()) {
      var transaction = session.beginTransaction();
      session
          .createNativeMutationQuery(
              "ALTER TABLE uc_users MODIFY external_id varchar(255) COLLATE " + collation)
          .executeUpdate();
      transaction.commit();
    }
  }

  @Test
  void linkUserByExternalIdRefusesATokenIssuedBeforeTheReactivation() {
    var user =
        userRepository.createUser(
            CreateUser.builder()
                .name("Rehired machine")
                .email("rehired-machine@example.com")
                .externalId("ext-rehired")
                .build());
    UserLink link = new UserLink(ISSUER, "sub", "ext-rehired");
    userRepository.updateUser(user.getId(), UpdateUser.builder().active(false).build());
    userRepository.updateUser(user.getId(), UpdateUser.builder().active(true).build());

    assertThat(
            userRepository.linkUserByExternalId(
                IDP, "ext-rehired", link, Instant.now().minusSeconds(60)))
        .isNull();
    assertThat(userRepository.linkUserByExternalId(IDP, "ext-rehired", link, null)).isNull();
    assertThat(
            userRepository
                .linkUserByExternalId(
                    IDP, "ext-rehired", link, Instant.now().truncatedTo(ChronoUnit.SECONDS))
                .getId())
        .isEqualTo(user.getId());
  }

  @Test
  void reactivationSkewAcceptsATokenIssuedJustBeforeTheReactivation() {
    UserRepository withSkew = new UserRepository(null, sessionFactory, 30);
    Instant reactivatedAt = Instant.parse("2026-12-01T10:00:00Z");
    Instant tenSecondsBefore = reactivatedAt.minusSeconds(10);
    Instant fortySecondsBefore = reactivatedAt.minusSeconds(40);
    UserLink link = new UserLink(ISSUER, "uid", "00u-skew");
    userRepository.createUser(CreateUser.builder().name("Skew").email("skew@example.com").build());
    setReactivatedEpochSecond("skew@example.com", reactivatedAt);

    // The default is strict, and says why it refuses.
    assertThat(userRepository.linkUser(IDP, "skew@example.com", link, tenSecondsBefore)).isNull();
    assertThat(userRepository.isIssuedBeforeReactivation(IDP, "skew@example.com", tenSecondsBefore))
        .isTrue();
    // Skew 30 accepts 10 seconds before, not 40.
    assertThat(withSkew.linkUser(IDP, "skew@example.com", link, fortySecondsBefore)).isNull();
    assertThat(withSkew.isIssuedBeforeReactivation(IDP, "skew@example.com", fortySecondsBefore))
        .isTrue();
    assertThat(withSkew.isIssuedBeforeReactivation(IDP, "skew@example.com", tenSecondsBefore))
        .isFalse();
    assertThat(withSkew.linkUser(IDP, "skew@example.com", link, tenSecondsBefore)).isNotNull();
    assertThat(withSkew.findLinkedUser(link, tenSecondsBefore)).isNotNull();
    // A linked row is not refused for its reactivation by the first link's check.
    assertThat(withSkew.isIssuedBeforeReactivation(IDP, "skew@example.com", fortySecondsBefore))
        .isFalse();

    // Another IdP's token isn't refused for the reactivation of a row it can't link (403).
    userRepository.createUser(
        CreateUser.builder().name("Owned").email("skew-owned@example.com").owner(IDP).build());
    setReactivatedEpochSecond("skew-owned@example.com", reactivatedAt);
    assertThat(
            userRepository.isIssuedBeforeReactivation(
                IDP, "skew-owned@example.com", tenSecondsBefore))
        .isTrue();
    assertThat(
            userRepository.isIssuedBeforeReactivation(
                "entra", "skew-owned@example.com", tenSecondsBefore))
        .isFalse();
  }

  @Test
  void findLinkedUserMatchesTheLinkExactlyOnAnyCollation() {
    // MySQL's default collation ignores case and accents; the test database's doesn't.
    boolean isMySql = testDatabase.jdbcUrl().startsWith("jdbc:mysql");
    if (isMySql) {
      alterLinkValueCollation("utf8mb4_0900_ai_ci");
    }
    try {
      var user =
          userRepository.createUser(
              CreateUser.builder().name("Alice").email("collation-link@example.com").build());
      userRepository.linkUser(
          IDP, "collation-link@example.com", new UserLink(ISSUER, "sub", "Alice"), null);

      assertThat(userRepository.findLinkedUser(new UserLink(ISSUER, "sub", "Alice"), null).getId())
          .isEqualTo(user.getId());
      assertThat(userRepository.findLinkedUser(new UserLink(ISSUER, "sub", "alice"), null))
          .isNull();
      assertThat(userRepository.findLinkedUser(new UserLink(ISSUER, "sub", "Alïce"), null))
          .isNull();
    } finally {
      if (isMySql) {
        alterLinkValueCollation("utf8mb4_0900_bin");
      }
    }
  }

  @Test
  void linkUserMatchesTheEmailExactlyOnAnyCollation() {
    // MySQL's default collation ignores case and accents; the test database's doesn't.
    boolean isMySql = testDatabase.jdbcUrl().startsWith("jdbc:mysql");
    if (isMySql) {
      alterEmailCollation("utf8mb4_0900_ai_ci");
    }
    try {
      var user =
          userRepository.createUser(
              CreateUser.builder().name("Alice").email("collation-email@example.com").build());
      UserLink link = new UserLink(ISSUER, "sub", "collation-email-sub");
      // An accent variant is another email; a case variant is the same one, as emails are stored
      // lower-case.
      String accented = "collatïon-email@example.com";
      assertThat(userRepository.linkUser(IDP, accented, link, null)).isNull();
      assertThat(userRepository.isIssuedBeforeReactivation(IDP, accented, null)).isFalse();
      assertThat(userRepository.linkUser(IDP, "Collation-Email@example.com", link, null).getId())
          .isEqualTo(user.getId());

      var reactivated =
          userRepository.createUser(
              CreateUser.builder().name("Bob").email("collation-react@example.com").build());
      userRepository.updateUser(reactivated.getId(), UpdateUser.builder().active(false).build());
      userRepository.updateUser(reactivated.getId(), UpdateUser.builder().active(true).build());
      Instant old = Instant.now().minus(1, ChronoUnit.HOURS);
      assertThat(userRepository.isIssuedBeforeReactivation(IDP, "collatïon-react@example.com", old))
          .isFalse();
      assertThat(userRepository.isIssuedBeforeReactivation(IDP, "collation-react@example.com", old))
          .isTrue();
    } finally {
      if (isMySql) {
        alterEmailCollation("utf8mb4_0900_bin");
      }
    }
  }

  @Test
  void pinnedUserIsLinkedOnlyByItsIssuerAndKeepsThePinOnTheLink() {
    // MySQL's default collation ignores case and accents; the test database's doesn't.
    boolean isMySql = testDatabase.jdbcUrl().startsWith("jdbc:mysql");
    if (isMySql) {
      alterPinnedIssuerCollation("utf8mb4_0900_ai_ci");
    }
    try {
      String pin = "https://tenant-a.example.com";
      var pinned =
          userRepository.createUser(
              CreateUser.builder().name("Pin").email("pinned@example.com").issuer(pin).build());
      var unpinned =
          userRepository.createUser(
              CreateUser.builder().name("Open").email("unpinned@example.com").build());
      assertThat(pinned.getIssuer()).isEqualTo(pin);
      assertThat(unpinned.getIssuer()).isNull();

      // A block with an issuer pattern links only a row pinned to the token's issuer, exactly.
      for (String issuer :
          new String[] {"https://tenant-b.example.com", "https://TENANT-A.example.com"}) {
        UserLink other = new UserLink(issuer, "sub", "pinned-sub");
        assertThat(userRepository.linkUser(IDP, "pinned@example.com", other, null, true))
            .as(issuer)
            .isNull();
        assertThat(userRepository.isNotPinnedTo(IDP, "pinned@example.com", issuer))
            .as(issuer)
            .isTrue();
        // Nor does an exact block link a row that is pinned to another issuer.
        assertThat(userRepository.linkUser(IDP, "pinned@example.com", other, null, false))
            .as(issuer)
            .isNull();
      }
      UserLink unpinnedLink = new UserLink(pin, "sub", "unpinned-sub");
      assertThat(userRepository.linkUser(IDP, "unpinned@example.com", unpinnedLink, null, true))
          .isNull();
      assertThat(userRepository.isNotPinnedTo(IDP, "unpinned@example.com", pin)).isTrue();
      assertThat(userRepository.getUser(pinned.getId()).getIssuer()).isEqualTo(pin);

      // A row that another IdP owns is not this IdP's to report: the plain 403, not the pin one.
      userRepository.createUser(
          CreateUser.builder()
              .name("Entras")
              .email("pin-entra-owned@example.com")
              .externalId("pin-entra-owned-ext")
              .owner("entra")
              .build());
      assertThat(userRepository.isNotPinnedTo(IDP, "pin-entra-owned@example.com", pin)).isFalse();
      assertThat(userRepository.isNotPinnedToByExternalId(IDP, "pin-entra-owned-ext", pin))
          .isFalse();
      UserLink link = new UserLink(pin, "sub", "pinned-sub");
      assertThat(userRepository.isNotPinnedTo(IDP, "pinned@example.com", pin)).isFalse();
      assertThat(userRepository.linkUser(IDP, "pinned@example.com", link, null, true).getId())
          .isEqualTo(pinned.getId());
      assertThat(userRepository.findLinkedUser(link, null).getId()).isEqualTo(pinned.getId());
      // Linked: the pin stays, and can't be changed or cleared; sending the same pin is a no-op.
      assertThat(userRepository.getUser(pinned.getId()).getIssuer()).isEqualTo(pin);
      for (String issuer : new String[] {"https://tenant-b.example.com", ""}) {
        assertThatThrownBy(
                () ->
                    userRepository.updateUser(
                        pinned.getId(), UpdateUser.builder().issuer(issuer).build()))
            .as(issuer)
            .isInstanceOf(BaseException.class)
            .hasMessage(
                "The issuer of pinned@example.com can't be changed: the user is already linked to"
                    + " an identity.");
      }
      assertThat(
              userRepository
                  .updateUser(pinned.getId(), UpdateUser.builder().issuer(pin).build())
                  .getIssuer())
          .isEqualTo(pin);
      assertThat(userRepository.findLinkedUser(link, null).getId()).isEqualTo(pinned.getId());

      // An exact block links an unpinned row, as before.
      assertThat(userRepository.linkUser(IDP, "unpinned@example.com", unpinnedLink, null, false))
          .isNotNull();

      // Reactivation unlinks the person but keeps the pin: a new token of the tenant links again.
      userRepository.updateUser(pinned.getId(), UpdateUser.builder().active(false).build());
      userRepository.updateUser(pinned.getId(), UpdateUser.builder().active(true).build());
      assertThat(userRepository.getUser(pinned.getId()).getIssuer()).isEqualTo(pin);
      assertThat(userRepository.findLinkedUser(link, null)).isNull();
      Instant later = Instant.now().plusSeconds(5);
      assertThat(
              userRepository.linkUser(
                  IDP, "pinned@example.com", new UserLink(pin, "sub", "rehired-sub"), later, true))
          .isNotNull();

      // A never pinned row that an exact block linked is free for another exact block after
      // its reactivation: only a pin keeps the tenant.
      var never =
          userRepository.createUser(
              CreateUser.builder().name("Never").email("never@example.com").build());
      String blockB = "https://tenant-b.example.com";
      assertThat(
              userRepository.linkUser(
                  IDP, "never@example.com", new UserLink(pin, "sub", "never-sub"), null, false))
          .isNotNull();
      userRepository.updateUser(never.getId(), UpdateUser.builder().active(false).build());
      userRepository.updateUser(never.getId(), UpdateUser.builder().active(true).build());
      assertThat(userRepository.getUser(never.getId()).getIssuer()).isNull();
      assertThat(
              userRepository.linkUser(
                  IDP,
                  "never@example.com",
                  new UserLink(blockB, "sub", "never-b-sub"),
                  later,
                  false))
          .isNotNull();

      // An unlinked row's pin is set and cleared.
      var open =
          userRepository.createUser(
              CreateUser.builder().name("Late").email("late@example.com").build());
      assertThat(
              userRepository
                  .updateUser(open.getId(), UpdateUser.builder().issuer(pin).build())
                  .getIssuer())
          .isEqualTo(pin);
      assertThat(
              userRepository
                  .updateUser(open.getId(), UpdateUser.builder().issuer("").build())
                  .getIssuer())
          .isNull();
      // An exact block links a row pinned to its own issuer too.
      userRepository.updateUser(open.getId(), UpdateUser.builder().issuer(pin).build());
      assertThat(
              userRepository.linkUser(
                  IDP, "late@example.com", new UserLink(pin, "sub", "late-sub"), null, false))
          .isNotNull();
    } finally {
      if (isMySql) {
        alterPinnedIssuerCollation("utf8mb4_0900_bin");
      }
    }
  }

  private static void alterPinnedIssuerCollation(String collation) {
    try (var session = sessionFactory.openSession()) {
      var transaction = session.beginTransaction();
      session
          .createNativeMutationQuery(
              "ALTER TABLE uc_users MODIFY pinned_issuer varchar(255) COLLATE " + collation)
          .executeUpdate();
      transaction.commit();
    }
  }

  private static void alterEmailCollation(String collation) {
    try (var session = sessionFactory.openSession()) {
      var transaction = session.beginTransaction();
      session
          .createNativeMutationQuery(
              "ALTER TABLE uc_users MODIFY email varchar(255) COLLATE " + collation)
          .executeUpdate();
      transaction.commit();
    }
  }

  private static void alterLinkValueCollation(String collation) {
    try (var session = sessionFactory.openSession()) {
      var transaction = session.beginTransaction();
      session
          .createNativeMutationQuery(
              "ALTER TABLE uc_users MODIFY link_value varchar(255) COLLATE " + collation)
          .executeUpdate();
      transaction.commit();
    }
  }

  @Test
  void linkUserRefusesAMissingDisabledOrIdpPrincipalRow() {
    // The admin row is refused too; the external-mode journey in AuthServiceAllowlistTest checks
    // it, because creating "admin" here would break the bootstrap test above.
    var disabled =
        userRepository.createUser(
            CreateUser.builder().name("Disabled").email("disabled-link@example.com").build());
    userRepository.updateUser(disabled.getId(), UpdateUser.builder().active(false).build());
    userRepository.createUser(CreateUser.builder().name("Okta").email("okta-scim-link").build());
    userRepository.setIdpName("okta-scim-link", "okta");

    for (String email :
        new String[] {"nobody-link@example.com", "disabled-link@example.com", "okta-scim-link"}) {
      UserLink link = new UserLink(ISSUER, "sub", "refused-" + email);
      assertThat(userRepository.linkUser(IDP, email, link, null)).as(email).isNull();
      assertThat(userRepository.findLinkedUser(link, null)).as(email).isNull();
    }
  }

  @Test
  void reactivationClearsTheLinkAndOtherUpdatesKeepIt() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Rehire").email("rehire@example.com").build());
    UserLink first = new UserLink(ISSUER, "uid", "00u-first");
    userRepository.linkUser(IDP, "rehire@example.com", first, null);

    // Okta sends active=true on a routine update of an active user; that keeps the link.
    userRepository.updateUser(
        user.getId(), UpdateUser.builder().name("Rehired").active(true).build());
    assertThat(userRepository.findLinkedUser(first, null).getId()).isEqualTo(user.getId());
    // Deactivation keeps it too.
    userRepository.updateUser(user.getId(), UpdateUser.builder().active(false).build());
    assertThat(userRepository.findLinkedUser(first, null).getId()).isEqualTo(user.getId());

    // Reactivation clears it, so the next first call links the (possibly new) identity, but only
    // with a token issued at or after the reactivation: an old unexpired token, or one without iat,
    // can't link the row first.
    Instant beforeReactivation = Instant.now().minusSeconds(60);
    userRepository.updateUser(user.getId(), UpdateUser.builder().active(true).build());
    assertThat(userRepository.findLinkedUser(first, null)).isNull();
    assertThat(userRepository.linkUser(IDP, "rehire@example.com", first, beforeReactivation))
        .isNull();
    assertThat(userRepository.linkUser(IDP, "rehire@example.com", first, null)).isNull();
    assertThat(userRepository.findLinkedUser(first, null)).isNull();
    UserLink rehire = new UserLink(ISSUER, "uid", "00u-rehire");
    // iat has whole seconds, so a token issued in the second of the reactivation links.
    Instant issuedNow = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    assertThat(userRepository.linkUser(IDP, "rehire@example.com", rehire, issuedNow).getId())
        .isEqualTo(user.getId());
    // The same rule holds on every later lookup of the link.
    assertThat(userRepository.findLinkedUser(rehire, issuedNow).getId()).isEqualTo(user.getId());
    assertThat(userRepository.findLinkedUser(rehire, beforeReactivation)).isNull();
    assertThat(userRepository.findLinkedUser(rehire, null)).isNull();
  }

  @Test
  void reactivationTimeIsAnInstantAcrossTheDaylightSavingFallBack() {
    // In Los Angeles 2026-11-01 01:00-02:00 occurs twice. A reactivation at 09:10Z (01:10 PST)
    // must refuse a token issued at 08:30Z (01:30 PDT), 40 minutes earlier. A wall-clock column
    // fails this only when the JVM runs in such a zone (-Duser.timezone=America/Los_Angeles).
    userRepository.createUser(CreateUser.builder().name("Dst").email("dst@example.com").build());
    UserLink link = new UserLink(ISSUER, "uid", "00u-dst");
    userRepository.linkUser(IDP, "dst@example.com", link, null);
    setReactivatedEpochSecond("dst@example.com", Instant.parse("2026-11-01T09:10:00Z"));

    assertThat(userRepository.findLinkedUser(link, Instant.parse("2026-11-01T08:30:00Z"))).isNull();
    assertThat(userRepository.findLinkedUser(link, Instant.parse("2026-11-01T09:09:59Z"))).isNull();
    assertThat(userRepository.findLinkedUser(link, Instant.parse("2026-11-01T09:10:00Z")))
        .isNotNull();
  }

  /** Sets the row's reactivation time directly: the repository only sets it to the current time. */
  private static void setReactivatedEpochSecond(String email, Instant reactivatedAt) {
    try (var session = sessionFactory.openSession()) {
      var transaction = session.beginTransaction();
      session
          .createMutationQuery(
              "UPDATE UserDAO SET reactivatedEpochSecond = :at WHERE email = :email")
          .setParameter("at", reactivatedAt.getEpochSecond())
          .setParameter("email", email)
          .executeUpdate();
      transaction.commit();
    }
  }

  @Test
  void linkUserOfAnIdentityLinkedToAnotherRowLinksNothing() {
    var rowA =
        userRepository.createUser(
            CreateUser.builder().name("A").email("dup-a@example.com").build());
    userRepository.createUser(CreateUser.builder().name("B").email("dup-b@example.com").build());
    UserLink link = new UserLink(ISSUER, "sub", "shared-identity");

    assertThat(userRepository.linkUser(IDP, "dup-a@example.com", link, null).getId())
        .isEqualTo(rowA.getId());
    // The unique key on the link columns refuses the second row: a null result, not an exception.
    assertThat(userRepository.linkUser(IDP, "dup-b@example.com", link, null)).isNull();
    assertThat(userRepository.findLinkedUser(link, null).getId()).isEqualTo(rowA.getId());
  }

  @Test
  void linkUserLinksAnIdpOwnedRowOnlyThroughItsOwnIdp() {
    var admins =
        userRepository.createUser(
            CreateUser.builder().name("Admins").email("admin-owned@example.com").build());
    var oktas =
        userRepository.createUser(
            CreateUser.builder().name("Oktas").email("okta-owned@example.com").owner(IDP).build());

    // Another IdP's token can't link a row the IdP owns.
    UserLink entraLink = new UserLink("https://entra.example.com", "oid", "entra-okta-owned");
    assertThat(userRepository.linkUser("entra", "okta-owned@example.com", entraLink, null))
        .isNull();
    assertThat(userRepository.findLinkedUser(entraLink, null)).isNull();
    assertThat(
            userRepository
                .linkUser(
                    IDP, "okta-owned@example.com", new UserLink(ISSUER, "uid", "00u-okta"), null)
                .getId())
        .isEqualTo(oktas.getId());
    // A row the admin owns links through any IdP.
    UserLink adminsLink = new UserLink("https://entra.example.com", "oid", "entra-admin-owned");
    assertThat(
            userRepository.linkUser("entra", "admin-owned@example.com", adminsLink, null).getId())
        .isEqualTo(admins.getId());
  }

  @Test
  void linkUserComparesTheOwnerExactlyOnAnyCollation() {
    // MySQL's default collation ignores case and accents; the test database's doesn't.
    boolean isMySql = testDatabase.jdbcUrl().startsWith("jdbc:mysql");
    if (isMySql) {
      alterOwnerCollation("utf8mb4_0900_ai_ci");
    }
    try {
      userRepository.createUser(
          CreateUser.builder().name("Lower").email("owner-okta@example.com").owner(IDP).build());
      userRepository.createUser(
          CreateUser.builder()
              .name("Upper")
              .email("owner-admin@example.com")
              .owner("Admin")
              .build());

      // The IdP Okta is not okta, and a row owned by Admin is not the admin's.
      UserLink oktaUpper = new UserLink("https://okta-upper.example.com", "uid", "00u-upper");
      assertThat(userRepository.linkUser("Okta", "owner-okta@example.com", oktaUpper, null))
          .isNull();
      UserLink entra = new UserLink("https://entra.example.com", "oid", "entra-admin-upper");
      assertThat(userRepository.linkUser("entra", "owner-admin@example.com", entra, null)).isNull();
      assertThat(userRepository.findLinkedUser(oktaUpper, null)).isNull();
      assertThat(userRepository.findLinkedUser(entra, null)).isNull();
    } finally {
      if (isMySql) {
        alterOwnerCollation("utf8mb4_0900_bin");
      }
    }
  }

  @Test
  void linkUserReturnsTheRowAsStoredAfterAConcurrentReactivation() {
    String email = "reactivated-between@example.com";
    var user = userRepository.createUser(CreateUser.builder().name("R").email(email).build());
    userRepository.updateUser(user.getId(), UpdateUser.builder().active(false).build());
    // SCIM reactivates the row between linkUser's read and its update.
    UserRepository racing = spy(userRepository);
    doAnswer(
            invocation -> {
              Object read = invocation.callRealMethod();
              userRepository.updateUser(user.getId(), UpdateUser.builder().active(true).build());
              return read;
            })
        .when(racing)
        .findIdExactly(any(), eq("email"), eq(email), any(), any(), anyBoolean(), any());
    Instant issuedLater = Instant.now().plusSeconds(60);

    User linked =
        racing.linkUser(IDP, email, new UserLink(ISSUER, "uid", "00u-between"), issuedLater);

    assertThat(linked.getState()).isEqualTo(User.StateEnum.ENABLED);
  }

  private static void alterOwnerCollation(String collation) {
    try (var session = sessionFactory.openSession()) {
      var transaction = session.beginTransaction();
      session
          .createNativeMutationQuery(
              "ALTER TABLE uc_users MODIFY owner varchar(255) NOT NULL COLLATE " + collation)
          .executeUpdate();
      transaction.commit();
    }
  }

  @Test
  void createLinkedUserCreatesARowOwnedByTheIdpUnlessTheEmailHasOne() {
    UserLink link = new UserLink(ISSUER, "uid", "00u-new");
    User created = userRepository.createLinkedUser(IDP, "new-person@example.com", link);

    assertThat(created.getEmail()).isEqualTo("new-person@example.com");
    assertThat(created.getName()).isEqualTo("new-person@example.com");
    assertThat(created.getOwner()).isEqualTo(IDP);
    assertThat(created.getState()).isEqualTo(User.StateEnum.ENABLED);
    assertThat(created.getIdpName()).isNull();
    assertThat(created.getIssuer()).isNull();
    assertThat(userRepository.hasUserWithEmail("new-person@example.com")).isTrue();
    assertThat(userRepository.hasUserWithEmail("nobody@example.com")).isFalse();
    assertThat(userRepository.getUserByEmail("new-person@example.com").getId())
        .isEqualTo(created.getId());
    assertThat(userRepository.findLinkedUser(link, null).getId()).isEqualTo(created.getId());
    // An IdP owns it, so it can't become a SCIM principal later.
    assertSetIdpNameRefused(
        "new-person@example.com",
        ErrorCode.FAILED_PRECONDITION,
        "new-person@example.com is managed by identity provider okta; the SCIM principal must be a"
            + " user the admin owns");

    // A row with the email exists (any owner or state): nothing is created.
    var disabled =
        userRepository.createUser(
            CreateUser.builder().name("Gone").email("gone@example.com").owner(IDP).build());
    userRepository.updateUser(disabled.getId(), UpdateUser.builder().active(false).build());
    userRepository.createUser(
        CreateUser.builder()
            .name("Entras")
            .email("entra-owned@example.com")
            .owner("entra")
            .build());
    userRepository.createUser(CreateUser.builder().name("Okta").email("okta-scim-create").build());
    userRepository.setIdpName("okta-scim-create", IDP);
    for (String email :
        new String[] {
          "new-person@example.com",
          "gone@example.com",
          "entra-owned@example.com",
          "okta-scim-create"
        }) {
      UserLink other = new UserLink(ISSUER, "uid", "00u-other-" + email);
      assertThat(userRepository.createLinkedUser(IDP, email, other)).as(email).isNull();
      assertThat(userRepository.findLinkedUser(other, null)).as(email).isNull();
    }
    assertThat(userRepository.getUserByEmail("gone@example.com").getState())
        .isEqualTo(User.StateEnum.DISABLED);
  }

  @Test
  void createLinkedUserReturnsNullWhenTheLinkBelongsToAnotherRow() {
    UserLink link = new UserLink(ISSUER, "uid", "00u-taken");
    assertThat(userRepository.createLinkedUser(IDP, "first@example.com", link)).isNotNull();

    // The same identity under another email hits the link key: null, not an exception.
    assertThat(userRepository.createLinkedUser(IDP, "second@example.com", link)).isNull();

    assertThat(userRepository.listUsers(0, 1000, u -> "second@example.com".equals(u.getEmail())))
        .isEmpty();
    assertThat(userRepository.findLinkedUser(link, null).getEmail()).isEqualTo("first@example.com");
  }

  @Test
  void updateUserKeepsALinkCommittedAfterItsRead() throws Exception {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Raced").email("raced@example.com").build());
    UUID id = UUID.fromString(user.getId());
    UserLink link = new UserLink(ISSUER, "sub", "raced-link");

    testDatabase.runBlockedByHeldWrite(
        held -> {
          TestDatabase.setColumn(held, UserDAO.class, id, "linkIssuer", link.issuer());
          TestDatabase.setColumn(held, UserDAO.class, id, "linkClaim", link.claim());
          TestDatabase.setColumn(held, UserDAO.class, id, "linkValue", link.value());
        },
        () -> userRepository.updateUser(user.getId(), UpdateUser.builder().name("R2").build()));

    assertThat(userRepository.getUser(user.getId()).getName()).isEqualTo("R2");
    assertThat(userRepository.findLinkedUser(link, null)).isNotNull();
  }

  @Test
  void setIdpNameKeepsALinkCommittedAfterItsRead() throws Exception {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Raced").email("raced-idp@example.com").build());
    UUID id = UUID.fromString(user.getId());
    UserLink link = new UserLink(ISSUER, "sub", "raced-idp-link");

    testDatabase.runBlockedByHeldWrite(
        held -> {
          TestDatabase.setColumn(held, UserDAO.class, id, "linkIssuer", link.issuer());
          TestDatabase.setColumn(held, UserDAO.class, id, "linkClaim", link.claim());
          TestDatabase.setColumn(held, UserDAO.class, id, "linkValue", link.value());
        },
        () -> userRepository.setIdpName("raced-idp@example.com", "okta"));

    assertThat(userRepository.getUser(user.getId()).getIdpName()).isEqualTo("okta");
    assertThat(userRepository.findLinkedUser(link, null)).isNotNull();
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
