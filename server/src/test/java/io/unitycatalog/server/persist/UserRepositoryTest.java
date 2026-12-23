package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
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
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.model.UpdateUser;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.persist.utils.UniqueViolations;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.exception.ConstraintViolationException;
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
  void updateUserRejectsAnEmailThatOutgrowsTheColumnWhenLowerCased() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Short").email("short@example.com").build());
    // 255 characters; the dotted capital I lower-cases to two, so the stored value would be 256.
    String email = "İ" + "b".repeat(242) + "@example.com";
    assertThatThrownBy(
            () ->
                userRepository.updateUser(user.getId(), UpdateUser.builder().email(email).build()))
        .isInstanceOf(BaseException.class)
        .satisfies(
            e ->
                assertThat(((BaseException) e).getErrorCode())
                    .isEqualTo(ErrorCode.INVALID_ARGUMENT));
    assertThat(userRepository.getUser(user.getId()).getEmail()).isEqualTo("short@example.com");
  }

  @Test
  void updateUserCarriesTheEmailOverToWhatTheUserOwnsCreatedOrUpdated() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Carried").email("carried@example.com").build());
    sessionFactory.inTransaction(
        session -> {
          session.persist(catalog("theirs", "carried@example.com"));
          session.persist(catalog("other", "other@example.com"));
        });

    userRepository.updateUser(
        user.getId(), UpdateUser.builder().email("moved@example.com").build());

    assertThat(catalogEmails("theirs")).containsOnly("moved@example.com");
    assertThat(catalogEmails("other")).containsOnly("other@example.com");
  }

  private static CatalogInfoDAO catalog(String name, String email) {
    return CatalogInfoDAO.builder()
        .id(UUID.randomUUID())
        .name(name)
        .owner(email)
        .createdBy(email)
        .updatedBy(email)
        .createdAt(new Date())
        .build();
  }

  /** The owner, created_by and updated_by of the catalog. */
  private static List<String> catalogEmails(String name) {
    return sessionFactory.fromTransaction(
        session -> {
          CatalogInfoDAO catalog =
              session
                  .createQuery("FROM CatalogInfoDAO WHERE name = :name", CatalogInfoDAO.class)
                  .setParameter("name", name)
                  .uniqueResult();
          return List.of(catalog.getOwner(), catalog.getCreatedBy(), catalog.getUpdatedBy());
        });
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
  void updateUserLosingTheEmailRaceIsAlreadyExists() {
    var a =
        userRepository.createUser(
            CreateUser.builder().name("Race A").email("race-a@example.com").build());
    userRepository.createUser(
        CreateUser.builder().name("Race B").email("race-b@example.com").build());
    // The other writer has not committed yet, so the email pre-check finds nobody.
    UserRepository racing = spy(userRepository);
    doReturn(null).when(racing).getUserByEmail(any(Session.class), eq("race-b@example.com"));

    for (String externalId : Arrays.asList(null, "race-ext")) {
      assertThatThrownBy(
              () ->
                  racing.updateUser(
                      a.getId(),
                      UpdateUser.builder()
                          .email("race-b@example.com")
                          .externalId(externalId)
                          .build()))
          .isInstanceOf(BaseException.class)
          .satisfies(
              e -> {
                assertThat(((BaseException) e).getErrorCode()).isEqualTo(ErrorCode.ALREADY_EXISTS);
                assertThat(e).hasMessageContaining("User already exists: race-b@example.com");
              });
    }

    // Creating a user hits the same race.
    assertThatThrownBy(
            () ->
                racing.createUser(
                    CreateUser.builder().name("Race C").email("race-b@example.com").build()))
        .isInstanceOf(BaseException.class)
        .satisfies(
            e -> {
              assertThat(((BaseException) e).getErrorCode()).isEqualTo(ErrorCode.ALREADY_EXISTS);
              assertThat(e).hasMessageContaining("User already exists: race-b@example.com");
            });
  }

  private long tokenNotBefore(String email) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> userRepository.getUserByEmail(session, email).tokenNotBeforeEpochSecond(),
        "Failed to get token validity of user",
        /* readOnly= */ true);
  }

  @Test
  void tokenNotBeforeFollowsTheUserRowAndItsEmail() throws InterruptedException {
    String email = "floor-a@example.com";
    long beforeCreate = System.currentTimeMillis() / 1000;
    var user = userRepository.createUser(CreateUser.builder().name("Floor").email(email).build());
    assertThat(tokenNotBefore(email))
        .isEqualTo(user.getCreatedAt() / 1000)
        .isGreaterThanOrEqualTo(beforeCreate);

    // Another field does not move it.
    Thread.sleep(1100);
    userRepository.updateUser(user.getId(), UpdateUser.builder().name("Renamed").build());
    assertThat(tokenNotBefore(email)).isEqualTo(user.getCreatedAt() / 1000);

    // A new email moves it to the change, so a token minted for the old email is stale.
    UpdateUser newEmail = UpdateUser.builder().email("floor-b@example.com").build();
    long beforeChange = System.currentTimeMillis() / 1000;
    userRepository.updateUser(user.getId(), newEmail);
    assertThat(tokenNotBefore("floor-b@example.com")).isGreaterThanOrEqualTo(beforeChange);

    // The same email set again is no change.
    long moved = tokenNotBefore("floor-b@example.com");
    Thread.sleep(1100);
    userRepository.updateUser(user.getId(), newEmail);
    assertThat(tokenNotBefore("floor-b@example.com")).isEqualTo(moved);

    // A user created again with a deleted user's email is a new row.
    userRepository.deleteUser(user.getId());
    var recreated =
        userRepository.createUser(
            CreateUser.builder().name("Floor 2").email("floor-b@example.com").build());
    assertThat(tokenNotBefore("floor-b@example.com"))
        .isEqualTo(recreated.getCreatedAt() / 1000)
        .isGreaterThan(moved);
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
}
