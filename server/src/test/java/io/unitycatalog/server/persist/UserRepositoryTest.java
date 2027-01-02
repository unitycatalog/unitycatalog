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

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.control.model.User;
import io.unitycatalog.server.auth.JCasbinAuthorizer;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.UnityAccessUtil;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.ModelVersionInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.model.UpdateUser;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.persist.utils.UniqueViolations;
import io.unitycatalog.server.service.AuthDecorator;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;

class UserRepositoryTest {

  private static SessionFactory sessionFactory;
  private static UserRepository userRepository;
  @TempDatabase private static TestDatabase testDatabase;

  @BeforeAll
  static void setUp() throws Exception {
    sessionFactory = testDatabase.sessionFactory();
    // The policy table exists once an authorizer has started, as it has on a server that enforces
    // authorization.
    try (JCasbinAuthorizer ignored =
        new JCasbinAuthorizer(
            testDatabase.hibernateConfigurator(), new ServerProperties(new Properties()))) {
      userRepository = new UserRepository(null, sessionFactory, true);
    }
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
  void updateUserCarriesTheEmailOverToWhatIsTiedToTheUsersId() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Carried").email("carried@example.com").build());
    var other =
        userRepository.createUser(
            CreateUser.builder().name("Other").email("other@example.com").build());
    sessionFactory.inTransaction(
        session -> {
          // The owner is tied to the user by the OWNER grant on the object, the creator of a
          // staging table by its creator id. Another user's objects carry other ids.
          persistCatalog(session, "theirs", "carried@example.com", user.getId());
          persistCatalog(session, "other", "other@example.com", other.getId());
          persistStagingTable(session, "theirs-stage", "carried@example.com", user.getId());
          persistStagingTable(session, "other-stage", "carried@example.com", other.getId());
        });

    userRepository.updateUser(
        user.getId(), UpdateUser.builder().email("moved@example.com").build());

    // Nothing ties created_by or updated_by of a catalog to a user id, so they stay.
    assertThat(catalogEmails("theirs"))
        .containsExactly("moved@example.com", "carried@example.com", "carried@example.com");
    assertThat(catalogEmails("other")).containsOnly("other@example.com");
    assertThat(stagingTableCreator("theirs-stage")).isEqualTo("moved@example.com");
    assertThat(stagingTableCreator("other-stage")).isEqualTo("carried@example.com");
  }

  /** Without authorization there is no grant table, and an email change must still succeed. */
  @Nested
  class WithoutAuthorization {
    @TempDatabase private TestDatabase freshDatabase;

    @Test
    void emailChangeSucceedsWithoutTheGrantTable() {
      SessionFactory factory = freshDatabase.sessionFactory();
      UserRepository repository = new UserRepository(null, factory, false);
      var user =
          repository.createUser(
              CreateUser.builder().name("NoAuth").email("noauth@example.com").build());
      factory.inTransaction(
          session -> session.persist(catalog("noauth-cat", "noauth@example.com")));

      repository.updateUser(
          user.getId(), UpdateUser.builder().email("noauth-moved@example.com").build());

      assertThat(repository.getUser(user.getId()).getEmail()).isEqualTo("noauth-moved@example.com");
      String owner =
          factory.fromTransaction(
              session ->
                  session
                      .createQuery("FROM CatalogInfoDAO WHERE name = :n", CatalogInfoDAO.class)
                      .setParameter("n", "noauth-cat")
                      .uniqueResult()
                      .getOwner());
      assertThat(owner).isEqualTo("noauth@example.com");
    }
  }

  @Test
  void commitLoadedBeforeARenameKeepsThePinnedCreatorId() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Pinned").email("pinned@example.com").build());
    UUID userId = UUID.fromString(user.getId());
    // A staging table from before creator ids were stored.
    sessionFactory.inTransaction(
        session -> {
          persistStagingTable(session, "legacy-stage", "pinned@example.com", user.getId());
          session
              .createMutationQuery("UPDATE StagingTableDAO SET createdById = NULL WHERE name = :n")
              .setParameter("n", "legacy-stage")
              .executeUpdate();
        });

    try (Session commit = sessionFactory.openSession()) {
      commit.beginTransaction();
      // The create transaction reads the row, as commitStagingTable does, before the rename.
      StagingTableDAO staged =
          commit
              .createQuery("FROM StagingTableDAO WHERE name = :name", StagingTableDAO.class)
              .setParameter("name", "legacy-stage")
              .uniqueResult();
      userRepository.updateUser(
          user.getId(), UpdateUser.builder().email("pinned-moved@example.com").build());
      staged.setStageCommitted(true);
      commit.getTransaction().commit();
    }

    sessionFactory.inTransaction(
        session -> {
          StagingTableDAO row =
              session
                  .createQuery("FROM StagingTableDAO WHERE name = :name", StagingTableDAO.class)
                  .setParameter("name", "legacy-stage")
                  .uniqueResult();
          assertThat(row.isStageCommitted()).isTrue();
          assertThat(row.getCreatedById()).isEqualTo(userId);
        });
  }

  @Test
  void finalizeLoadedBeforeARenameKeepsThePinnedModelVersionCreatorId() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("PinnedMv").email("pinned-mv@example.com").build());
    UUID userId = UUID.fromString(user.getId());
    UUID versionId = UUID.randomUUID();
    sessionFactory.inTransaction(
        session -> {
          ModelVersionInfoDAO version = new ModelVersionInfoDAO();
          version.setId(versionId);
          version.setRegisteredModelId(UUID.randomUUID());
          version.setVersion(1L);
          version.setStatus("PENDING_REGISTRATION");
          version.setCreatedAt(new Date());
          version.setCreatedBy("pinned-mv@example.com");
          session.persist(version);
        });

    try (Session commit = sessionFactory.openSession()) {
      commit.beginTransaction();
      ModelVersionInfoDAO loaded = commit.get(ModelVersionInfoDAO.class, versionId);
      userRepository.updateUser(
          user.getId(), UpdateUser.builder().email("pinned-mv-moved@example.com").build());
      loaded.setStatus("READY");
      commit.getTransaction().commit();
    }

    sessionFactory.inTransaction(
        session -> {
          ModelVersionInfoDAO row = session.get(ModelVersionInfoDAO.class, versionId);
          assertThat(row.getStatus()).isEqualTo("READY");
          assertThat(row.getCreatedById()).isEqualTo(userId);
        });
  }

  @Test
  void secondEmailChangeMovesTheOwnerTheFirstChangeMoved() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Twice").email("twice-x@example.com").build());
    sessionFactory.inTransaction(
        session -> {
          persistCatalog(session, "twice", "twice-x@example.com", user.getId());
          // The user and the catalog are an hour old, so a rename now is long after both.
          Date anHourAgo = new Date(System.currentTimeMillis() - 3_600_000);
          session
              .createMutationQuery("UPDATE UserDAO SET createdAt = :t WHERE id = :id")
              .setParameter("t", anHourAgo)
              .setParameter("id", UUID.fromString(user.getId()))
              .executeUpdate();
          session
              .createMutationQuery(
                  "UPDATE CatalogInfoDAO SET createdAt = :t, updatedAt = :t WHERE name = :n")
              .setParameter("t", anHourAgo)
              .setParameter("n", "twice")
              .executeUpdate();
        });

    userRepository.updateUser(
        user.getId(), UpdateUser.builder().email("twice-y@example.com").build());
    userRepository.updateUser(
        user.getId(), UpdateUser.builder().email("twice-z@example.com").build());

    assertThat(catalogOwner("twice")).isEqualTo("twice-z@example.com");
  }

  @Test
  void renamingAUserWhoReusedADeletedUsersEmailLeavesTheDeletedUsersLabels() {
    var first =
        userRepository.createUser(
            CreateUser.builder().name("First").email("reused@example.com").build());
    sessionFactory.inTransaction(
        session -> persistCatalog(session, "formerly", "reused@example.com", first.getId()));
    userRepository.deleteUser(first.getId());
    var second =
        userRepository.createUser(
            CreateUser.builder().name("Second").email("reused@example.com").build());
    // An edit by someone else writes updated_at, which says nothing about who owns the object.
    sessionFactory.inTransaction(
        session ->
            session
                .createMutationQuery("UPDATE CatalogInfoDAO SET updatedAt = :now WHERE name = :n")
                .setParameter("now", new Date())
                .setParameter("n", "formerly")
                .executeUpdate());

    userRepository.updateUser(
        second.getId(), UpdateUser.builder().email("next@example.com").build());

    assertThat(catalogEmails("formerly")).containsOnly("reused@example.com");
  }

  @Test
  void deletingAUserWithoutEmailIgnoresLegacyStagingRows() {
    var user = userRepository.createUser(CreateUser.builder().name("No email").build());
    sessionFactory.inTransaction(
        session -> {
          StagingTableDAO staging = new StagingTableDAO();
          staging.setDefaultFields();
          staging.setId(UUID.randomUUID());
          staging.setName("legacy-staging");
          staging.setStagingLocation("file:///tmp/legacy-staging");
          staging.setCreatedBy("someone@example.com");
          session.persist(staging);
        });

    userRepository.deleteUser(user.getId());

    assertThat(userRepository.findUser(UUID.fromString(user.getId()))).isEmpty();
  }

  private static void persistCatalog(Session session, String name, String email, String ownerId) {
    CatalogInfoDAO catalog = catalog(name, email);
    session.persist(catalog);
    JCasbinAuthorizer.addOwner(session, catalog.getId(), UUID.fromString(ownerId));
  }

  private static void persistStagingTable(
      Session session, String name, String createdBy, String createdById) {
    StagingTableDAO staging = new StagingTableDAO();
    staging.setDefaultFields();
    staging.setId(UUID.randomUUID());
    staging.setName(name);
    staging.setStagingLocation("file:///tmp/" + name);
    staging.setCreatedBy(createdBy);
    staging.setCreatedById(UUID.fromString(createdById));
    session.persist(staging);
  }

  private static String stagingTableCreator(String name) {
    return sessionFactory.fromTransaction(
        session ->
            session
                .createQuery("FROM StagingTableDAO WHERE name = :name", StagingTableDAO.class)
                .setParameter("name", name)
                .uniqueResult()
                .getCreatedBy());
  }

  private static String catalogOwner(String name) {
    return catalogEmails(name).get(0);
  }

  private static CatalogInfoDAO catalog(String name, String email) {
    return CatalogInfoDAO.builder()
        .id(UUID.randomUUID())
        .name(name)
        .owner(email)
        .createdBy(email)
        .updatedBy(email)
        .createdAt(new Date())
        .updatedAt(new Date())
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
  void findPrincipalIdIsTheAdmittedUserNotTheTokenEmailsHolder() {
    var admitted =
        userRepository.createUser(
            CreateUser.builder().name("Admitted").email("admitted-a@example.com").build());
    userRepository.createUser(
        CreateUser.builder().name("Holder").email("admitted-b@example.com").build());

    // The token names the second user's email, as it does when the first user's email moved.
    try (SafeCloseable ignored = admittedRequest("admitted-b@example.com", admitted).push()) {
      assertThat(userRepository.findPrincipalId()).isEqualTo(UUID.fromString(admitted.getId()));
    }
  }

  @Test
  void creatorIsTheAdmittedUserWhoseEmailMovedAfterAdmission() {
    var admitted =
        userRepository.createUser(
            CreateUser.builder().name("Mover").email("creator-old@example.com").build());
    try (SafeCloseable ignored = admittedRequest("creator-old@example.com", admitted).push()) {
      userRepository.updateUser(
          admitted.getId(), UpdateUser.builder().email("creator-new@example.com").build());
      var holder =
          userRepository.createUser(
              CreateUser.builder().name("Holder").email("creator-old@example.com").build());
      UUID admittedId = UUID.fromString(admitted.getId());
      UUID holderId = UUID.fromString(holder.getId());

      String email = "creator-old@example.com";
      sessionFactory.inTransaction(
          session -> {
            assertThat(userRepository.findCreatorId(session, email)).isEqualTo(admittedId);
            assertThat(userRepository.isCreator(session, admittedId, null, email)).isTrue();
            assertThat(userRepository.isCreator(session, holderId, null, email)).isFalse();
          });
    }
  }

  @Test
  void noCreatorIdWhenTheAdmittedUserIsGoneAndTheEmailPassedOn() {
    var admitted =
        userRepository.createUser(
            CreateUser.builder().name("Gone").email("creator-gone@example.com").build());
    try (SafeCloseable ignored = admittedRequest("creator-gone@example.com", admitted).push()) {
      userRepository.deleteUser(admitted.getId());
      userRepository.createUser(
          CreateUser.builder().name("Next").email("creator-gone@example.com").build());

      assertThat(creatorId("creator-gone@example.com")).isNull();
    }
  }

  @Test
  void creatorOfARequestThatWasNotAdmittedIsFoundByEmail() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Direct").email("creator-direct@example.com").build());

    assertThat(creatorId("creator-direct@example.com")).isEqualTo(UUID.fromString(user.getId()));
  }

  private static UUID creatorId(String email) {
    return sessionFactory.fromTransaction(session -> userRepository.findCreatorId(session, email));
  }

  /** A request whose token names {@code tokenEmail}, admitted as {@code user}. */
  private static ServiceRequestContext admittedRequest(String tokenEmail, User user) {
    ServiceRequestContext request = ServiceRequestContext.of(HttpRequest.of(HttpMethod.GET, "/"));
    request.setAttr(
        AuthDecorator.DECODED_JWT_ATTR,
        JWT.decode(JWT.create().withSubject(tokenEmail).sign(Algorithm.none())));
    request.setAttr(AuthDecorator.PRINCIPAL_ID_ATTR, UUID.fromString(user.getId()));
    return request;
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
      UserRepository countingRepository = new UserRepository(null, countingFactory, false);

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

  /**
   * An update that cannot get the user row lock, or an email change that cannot get the lock on a
   * row it carries the email over to, in time is UNAVAILABLE and writes nothing.
   */
  @Test
  void updateUserLockTimeoutIsUnavailable() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Before").email("lock-timeout@example.com").build());
    Properties impatient = testDatabase.hibernatePropertiesWithLockTimeout(50);
    UserRepository impatientRepository =
        new UserRepository(
            null,
            testDatabase.openHibernateConfigurator(impatient).getSessionFactory(),
            /* authorizationEnabled= */ false);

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

    // An email change that cannot get the lock on an object the user owns, to carry the owner
    // label over, is UNAVAILABLE too.
    UUID catalogId = UUID.randomUUID();
    sessionFactory.inTransaction(
        session -> {
          CatalogInfoDAO catalog = catalog("lock-timeout", "lock-timeout@example.com");
          catalog.setId(catalogId);
          session.persist(catalog);
          JCasbinAuthorizer.addOwner(session, catalogId, UUID.fromString(user.getId()));
        });
    UserRepository impatientOwnerRepository =
        new UserRepository(
            null,
            testDatabase.openHibernateConfigurator(impatient).getSessionFactory(),
            /* authorizationEnabled= */ true);
    try (Session held = sessionFactory.openSession()) {
      Transaction transaction = held.beginTransaction();
      try {
        held.get(CatalogInfoDAO.class, catalogId, LockMode.PESSIMISTIC_WRITE);
        assertThatThrownBy(
                () ->
                    impatientOwnerRepository.updateUser(
                        user.getId(), UpdateUser.builder().email("moved-late@example.com").build()))
            .isInstanceOfSatisfying(
                BaseException.class,
                e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));
      } finally {
        transaction.rollback();
      }
    }

    assertThat(userRepository.getUser(user.getId()).getEmail())
        .isEqualTo("lock-timeout@example.com");
  }

  /** A delete that cannot lock a legacy staging row it pins to the user in time is UNAVAILABLE. */
  @Test
  void deleteUserPinLockTimeoutIsUnavailable() {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Gone").email("pin-timeout@example.com").build());
    UUID stagingId = UUID.randomUUID();
    sessionFactory.inTransaction(
        session -> {
          StagingTableDAO staging = new StagingTableDAO();
          staging.setDefaultFields();
          staging.setId(stagingId);
          staging.setName("pin-timeout");
          staging.setStagingLocation("file:///tmp/pin-timeout");
          staging.setCreatedBy("pin-timeout@example.com");
          session.persist(staging);
        });
    UserRepository impatientRepository =
        new UserRepository(
            null,
            testDatabase
                .openHibernateConfigurator(testDatabase.hibernatePropertiesWithLockTimeout(50))
                .getSessionFactory(),
            /* authorizationEnabled= */ false);

    try (Session held = sessionFactory.openSession()) {
      Transaction transaction = held.beginTransaction();
      try {
        held.get(StagingTableDAO.class, stagingId, LockMode.PESSIMISTIC_WRITE);
        assertThatThrownBy(() -> impatientRepository.deleteUser(user.getId()))
            .isInstanceOfSatisfying(
                BaseException.class,
                e -> assertThat(e.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE));
      } finally {
        transaction.rollback();
      }
    }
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

  @Test
  void profileUpdateRacingARenameKeepsTheNewEmail() throws Exception {
    var user =
        userRepository.createUser(
            CreateUser.builder().name("Lost").email("lost-a@example.com").build());
    // A rename commits after the profile update read the row and before it writes it.
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      UserRepository racing = spy(userRepository);
      Future<?>[] rename = new Future<?>[1];
      doAnswer(
              invocation -> {
                rename[0] =
                    executor.submit(
                        () ->
                            userRepository.updateUser(
                                user.getId(),
                                UpdateUser.builder().email("lost-b@example.com").build()));
                testDatabase.awaitLockWaitOrDone(rename[0]);
                return invocation.callRealMethod();
              })
          .when(racing)
          .getUserByEmail(any(Session.class), eq("lost-a@example.com"));

      racing.updateUser(
          user.getId(), UpdateUser.builder().name("Profile").email("lost-a@example.com").build());
      rename[0].get(30, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }

    var updated =
        sessionFactory.fromSession(session -> userRepository.getUserById(session, user.getId()));
    assertThat(updated.getName()).isEqualTo("Profile");
    assertThat(updated.getEmail()).isEqualTo("lost-b@example.com");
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

  /** A delete that waits for a concurrent rename of the user still removes the user. */
  @Test
  void deleteUserAfterWaitingForAConcurrentNameEditRemovesTheUser() throws Exception {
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

    assertThat(userRepository.findUser(UUID.fromString(user.getId()))).isEmpty();
  }
}
