package io.unitycatalog.server.persist;

import io.unitycatalog.control.model.User;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.persist.model.UpdateUser;
import io.unitycatalog.server.persist.model.UserLink;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.persist.utils.UniqueViolations;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.Names;
import io.unitycatalog.server.utils.ValidationUtils;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.exception.ConstraintViolationException;
import org.hibernate.query.MutationQuery;
import org.hibernate.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UserRepository {
  private static final Logger LOGGER = LoggerFactory.getLogger(UserRepository.class);
  private final SessionFactory sessionFactory;
  private static final PagedListingHelper<UserDAO> LISTING_HELPER =
      new PagedListingHelper<>(UserDAO.class);

  // How many seconds a token's iat may precede a user's reactivation and still link the row.
  private final int reactivationSkewSeconds;

  public UserRepository(Repositories repositories, SessionFactory sessionFactory) {
    this(repositories, sessionFactory, 0);
  }

  public UserRepository(
      Repositories repositories, SessionFactory sessionFactory, int reactivationSkewSeconds) {
    this.sessionFactory = sessionFactory;
    this.reactivationSkewSeconds = reactivationSkewSeconds;
  }

  public User createUser(CreateUser createUser) {
    // Lower-casing can lengthen an address (the dotted capital I becomes two characters).
    String email = Names.lower(createUser.getEmail());
    ValidationUtils.validateEmailLength(email);
    User user =
        new User()
            .id(UUID.randomUUID().toString())
            .name(createUser.getName())
            .email(email)
            .externalId(createUser.getExternalId())
            .owner(createUser.getOwner())
            .issuer(createUser.getIssuer())
            .state(
                Boolean.FALSE.equals(createUser.getActive())
                    ? User.StateEnum.DISABLED
                    : User.StateEnum.ENABLED)
            .createdAt(System.currentTimeMillis());

    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          if (getUserByEmail(session, user.getEmail()) != null) {
            throw new BaseException(
                ErrorCode.ALREADY_EXISTS, "User already exists: " + user.getEmail());
          }
          if (user.getExternalId() != null
              && getUserByExternalId(session, user.getExternalId()) != null) {
            throw new BaseException(
                ErrorCode.ALREADY_EXISTS,
                "User already exists with external id: " + user.getExternalId());
          }
          session.persist(UserDAO.from(user));
          // Check-then-insert lets two requests pass the checks together; the keys decide the race.
          UniqueViolations.flushOrAlreadyExists(
              session,
              Map.of(
                  "uc_users_email_key",
                  new UniqueViolations.Conflict(
                      ErrorCode.ALREADY_EXISTS, "User already exists: " + user.getEmail()),
                  "uc_users_external_id_key",
                  new UniqueViolations.Conflict(
                      ErrorCode.ALREADY_EXISTS,
                      "User already exists with external id: " + user.getExternalId())));
          return user;
        },
        "Failed to create user",
        /* readOnly= */ false);
  }

  public List<User> listUsers(int startIndex, int maxUsers, Predicate<User> filter) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          int count = 0;
          List<User> users = new ArrayList<>();

          Optional<String> nextPageToken = Optional.empty();
          boolean hasMore = true;
          while (users.size() < maxUsers && hasMore) {
            List<UserDAO> userDAOs =
                LISTING_HELPER.listEntity(session, Optional.empty(), nextPageToken, null);

            List<User> userBlock =
                userDAOs.stream()
                    .map(UserDAO::toUser)
                    .filter(filter::test)
                    .collect(Collectors.toList());

            if (count + userBlock.size() < startIndex) {
              // if we haven't reached the start index, skip the block
              count += userBlock.size();
            } else if (count >= startIndex) {
              // we've already reached the start index, add the whole block
              users.addAll(userBlock);
              count += userBlock.size();
            } else {
              // we'll reach the start index in this block somewhere.
              int firstIndex = startIndex - count;
              users.addAll(userBlock.subList(firstIndex, userBlock.size()));
              count += userBlock.size();
            }
            nextPageToken =
                Optional.ofNullable(
                    userDAOs.isEmpty() ? null : userDAOs.get(userDAOs.size() - 1).getName());
            hasMore = nextPageToken.isPresent();
          }

          return users.subList(0, Math.min(users.size(), maxUsers));
        },
        "Failed to list users",
        /* readOnly= */ true);
  }

  public User getUser(String id) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UserDAO userDAO = getUserById(session, id);
          if (userDAO == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "User not found: " + id);
          }
          return userDAO.toUser();
        },
        "Failed to get user",
        /* readOnly= */ true);
  }

  public UserDAO getUserById(Session session, String id) {
    Query<UserDAO> query = session.createQuery("FROM UserDAO WHERE id = :id", UserDAO.class);
    query.setParameter("id", UUID.fromString(id));
    query.setMaxResults(1);
    return query.uniqueResult();
  }

  public User getUserByEmail(String email) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UserDAO userDAO = getUserByEmail(session, email);
          if (userDAO == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "User not found: " + email);
          }
          return userDAO.toUser();
        },
        "Failed to get user by email",
        /* readOnly= */ true);
  }

  public User getUserByExternalId(String externalId) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UserDAO userDAO = getUserByExternalId(session, externalId);
          if (userDAO == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "User not found: " + externalId);
          }
          return userDAO.toUser();
        },
        "Failed to get user by external id",
        /* readOnly= */ true);
  }

  /** Emails are stored lower-case, so whatever case the caller has finds the user. */
  public UserDAO getUserByEmail(Session session, String email) {
    Query<UserDAO> query = session.createQuery("FROM UserDAO WHERE email = :email", UserDAO.class);
    query.setParameter("email", Names.lower(email));
    query.setMaxResults(1);
    return query.uniqueResult();
  }

  public UserDAO getUserByExternalId(Session session, String externalId) {
    Query<UserDAO> query =
        session.createQuery("FROM UserDAO WHERE externalId = :externalId", UserDAO.class);
    query.setParameter("externalId", externalId);
    query.setMaxResults(1);
    return query.uniqueResult();
  }

  public User updateUser(String id, UpdateUser updateUser) {
    return updateUser(id, updateUser, user -> {});
  }

  /**
   * Updates the user, writing only the values the locked row does not already hold. {@code
   * checkLocked} runs on the locked row before anything is written, so what it checks still holds
   * when the write commits; it refuses the update by throwing.
   */
  public User updateUser(String id, UpdateUser updateUser, Consumer<User> checkLocked) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          // Lock the row first: the checks below read its state and link, which a link or
          // reactivation that another transaction commits after an unlocked read would change.
          UserDAO userDAO = lockUser(session, UUID.fromString(id), id);
          checkLocked.accept(userDAO.toUser());
          Map<String, Object> changes = new HashMap<>();
          if (updateUser.getName() != null) {
            changes.put("name", updateUser.getName());
          }
          if (updateUser.getActive() != null) {
            // Reactivation clears the link: the IdP may reuse the row for a new person (a rehire),
            // so the next first call links whoever the IdP now names by this email, with a token
            // issued since (see linkUser). The pin stays: the tenant is the same.
            if (updateUser.getActive()
                && User.StateEnum.DISABLED.toString().equals(userDAO.getState())) {
              changes.put("linkIssuer", null);
              changes.put("linkClaim", null);
              changes.put("linkValue", null);
              changes.put("reactivatedEpochSecond", Instant.now().getEpochSecond());
            }
            changes.put(
                "state",
                updateUser.getActive()
                    ? User.StateEnum.ENABLED.toString()
                    : User.StateEnum.DISABLED.toString());
          }
          if (updateUser.getExternalId() != null) {
            UserDAO existingExternalIdUser =
                getUserByExternalId(session, updateUser.getExternalId());
            if (existingExternalIdUser != null
                && !existingExternalIdUser.getId().equals(userDAO.getId())) {
              throw new BaseException(
                  ErrorCode.ALREADY_EXISTS,
                  "User already exists with external id: " + updateUser.getExternalId());
            }
            changes.put("externalId", updateUser.getExternalId());
          }
          if (updateUser.getIssuer() != null) {
            String pin = updateUser.getIssuer().isEmpty() ? null : updateUser.getIssuer();
            // A reactivation in the same request has cleared the link (queued in changes).
            boolean isLinked = userDAO.getLinkClaim() != null && !changes.containsKey("linkClaim");
            if (isLinked && !Objects.equals(pin, userDAO.getPinnedIssuer())) {
              throw new BaseException(
                  ErrorCode.INVALID_ARGUMENT,
                  "The issuer of "
                      + userDAO.getEmail()
                      + " can't be changed: the user is already linked to an identity.");
            }
            changes.put("pinnedIssuer", pin);
          }
          writeChanges(session, userDAO, id, changes);
          return userDAO.toUser();
        },
        "Failed to update user",
        /* readOnly= */ false);
  }

  /**
   * Marks the user as the principal of the identity provider {@code idpName}, for its SCIM token.
   * Refuses the admin user, a user an identity provider owns (only the admin manages a principal),
   * and a user that is already the principal of another identity provider. The checks run on the
   * locked row, and only the IdP name is written, so a concurrent mint or deactivation is neither
   * missed nor undone.
   */
  public User setIdpName(String email, String idpName) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UserDAO found = getUserByEmail(session, email);
          if (found == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "User not found: " + email);
          }
          UserDAO userDAO = lockUser(session, found.getId(), email);
          // The stored email, so that a case variant of "admin" is refused as well.
          if ("admin".equals(userDAO.getEmail())) {
            throw new BaseException(
                ErrorCode.INVALID_ARGUMENT, "The admin user can't be an IdP principal.");
          }
          if (!IdentityUtils.ADMIN_OWNER.equals(userDAO.getOwner())) {
            throw new BaseException(
                ErrorCode.FAILED_PRECONDITION,
                String.format(
                    "%s is managed by identity provider %s; the SCIM principal must be a user the"
                        + " admin owns",
                    email, userDAO.getOwner()));
          }
          if (userDAO.getIdpName() != null && !userDAO.getIdpName().equals(idpName)) {
            throw new BaseException(
                ErrorCode.FAILED_PRECONDITION,
                String.format(
                    "User %s is already the IdP principal of %s, not %s.",
                    email, userDAO.getIdpName(), idpName));
          }
          writeChanges(session, userDAO, email, Map.of("idpName", idpName));
          return userDAO.toUser();
        },
        "Failed to set the IdP name of the user",
        /* readOnly= */ false);
  }

  /**
   * Returns the user linked to {@code link}, or null if no row is linked to it or the token was
   * issued before the row's last reactivation (see {@link #linkUser}).
   *
   * @param issuedAt the token's {@code iat}, or null if it has none
   */
  public User findLinkedUser(UserLink link, Instant issuedAt) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          Query<UserDAO> query =
              session.createQuery(
                  "FROM UserDAO WHERE linkIssuer = :issuer AND linkClaim = :claim"
                      + " AND linkValue = :value"
                      + issuedSinceReactivation(issuedAt),
                  UserDAO.class);
          query.setParameter("issuer", link.issuer());
          query.setParameter("claim", link.claim());
          query.setParameter("value", link.value());
          if (issuedAt != null) {
            query.setParameter("issuedAt", issuedAtWithSkew(issuedAt));
          }
          // A MySQL database at its default collation compares case- and accent-insensitively, so
          // the query can return a row for another identity; only an exact match is the link.
          return query.list().stream()
              .filter(
                  userDAO ->
                      link.equals(
                          new UserLink(
                              userDAO.getLinkIssuer(),
                              userDAO.getLinkClaim(),
                              userDAO.getLinkValue())))
              .findFirst()
              .map(UserDAO::toUser)
              .orElse(null);
        },
        "Failed to get user by link",
        /* readOnly= */ true);
  }

  /**
   * Links {@code link} to the user with {@code email}, in one conditional update, so concurrent
   * first calls link the row at most once. Only an ENABLED, unlinked row that is neither the
   * bootstrap admin nor an IdP principal is linked, and only if the admin or the identity provider
   * {@code idpName} owns it: another IdP's row is never linked through this one. A reactivated row
   * is linked only by a token issued at or after its reactivation (less the reactivation skew), so
   * a token issued before it (or without {@code iat}) can't link the row first. Both times are
   * compared in epoch seconds, so a token issued in the second of the reactivation links it.
   *
   * @param idpName the name of the identity provider that issued the token
   * @param issuedAt the token's {@code iat}, or null if it has none
   * @return the linked user, or null if no such row exists or {@code link} is already on another
   *     row
   */
  public User linkUser(String idpName, String email, UserLink link, Instant issuedAt) {
    return linkUser(idpName, email, link, issuedAt, /* requiresPin= */ false);
  }

  /**
   * As {@link #linkUser(String, String, UserLink, Instant)}; with {@code requiresPin}, links only a
   * row that is pinned to the issuer of {@code link} (see {@code UpdateUser.issuer}), as a block
   * with an issuer pattern must. Without it, a row that is not pinned to another issuer links.
   */
  public User linkUser(
      String idpName, String email, UserLink link, Instant issuedAt, boolean requiresPin) {
    return linkUnlinkedRow(
        session ->
            findIdExactly(
                idpName,
                "email",
                Names.lower(email),
                UserDAO::getEmail,
                link,
                requiresPin,
                session),
        requiresPin,
        link,
        issuedAt);
  }

  /**
   * As {@link #linkUser}, for the row whose external id is {@code externalId}: a machine's token
   * has no email, and its subject is the id that SCIM stored as the machine's external id.
   */
  public User linkUserByExternalId(
      String idpName, String externalId, UserLink link, Instant issuedAt) {
    return linkUserByExternalId(idpName, externalId, link, issuedAt, /* requiresPin= */ false);
  }

  /**
   * As {@link #linkUser(String, String, UserLink, Instant, boolean)}, for the row with {@code
   * externalId}.
   */
  public User linkUserByExternalId(
      String idpName, String externalId, UserLink link, Instant issuedAt, boolean requiresPin) {
    return linkUnlinkedRow(
        session ->
            findIdExactly(
                idpName,
                "externalId",
                externalId,
                UserDAO::getExternalId,
                link,
                requiresPin,
                session),
        requiresPin,
        link,
        issuedAt);
  }

  /**
   * The id of the row whose {@code field} is exactly {@code value} and that {@code link} may link,
   * or null. A MySQL database at its default collation compares case- and accents-insensitively, so
   * the query can return rows of other identities; only an exact match counts, and the update is
   * keyed by its id. Package-private so that a test can change the row after this read.
   */
  UUID findIdExactly(
      String idpName,
      String field,
      String value,
      Function<UserDAO, String> getter,
      UserLink link,
      boolean requiresPin,
      Session session) {
    return session
        .createQuery("FROM UserDAO WHERE " + field + " = :value", UserDAO.class)
        .setParameter("value", value)
        .list()
        .stream()
        .filter(userDAO -> value.equals(getter.apply(userDAO)))
        .filter(userDAO -> isOwnedByAdminOr(userDAO, idpName))
        .filter(userDAO -> isLinkableBy(userDAO, link, requiresPin))
        .map(UserDAO::getId)
        .findFirst()
        .orElse(null);
  }

  /**
   * Whether the admin or the identity provider {@code idpName} owns the row. The owner is compared
   * here, exactly: a MySQL database at its default collation would match okta to Okta, and admin to
   * Admin, in a query.
   */
  private static boolean isOwnedByAdminOr(UserDAO userDAO, String idpName) {
    return IdentityUtils.ADMIN_OWNER.equals(userDAO.getOwner())
        || idpName.equals(userDAO.getOwner());
  }

  /**
   * Whether the row is unlinked and either not pinned to another issuer, or, with {@code
   * requiresPin}, pinned to the issuer of {@code link}.
   */
  private static boolean isLinkableBy(UserDAO userDAO, UserLink link, boolean requiresPin) {
    boolean isPinnedToIssuer = link.issuer().equals(userDAO.getPinnedIssuer());
    return userDAO.getLinkValue() == null
        && (isPinnedToIssuer || (!requiresPin && userDAO.getPinnedIssuer() == null));
  }

  /**
   * Whether an enabled row with {@code email} that the admin or the identity provider {@code
   * idpName} owns is unlinked but not pinned to {@code issuer}, so that a block with an issuer
   * pattern can't link it.
   */
  public boolean isNotPinnedTo(String idpName, String email, String issuer) {
    return isNotPinnedTo(idpName, "email", Names.lower(email), UserDAO::getEmail, issuer);
  }

  /** Whether a row with {@code email} exists, whatever its owner or state. */
  public boolean hasUserWithEmail(String email) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> getUserByEmail(session, email) != null,
        "Failed to check for the user",
        /* readOnly= */ true);
  }

  /** As {@link #isNotPinnedTo(String, String, String)}, for the row with {@code externalId}. */
  public boolean isNotPinnedToByExternalId(String idpName, String externalId, String issuer) {
    return isNotPinnedTo(idpName, "externalId", externalId, UserDAO::getExternalId, issuer);
  }

  private boolean isNotPinnedTo(
      String idpName, String field, String value, Function<UserDAO, String> getter, String issuer) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session ->
            session
                .createQuery(
                    "FROM UserDAO WHERE "
                        + field
                        + " = :value AND linkValue IS NULL AND state = :enabled"
                        + " AND email <> 'admin' AND idpName IS NULL",
                    UserDAO.class)
                .setParameter("value", value)
                .setParameter("enabled", User.StateEnum.ENABLED.toString())
                .list()
                .stream()
                .filter(userDAO -> value.equals(getter.apply(userDAO)))
                .filter(userDAO -> isOwnedByAdminOr(userDAO, idpName))
                .anyMatch(userDAO -> !issuer.equals(userDAO.getPinnedIssuer())),
        "Failed to check the pin of the user",
        /* readOnly= */ true);
  }

  /** Links the row that {@code findId} returns the id of, if there is one. */
  private User linkUnlinkedRow(
      Function<Session, UUID> findId, boolean requiresPin, UserLink link, Instant issuedAt) {
    try {
      return TransactionManager.executeWithTransaction(
          sessionFactory,
          session -> {
            UUID id = findId.apply(session);
            if (id == null) {
              return null;
            }
            MutationQuery update =
                session
                    .createMutationQuery(
                        "UPDATE UserDAO SET linkIssuer = :issuer, linkClaim = :claim,"
                            + " linkValue = :value WHERE id = :match AND linkValue IS NULL"
                            + (requiresPin
                                ? " AND pinnedIssuer = :issuer"
                                : " AND (pinnedIssuer IS NULL OR pinnedIssuer = :issuer)")
                            + " AND state = :enabled AND email <> 'admin' AND idpName IS NULL"
                            + issuedSinceReactivation(issuedAt))
                    .setParameter("issuer", link.issuer())
                    .setParameter("claim", link.claim())
                    .setParameter("value", link.value())
                    .setParameter("match", id)
                    .setParameter("enabled", User.StateEnum.ENABLED.toString());
            if (issuedAt != null) {
              update.setParameter("issuedAt", issuedAtWithSkew(issuedAt));
            }
            if (update.executeUpdate() == 0) {
              return null;
            }
            // The row as updated: the read above, or another transaction, may have left it stale.
            UserDAO linkedUser = getUserById(session, id.toString());
            session.refresh(linkedUser);
            return linkedUser.toUser();
          },
          "Failed to link user",
          /* readOnly= */ false);
    } catch (RuntimeException e) {
      // A concurrent call linked this identity to another row (the link key).
      if (ExceptionUtils.indexOfType(e, ConstraintViolationException.class) < 0) {
        throw e;
      }
      return null;
    }
  }

  /**
   * Creates the user {@code email} on its first call through the identity provider {@code idpName},
   * owned by that IdP and linked to {@code link}, with no grants. Its name is the email until the
   * IdP's SCIM sets one. Nothing is created if a row with {@code email} exists, whatever its owner
   * or state, or if a concurrent call linked {@code link} first (the link key).
   *
   * @return the new user, or null if none was created
   */
  public User createLinkedUser(String idpName, String email, UserLink link) {
    try {
      User created =
          TransactionManager.executeWithTransaction(
              sessionFactory,
              session -> {
                if (getUserByEmail(session, email) != null) {
                  return null;
                }
                User user =
                    new User()
                        .id(UUID.randomUUID().toString())
                        .name(email)
                        .email(email)
                        .owner(idpName)
                        .state(User.StateEnum.ENABLED)
                        .createdAt(System.currentTimeMillis());
                UserDAO userDAO = UserDAO.from(user);
                userDAO.setLinkIssuer(link.issuer());
                userDAO.setLinkClaim(link.claim());
                userDAO.setLinkValue(link.value());
                session.persist(userDAO);
                return user;
              },
              "Failed to create user",
              /* readOnly= */ false);
      if (created != null) {
        LOGGER.info("Created user {} on its first call through {}", created.getId(), idpName);
      }
      return created;
    } catch (RuntimeException e) {
      // A concurrent first call of the same identity created its row first (the link key).
      // TODO(#2207): uc_users_email_key also refuses a concurrent first call of another identity
      // with the same email; until then both rows are created.
      if (ExceptionUtils.indexOfType(e, ConstraintViolationException.class) < 0) {
        throw e;
      }
      return null;
    }
  }

  /**
   * Whether {@link #linkUser} refuses a token of the identity provider {@code idpName} issued at
   * {@code issuedAt} only for the reactivation: the row with {@code email} is ENABLED and unlinked,
   * the admin or {@code idpName} owns it, and it was reactivated after the token was issued (less
   * the reactivation skew). A row another IdP owns is not this token's to learn about.
   */
  public boolean isIssuedBeforeReactivation(String idpName, String email, Instant issuedAt) {
    return isIssuedBeforeReactivation(
        idpName, "email", Names.lower(email), UserDAO::getEmail, issuedAt);
  }

  /**
   * As {@link #isIssuedBeforeReactivation(String, String, Instant)}, for {@link
   * #linkUserByExternalId}.
   */
  public boolean isIssuedBeforeReactivationByExternalId(
      String idpName, String externalId, Instant issuedAt) {
    return isIssuedBeforeReactivation(
        idpName, "externalId", externalId, UserDAO::getExternalId, issuedAt);
  }

  private boolean isIssuedBeforeReactivation(
      String idpName,
      String field,
      String value,
      Function<UserDAO, String> getter,
      Instant issuedAt) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          Query<UserDAO> query =
              session.createQuery(
                  "FROM UserDAO WHERE "
                      + field
                      + " = :value AND linkValue IS NULL"
                      + " AND state = :enabled AND email <> 'admin' AND idpName IS NULL"
                      + " AND reactivatedEpochSecond IS NOT NULL AND NOT ("
                      + issuedSinceReactivationCondition(issuedAt)
                      + ")",
                  UserDAO.class);
          query.setParameter("value", value);
          query.setParameter("enabled", User.StateEnum.ENABLED.toString());
          if (issuedAt != null) {
            query.setParameter("issuedAt", issuedAtWithSkew(issuedAt));
          }
          // Only an exact match (see findIdExactly), and only a row this IdP's token could link.
          return query.list().stream()
              .filter(userDAO -> value.equals(getter.apply(userDAO)))
              .anyMatch(userDAO -> isOwnedByAdminOr(userDAO, idpName));
        },
        "Failed to check the reactivation of the user",
        /* readOnly= */ true);
  }

  /**
   * The HQL condition that a token issued at {@code issuedAt} (bound as {@code :issuedAt}, from
   * {@link #issuedAtWithSkew}, when not null) was issued at or after the row's last reactivation;
   * without {@code iat}, only a row that was never reactivated passes.
   */
  private static String issuedSinceReactivationCondition(Instant issuedAt) {
    return issuedAt == null
        ? "reactivatedEpochSecond IS NULL"
        : "(reactivatedEpochSecond IS NULL OR reactivatedEpochSecond <= :issuedAt)";
  }

  private static String issuedSinceReactivation(Instant issuedAt) {
    return " AND " + issuedSinceReactivationCondition(issuedAt);
  }

  /** The token's {@code iat} in epoch seconds, moved later by the reactivation skew. */
  private long issuedAtWithSkew(Instant issuedAt) {
    return issuedAt.getEpochSecond() + reactivationSkewSeconds;
  }

  public void deleteUser(String id) {
    deleteUser(id, user -> {});
  }

  /**
   * Disables the user and removes its group memberships. {@code checkLocked} runs on the locked row
   * before anything is written; it refuses the delete by throwing.
   */
  public void deleteUser(String id, Consumer<User> checkLocked) {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UserDAO userDAO = lockUser(session, UUID.fromString(id), id);
          checkLocked.accept(userDAO.toUser());
          writeChanges(session, userDAO, id, Map.of("state", User.StateEnum.DISABLED.toString()));
          // The user row is locked and written above, before the memberships: a group add reads
          // it and then adds a membership, so the other order can deadlock with that add.
          session
              .createMutationQuery("DELETE FROM GroupMemberDAO WHERE userId = :userId")
              .setParameter("userId", userDAO.getId())
              .executeUpdate();
          LOGGER.info("Deleted user: {}", id);
          return null;
        },
        "Failed to delete user",
        /* readOnly= */ false);
  }

  /**
   * Locks the user row and returns it, read under the lock. Users are addressed by id alone, so the
   * id is the whole key. {@code name} (the id or email the request used) names the user in errors.
   */
  private static UserDAO lockUser(Session session, UUID id, String name) {
    return RepositoryUtils.lockByKey(
        session, UserDAO.class, id, Map.of(), "user " + name, userNotFound(name));
  }

  /**
   * Writes the {@code changes} the {@code locked} row does not already hold. A change that equals
   * the locked value is left out, so a request that waited for a write of the same values issues no
   * update that changes no column.
   */
  private static void writeChanges(
      Session session, UserDAO locked, String name, Map<String, Object> changes) {
    Map<String, Object> remaining = new HashMap<>(changes);
    remaining.remove("name", locked.getName());
    remaining.remove("state", locked.getState());
    remaining.remove("externalId", locked.getExternalId());
    remaining.remove("idpName", locked.getIdpName());
    if (!remaining.isEmpty()) {
      RepositoryUtils.updateByKey(session, locked, Map.of(), remaining, userNotFound(name));
    }
  }

  private static Supplier<BaseException> userNotFound(String name) {
    return () -> new BaseException(ErrorCode.NOT_FOUND, "User not found: " + name);
  }

  public UUID findPrincipalId() {
    String principalEmailAddress = IdentityUtils.findPrincipalEmailAddress();
    if (principalEmailAddress == null) {
      return null;
    }
    // A SCIM token's subject is already the user's id; AuthDecorator looked the user up by it.
    if (IdentityUtils.isScimToken()) {
      return UUID.fromString(principalEmailAddress);
    }
    return UUID.fromString(getUserByEmail(principalEmailAddress).getId());
  }
}
