package io.unitycatalog.server.persist;

import io.unitycatalog.control.model.User;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.persist.model.UpdateUser;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.persist.utils.UniqueViolations;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.Names;
import io.unitycatalog.server.utils.ValidationUtils;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UserRepository {
  private static final Logger LOGGER = LoggerFactory.getLogger(UserRepository.class);
  private final SessionFactory sessionFactory;
  private static final PagedListingHelper<UserDAO> LISTING_HELPER =
      new PagedListingHelper<>(UserDAO.class);

  public UserRepository(Repositories repositories, SessionFactory sessionFactory) {
    this.sessionFactory = sessionFactory;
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
          UserDAO userDAO = lockUser(session, UUID.fromString(id), id);
          checkLocked.accept(userDAO.toUser());
          Map<String, Object> changes = new HashMap<>();
          if (updateUser.getName() != null) {
            changes.put("name", updateUser.getName());
          }
          if (updateUser.getActive() != null) {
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
