package io.unitycatalog.server.persist;

import io.unitycatalog.control.model.User;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.persist.model.UpdateUser;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.persist.utils.UniqueViolations;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.Names;
import io.unitycatalog.server.utils.ValidationUtils;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UserRepository {
  private static final Logger LOGGER = LoggerFactory.getLogger(UserRepository.class);
  private final SessionFactory sessionFactory;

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
            .emailType(createUser.getEmailType())
            .externalId(createUser.getExternalId())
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

  /** One page of the users a filter accepts, and how many users it accepts in all. */
  public record UserPage(List<User> users, int totalMatches) {}

  /**
   * Lists the users the filter accepts, ordered by name and id, keeping only the page that starts
   * after {@code skip} matches and holds at most {@code limit}. The SCIM filter runs in memory, so
   * every user is scanned to count the matches, but only the page is held.
   */
  public UserPage listUsers(Predicate<User> filter, int skip, int limit) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          List<User> page = new ArrayList<>();
          int matches = 0;
          // User names are not unique, so a name cursor would skip users that share one.
          try (Stream<UserDAO> daos =
              session.createQuery("FROM UserDAO ORDER BY name, id", UserDAO.class).stream()) {
            for (Iterator<UserDAO> it = daos.iterator(); it.hasNext(); ) {
              UserDAO dao = it.next();
              User user = dao.toUser();
              // Release the entity so the session does not grow with the number of users.
              session.detach(dao);
              if (!filter.test(user)) {
                continue;
              }
              if (matches >= skip && page.size() < limit) {
                page.add(user);
              }
              matches++;
            }
          }
          return new UserPage(page, matches);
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
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UserDAO userDAO = getUserById(session, id);
          if (userDAO == null) {
            throw new BaseException(ErrorCode.NOT_FOUND, "User not found: " + id);
          }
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
          if (updateUser.getEmailType() != null) {
            changes.put("emailType", updateUser.getEmailType());
          }
          if (!changes.isEmpty()) {
            lockAndUpdate(session, userDAO, id, changes);
          }
          return userDAO.toUser();
        },
        "Failed to update user",
        /* readOnly= */ false);
  }

  public void deleteUser(String id) {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          UserDAO userDAO = getUserById(session, id);
          if (userDAO != null) {
            lockAndUpdate(
                session, userDAO, id, Map.of("state", User.StateEnum.DISABLED.toString()));
            LOGGER.info("Deleted user: {}", id);
            return null;
          } else {
            throw new BaseException(ErrorCode.NOT_FOUND, "User not found: " + id);
          }
        },
        "Failed to delete user",
        /* readOnly= */ false);
  }

  /**
   * Locks the user row and writes the {@code changes} the locked row does not already hold. Users
   * are addressed by id alone, so the id is the whole key. A change that equals the locked value is
   * left out, so a request that waited for a write of the same values issues no update that changes
   * no column.
   */
  private void lockAndUpdate(
      Session session, UserDAO userDAO, String id, Map<String, Object> changes) {
    Supplier<BaseException> notFound =
        () -> new BaseException(ErrorCode.NOT_FOUND, "User not found: " + id);
    UserDAO locked =
        RepositoryUtils.lockByKey(
            session, UserDAO.class, userDAO.getId(), Map.of(), "user " + id, notFound);
    Map<String, Object> remaining = new HashMap<>(changes);
    remaining.remove("name", locked.getName());
    remaining.remove("state", locked.getState());
    remaining.remove("externalId", locked.getExternalId());
    remaining.remove("emailType", locked.getEmailType());
    if (!remaining.isEmpty()) {
      RepositoryUtils.updateByKey(session, locked, Map.of(), remaining, notFound);
    }
  }

  public UUID findPrincipalId() {
    String principalEmailAddress = IdentityUtils.findPrincipalEmailAddress();
    if (principalEmailAddress != null) {
      return UUID.fromString(getUserByEmail(principalEmailAddress).getId());
    } else {
      return null;
    }
  }
}
