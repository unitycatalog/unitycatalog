package io.unitycatalog.server.persist;

import io.unitycatalog.control.model.User;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.migrate.UniqueKeys;
import io.unitycatalog.server.model.ModelVersionStatus;
import io.unitycatalog.server.persist.dao.ModelVersionInfoDAO;
import io.unitycatalog.server.persist.dao.StagingTableDAO;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.persist.model.UpdateUser;
import io.unitycatalog.server.persist.utils.PagedListingHelper;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.persist.utils.UniqueViolations;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.Names;
import io.unitycatalog.server.utils.ValidationUtils;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Predicate;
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
          flushOrAlreadyExists(session, user.getEmail(), user.getExternalId());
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

  UUID findUserId(Session session, String email) {
    UserDAO userDAO = email == null ? null : getUserByEmail(session, email);
    return userDAO == null ? null : userDAO.getId();
  }

  /**
   * Whether the caller created a row. A row with a creator id belongs to that user, so a user
   * created again with the same email is not its creator. A row from before the id was stored has
   * only the creator's email, and is matched by it in the lower case that emails are stored in.
   */
  boolean isCreator(Session session, UUID createdById, String createdBy, String callerEmail) {
    if (createdById == null) {
      return Objects.equals(Names.lower(createdBy), Names.lower(callerEmail));
    }
    return createdById.equals(findUserId(session, callerEmail));
  }

  /**
   * The earliest issue time, in epoch seconds, of a token that may act as the user with {@code
   * email} (see {@link UserDAO#tokenNotBeforeEpochSecond}), or empty when no user has it.
   */
  public Optional<Long> tokenNotBeforeEpochSecond(String email) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session ->
            Optional.ofNullable(getUserByEmail(session, email))
                .map(UserDAO::tokenNotBeforeEpochSecond),
        "Failed to get user",
        /* readOnly= */ true);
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
          String email = Names.lower(updateUser.getEmail());
          // Check before changing anything: a query after a change flushes it outside
          // flushOrAlreadyExists, which would report a lost race as a server error.
          if (email != null) {
            ValidationUtils.validateEmailLength(email);
            UserDAO existingEmailUser = getUserByEmail(session, email);
            if (existingEmailUser != null && !existingEmailUser.getId().equals(userDAO.getId())) {
              throw new BaseException(ErrorCode.ALREADY_EXISTS, "User already exists: " + email);
            }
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
          }
          if (email != null && !email.equals(userDAO.getEmail())) {
            pinCreatorIds(session, userDAO);
            carryOverEmail(session, userDAO.getEmail(), email);
          }
          if (updateUser.getName() != null) {
            userDAO.setName(updateUser.getName());
          }
          if (updateUser.getActive() != null) {
            userDAO.setState(
                updateUser.getActive()
                    ? User.StateEnum.ENABLED.toString()
                    : User.StateEnum.DISABLED.toString());
          }
          if (email != null && !email.equals(userDAO.getEmail())) {
            userDAO.setEmail(email);
            userDAO.setEmailChangedEpochSecond(System.currentTimeMillis() / 1000);
          }
          if (updateUser.getExternalId() != null) {
            userDAO.setExternalId(updateUser.getExternalId());
          }
          session.merge(userDAO);
          flushOrAlreadyExists(session, userDAO.getEmail(), userDAO.getExternalId());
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
            pinCreatorIds(session, userDAO);
            session.remove(userDAO);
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
   * Gives the user's rows from before creator ids were stored (steps V35 and V36) the user's id,
   * before the user's email changes or the user is deleted. Such a row matches its creator by
   * email, which another user may take next. Only rows whose creator still matters are read:
   * staging tables, and model versions still pending, which only their creator may commit or
   * finalize. The emails are compared lower-case in Java, as {@link #isCreator} compares them.
   */
  private static void pinCreatorIds(Session session, UserDAO user) {
    String email = user.getEmail();
    session
        .createQuery(
            "FROM StagingTableDAO WHERE createdById IS NULL AND createdBy IS NOT NULL",
            StagingTableDAO.class)
        .list()
        .stream()
        .filter(row -> email.equals(Names.lower(row.getCreatedBy())))
        .forEach(row -> row.setCreatedById(user.getId()));
    session
        .createQuery(
            "FROM ModelVersionInfoDAO WHERE createdById IS NULL AND createdBy IS NOT NULL"
                + " AND status = :pending",
            ModelVersionInfoDAO.class)
        .setParameter("pending", ModelVersionStatus.PENDING_REGISTRATION.toString())
        .list()
        .stream()
        .filter(row -> email.equals(Names.lower(row.getCreatedBy())))
        .forEach(row -> row.setCreatedById(user.getId()));
  }

  /**
   * Moves the user's old email to the new one in every column that names a user by email ({@code
   * owner}, {@code created_by}, {@code updated_by}), as {@code --fix-duplicates} does on a rename,
   * so the user's objects still show them and whoever takes the old email later is not shown on
   * them. Only exact matches move: emails are stored lower-case, as the server records callers. The
   * pinned creator ids are written first, because a later flush of those rows would write back
   * their old {@code created_by}.
   */
  private static void carryOverEmail(Session session, String oldEmail, String newEmail) {
    session.flush();
    for (UniqueKeys.Reference reference : UniqueKeys.EMAIL_REFERENCES) {
      // Table and column names come from the constant list, never from the request.
      session
          .createNativeMutationQuery(
              "UPDATE %s SET %s = :newEmail WHERE %s = :oldEmail"
                  .formatted(reference.table(), reference.column(), reference.column()))
          .setParameter("newEmail", newEmail)
          .setParameter("oldEmail", oldEmail)
          .executeUpdate();
    }
  }

  /**
   * Check-then-write lets two requests pass the checks together, so the unique keys decide the
   * race; this reports the loser with the message of the sequential duplicate.
   */
  private static void flushOrAlreadyExists(Session session, String email, String externalId) {
    UniqueViolations.flushOrAlreadyExists(
        session,
        Map.of(
            "uc_users_email_key",
            new UniqueViolations.Conflict(
                ErrorCode.ALREADY_EXISTS, "User already exists: " + email),
            "uc_users_external_id_key",
            new UniqueViolations.Conflict(
                ErrorCode.ALREADY_EXISTS, "User already exists with external id: " + externalId)));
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
