package io.unitycatalog.server.persist;

import io.unitycatalog.server.audit.Auditor;
import io.unitycatalog.server.auth.JCasbinAuthorizer;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.IdentifiableDAO;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import jakarta.transaction.Synchronization;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.hibernate.Session;

/** Writes ownership policies in the transaction that updates the resource's owner field. */
public class OwnershipRepository {
  private final UserRepository userRepository;
  private final boolean authorizationEnabled;
  private final Optional<Auditor> auditor;

  OwnershipRepository(
      UserRepository userRepository, boolean authorizationEnabled, Optional<Auditor> auditor) {
    this.userRepository = userRepository;
    this.authorizationEnabled = authorizationEnabled;
    this.auditor = auditor;
  }

  /** Saves the creator's OWNER grant in the transaction that creates the resource. */
  public void initializeOwner(Session session, UUID resource, String owner) {
    initializeOwner(session, resource, owner, null);
  }

  /** Saves the creator's OWNER grant and optional parent link in the create transaction. */
  public void initializeOwner(Session session, UUID resource, String owner, UUID parent) {
    if (authorizationEnabled) {
      UUID principal = findOwner(session, owner).getId();
      // New resources have no owner grants to lock or replace.
      JCasbinAuthorizer.addOwner(session, resource, principal);
      auditor.ifPresent(a -> a.recordOwnershipTransfer(session, resource, List.of(), principal));
      if (parent != null) {
        JCasbinAuthorizer.addHierarchyChild(session, parent, resource);
      }
    }
  }

  private UserDAO findOwner(Session session, String owner) {
    if (owner == null || owner.isBlank()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "New owner must be specified.");
    }
    UserDAO user = userRepository.getUserByEmail(session, owner);
    if (user == null) {
      throw new BaseException(ErrorCode.NOT_FOUND, "User not found: " + owner);
    }
    return user;
  }

  private void replaceOwner(Session session, UUID resource, UserDAO user) {
    List<UUID> oldOwners =
        RepositoryUtils.unavailableOnLockFailure(
            "permissions for resource " + resource,
            () -> JCasbinAuthorizer.replaceOwner(session, resource, user.getId()));
    auditor.ifPresent(a -> a.recordOwnershipTransfer(session, resource, oldOwners, user.getId()));
  }

  /**
   * Locks and refreshes the resource before any metadata changes, replaces its native OWNER grants
   * when authorization is enabled, and returns the new owner's username. The caller must set the
   * owner field in this transaction and reload the authorizer after commit. Concurrent metadata
   * updates must not write unchanged owner fields.
   *
   * @param session the resource's write transaction
   * @param resource the existing resource, before applying the request
   * @param owner the requested username
   * @return the stored username
   */
  public String updateOwner(Session session, IdentifiableDAO resource, String owner) {
    return updateOwner(session, resource, owner, () -> {});
  }

  /** Calls {@code beforeCommit} when the transaction reaches commit, after metadata validation. */
  public String updateOwner(
      Session session, IdentifiableDAO resource, String owner, Runnable beforeCommit) {
    UserDAO user = findOwner(session, owner);
    RepositoryUtils.lockByKey(
        session,
        resource.getClass(),
        resource.getId(),
        Map.of(),
        "resource " + resource.getId(),
        () -> new BaseException(ErrorCode.NOT_FOUND, "Resource not found: " + resource.getId()));
    replaceOwner(session, resource.getId(), user, beforeCommit);
    return user.getEmail();
  }

  /**
   * Replaces the native OWNER grants of a resource that is not one of UC's own entities, such as an
   * OpenSharing share, when authorization is enabled. The caller must hold a write lock on the
   * resource and set its owner in this transaction, and reload the authorizer after commit.
   *
   * @param session the resource's write transaction
   * @param resource the id of the resource the transaction has locked
   * @param owner the requested username
   * @param beforeCommit called when the transaction reaches commit
   */
  public void updateOwner(Session session, UUID resource, String owner, Runnable beforeCommit) {
    replaceOwner(session, resource, findOwner(session, owner), beforeCommit);
  }

  private void replaceOwner(Session session, UUID resource, UserDAO user, Runnable beforeCommit) {
    if (authorizationEnabled) {
      replaceOwner(session, resource, user);
    }
    session
        .getTransaction()
        .registerSynchronization(
            new Synchronization() {
              @Override
              public void beforeCompletion() {
                beforeCommit.run();
              }

              @Override
              public void afterCompletion(int status) {}
            });
  }
}
