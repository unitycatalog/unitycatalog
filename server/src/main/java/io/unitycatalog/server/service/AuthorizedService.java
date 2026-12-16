package io.unitycatalog.server.service;

import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.auth.TableHierarchy;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.KeyMapper;
import io.unitycatalog.server.auth.decorator.ResultFilter;
import io.unitycatalog.server.auth.decorator.UnityAccessDecorator;
import io.unitycatalog.server.auth.decorator.UnityAccessEvaluator;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.model.DeletedResource;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import lombok.SneakyThrows;

/**
 * Abstract service class that provides common authorization functionality for all Unity Catalog
 * services.
 */
public abstract class AuthorizedService {
  protected final UnityCatalogAuthorizer authorizer;
  protected final UserRepository userRepository;
  protected final KeyMapper keyMapper;
  protected final ServerProperties serverProperties;
  private final MetastoreRepository metastoreRepository;
  private final UnityAccessEvaluator accessEvaluator;

  @SneakyThrows
  protected AuthorizedService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties) {
    this.authorizer = authorizer;
    this.userRepository = repositories.getUserRepository();
    this.keyMapper = repositories.getKeyMapper();
    this.serverProperties = serverProperties;
    this.metastoreRepository = repositories.getMetastoreRepository();
    this.accessEvaluator =
        new UnityAccessEvaluator(authorizer, serverProperties.isStrictPrivilegeChecksEnabled());
  }

  /** Views, functions, and models can be transferred to another user only by a metastore admin. */
  protected void validateOwnerTransfer(String newOwner) {
    if (!canTransferOwnerTo(newOwner)) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED,
          "Only a metastore admin can transfer a view, function, or model to another user.");
    }
  }

  protected boolean canTransferOwnerTo(String newOwner) {
    return newOwner == null
        || newOwner.equals(IdentityUtils.findPrincipalEmailAddress())
        || isMetastoreAdmin();
  }

  /**
   * Whether the caller is a metastore admin, meaning OWNER on the metastore. True when
   * authorization is disabled. The answer is computed once per request and recorded on it, so the
   * repositories the handler calls read the same answer.
   */
  protected boolean isMetastoreAdmin() {
    ServiceRequestContext ctx = ServiceRequestContext.currentOrNull();
    Boolean recorded = ctx == null ? null : ctx.attr(IdentityUtils.METASTORE_ADMIN_ATTR);
    if (recorded != null) {
      return recorded;
    }
    boolean admin =
        !serverProperties.isAuthorizationEnabled()
            || accessEvaluator.evaluate(
                userRepository.findPrincipalId(),
                "#authorize(#principal, #metastore, OWNER)",
                Map.of(SecurableType.METASTORE, metastoreRepository.getMetastoreId()),
                Map.of(),
                IdentityUtils.requestOperationStart());
    if (ctx != null) {
      ctx.setAttr(IdentityUtils.METASTORE_ADMIN_ATTR, admin);
    }
    return admin;
  }

  /** Whether the caller may manage pages in an already-visible domain. */
  protected boolean canManageDomainPages(UUID domainId) {
    return isMetastoreAdmin()
        || accessEvaluator.evaluate(
            userRepository.findPrincipalId(),
            "#authorize(#principal, #domain, MODIFY) || #authorize(#principal, #domain, MANAGE)",
            Map.of(SecurableType.DOMAIN, domainId),
            Map.of(),
            IdentityUtils.requestOperationStart());
  }

  protected UUID getMetastoreId() {
    return metastoreRepository.getMetastoreId();
  }

  /** Checks resources discovered by the handler after the request decorator has run. */
  protected void authorizeOrThrow(String expression, Map<SecurableType, UUID> resourceIds) {
    if (serverProperties.isAuthorizationEnabled()
        && !accessEvaluator.evaluate(
            userRepository.findPrincipalId(), expression, resourceIds, Map.of())) {
      throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
    }
  }

  /** Reloads after a commit attempt, including an uncertain commit or failed session cleanup. */
  protected <T> T updateWithOwnerReload(String newOwner, Function<Runnable, T> update) {
    if (newOwner == null) {
      return update.apply(() -> {});
    }
    if (newOwner.isBlank()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "New owner must be specified.");
    }
    // Reject invalid recipients before entering the reload-on-cleanup-failure path.
    userRepository.getUserByEmail(newOwner);
    AtomicBoolean commitAttempted = new AtomicBoolean();
    Throwable updateError = null;
    try {
      return update.apply(() -> commitAttempted.set(true));
    } catch (RuntimeException | Error e) {
      updateError = e;
      throw e;
    } finally {
      if (commitAttempted.get()) {
        try {
          authorizer.reloadAuthorizations();
        } catch (RuntimeException | Error reloadError) {
          if (updateError == null) {
            throw reloadError;
          }
          updateError.addSuppressed(reloadError);
        }
      }
    }
  }

  /**
   * Loads the OWNER grant saved by resource creation. This must not grant the creator OWNER again:
   * another request may have transferred ownership after the create transaction committed.
   *
   * @param resourceId String ID of the created resource
   */
  protected void initializeBasicAuthorization(String resourceId) {
    authorizer.loadOwner(UUID.fromString(resourceId));
  }

  /**
   * Loads the resource's saved owner grant and establishes its parent-child relationship.
   *
   * @param resourceId String ID of the resource to grant permission for
   * @param parentId String ID of the parent resource
   */
  protected void initializeHierarchicalAuthorization(String resourceId, String parentId) {
    initializeBasicAuthorization(resourceId);
    authorizer.addHierarchyChild(UUID.fromString(parentId), UUID.fromString(resourceId));
  }

  /**
   * Removes all authorizations for a resource.
   *
   * @param resourceId String ID of the resource to remove authorizations for
   */
  protected void removeAuthorizations(String resourceId) {
    authorizer.clearAuthorizationsForResource(UUID.fromString(resourceId));
  }

  /**
   * Removes all authorizations for a resource and removes the parent-child relationship.
   *
   * @param resourceId String ID of the resource to remove authorizations for
   * @param parentId String ID of the parent resource
   */
  protected void removeHierarchicalAuthorizations(String resourceId, String parentId) {
    removeAuthorizations(resourceId);
    authorizer.removeHierarchyChild(UUID.fromString(parentId), UUID.fromString(resourceId));
  }

  /**
   * Clears Casbin policies and hierarchy for resources removed by a repository cascade delete.
   *
   * @param deleted resources returned from {@code CatalogRepository#deleteCatalog} or {@code
   *     SchemaRepository#deleteSchema}
   */
  protected void clearDeletedResourceAuthorizations(List<DeletedResource> deleted) {
    if (deleted.isEmpty()) {
      return;
    }

    for (DeletedResource resource : deleted) {
      switch (resource.type()) {
        case TABLE, VOLUME, FUNCTION, REGISTERED_MODEL ->
            removeHierarchicalAuthorizations(resource.id(), resource.parentId());
        default -> {}
      }
    }

    for (DeletedResource resource : deleted) {
      if (resource.type() == SecurableType.SCHEMA) {
        authorizer.removeHierarchyChildren(UUID.fromString(resource.id()));
        removeHierarchicalAuthorizations(resource.id(), resource.parentId());
      }
    }

    for (DeletedResource resource : deleted) {
      if (resource.type() == SecurableType.CATALOG) {
        removeAuthorizations(resource.id());
      }
    }
  }

  /**
   * Applies authorization filtering to a list of resources.
   *
   * <p>This method should be called by service methods annotated with
   * {@code @ResponseAuthorizeFilter} to filter the response list based on the user's permissions.
   * When authorization is enabled, it retrieves the {@link ResultFilter} from the request context
   * and applies it to the provided list, removing items that the user is not authorized to access.
   *
   * <p>List handlers call this method before returning a successful response.
   *
   * @param securableType The type of resources being filtered (TABLE, VOLUME, FUNCTION, etc.)
   * @param items The list of items to filter. The list is modified in-place by removing
   *     unauthorized items.
   * @param <T> The type of items in the list
   */
  protected <T> void applyResponseFilter(SecurableType securableType, List<T> items) {
    applyResponseFilter(securableType, items, null);
  }

  /** Filters a list and projects objects authorized only through BROWSE. */
  protected <T> void applyResponseFilter(
      SecurableType securableType, List<T> items, UnaryOperator<T> browseOnly) {
    if (serverProperties.isAuthorizationEnabled()) {
      getResponseFilter().filter(securableType, items, browseOnly);
    }
  }

  /** Returns full or BROWSE-only metadata, or denies access to a GET result. */
  protected <T> T applyGetResponseFilter(
      SecurableType securableType, T item, UnaryOperator<T> browseOnly) {
    return serverProperties.isAuthorizationEnabled()
        ? getResponseFilter().filterResult(securableType, item, browseOnly)
        : item;
  }

  /**
   * Authorizes the table and parent identities and names captured in one lookup.
   *
   * @param hierarchy the table hierarchy captured by the repository
   */
  protected void authorizeResolved(TableHierarchy hierarchy) {
    if (serverProperties.isAuthorizationEnabled()) {
      getResponseFilter().authorizeResolved(hierarchy);
    }
  }

  /** Completes a deferred lookup after the repository has confirmed the object is absent. */
  protected void completeAbsentResult() {
    if (serverProperties.isAuthorizationEnabled()) {
      getResponseFilter().completeAbsentResult();
    }
  }

  private ResultFilter getResponseFilter() {
    ResultFilter resultFilter =
        ServiceRequestContext.current().attr(UnityAccessDecorator.RESULT_FILTER_ATTR);
    if (resultFilter == null) {
      throw new BaseException(
          ErrorCode.INTERNAL,
          "Authorization filter not initialized — ensure the request goes through"
              + " UnityAccessDecorator.");
    }
    return resultFilter;
  }
}
