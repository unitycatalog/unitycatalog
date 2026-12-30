package io.unitycatalog.server.auth;

import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.model.DeletedResource;
import io.unitycatalog.server.persist.model.Privileges;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * The definition of an authorizer for Unity Catalog.
 *
 * <p>This interface defines the methods that an authorizer for Unity Catalog must implement. An
 * authorizer is responsible for enforcing access control policies for the Unity Catalog API.
 *
 * <p>This definition provides the ability to manage parent-child relationships between resources
 * and with the appropriate implementation can enforce access control policies based on these
 * relationships.
 */
public interface UnityCatalogAuthorizer {
  boolean grantAuthorization(UUID principal, UUID resource, Privileges action);

  boolean revokeAuthorization(UUID principal, UUID resource, Privileges action);

  boolean clearAuthorizationsForPrincipal(UUID principal);

  boolean clearAuthorizationsForResource(UUID resource);

  boolean addHierarchyChild(UUID parent, UUID child);

  boolean removeHierarchyChild(UUID parent, UUID child);

  boolean removeHierarchyChildren(UUID resource);

  /**
   * Removes the grants and hierarchy links of resources removed by a cascade delete of a schema or
   * catalog: the grants on each one, its link to its parent, and a schema's links to its children.
   *
   * @param deleted resources returned from {@code CatalogRepository#deleteCatalog} or {@code
   *     SchemaRepository#deleteSchema}
   */
  default void clearDeletedResources(List<DeletedResource> deleted) {
    for (DeletedResource resource : deleted) {
      switch (resource.type()) {
        case TABLE, VOLUME, FUNCTION, REGISTERED_MODEL -> {
          clearAuthorizationsForResource(UUID.fromString(resource.id()));
          removeHierarchyChild(
              UUID.fromString(resource.parentId()), UUID.fromString(resource.id()));
        }
        default -> {}
      }
    }

    for (DeletedResource resource : deleted) {
      if (resource.type() == SecurableType.SCHEMA) {
        removeHierarchyChildren(UUID.fromString(resource.id()));
        clearAuthorizationsForResource(UUID.fromString(resource.id()));
        removeHierarchyChild(UUID.fromString(resource.parentId()), UUID.fromString(resource.id()));
      }
    }

    for (DeletedResource resource : deleted) {
      if (resource.type() == SecurableType.CATALOG) {
        clearAuthorizationsForResource(UUID.fromString(resource.id()));
      }
    }
  }

  UUID getHierarchyParent(UUID resource);

  boolean authorize(UUID principal, SecurableType resourceType, UUID resource, Privileges action);

  boolean authorizeAny(
      UUID principal, SecurableType resourceType, UUID resource, Privileges... actions);

  boolean authorizeAll(
      UUID principal, SecurableType resourceType, UUID resource, Privileges... actions);

  /**
   * Optionally evaluates privileges using the table and ancestor names captured by the lookup.
   * Wrappers must forward this method when the delegate uses captured names for policy decisions.
   *
   * @param resource the ID of the table, schema or catalog in the supplied hierarchy for the
   *     requested type, or the separately bound metastore ID for a METASTORE check
   * @return the decision for this lookup, or {@link Optional#empty()} to invoke the ordinary
   *     ID-based method for this check. Provider failures propagate to the caller.
   */
  default Optional<Boolean> authorizeResolvedTable(
      UUID principal,
      SecurableType type,
      UUID resource,
      TableHierarchy table,
      boolean requireAll,
      Privileges... privileges) {
    return Optional.empty();
  }

  List<Privileges> listAuthorizations(UUID principal, UUID resource);

  Map<UUID, List<Privileges>> listAuthorizations(UUID resource);

  /**
   * Loads the saved OWNER grant and parent link for a created resource without writing them again.
   *
   * <p>Creation saves the native policies in the resource transaction before this call.
   * Implementations with a separate grant store must handle creation explicitly. The default only
   * reloads policy.
   */
  default void loadOwner(UUID resource) {
    reloadAuthorizations();
  }

  /**
   * Reloads native policy after a committed ownership transfer. Wrappers must forward this to the
   * authorizer that maintains native grants, even when it does not make permission decisions.
   */
  default void reloadAuthorizations() {}

  /**
   * Reload cached authorization state after a deny, if supported. Default is a no-op.
   *
   * @param operationStartNanos {@link System#nanoTime()} from the start of the denied operation
   * @return true if authorization should be re-evaluated
   */
  default boolean refreshAuthorizations(long operationStartNanos) {
    return false;
  }
}
