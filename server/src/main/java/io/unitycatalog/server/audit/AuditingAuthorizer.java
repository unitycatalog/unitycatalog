package io.unitycatalog.server.audit;

import io.unitycatalog.server.auth.TableHierarchy;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.model.DeletedResource;
import io.unitycatalog.server.persist.model.Privileges;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** Records each permission change, as described on {@link Auditor#wrap(UnityCatalogAuthorizer)}. */
final class AuditingAuthorizer implements UnityCatalogAuthorizer, AutoCloseable {
  private final UnityCatalogAuthorizer delegate;
  private final Auditor auditor;

  AuditingAuthorizer(UnityCatalogAuthorizer delegate, Auditor auditor) {
    this.delegate = delegate;
    this.auditor = auditor;
  }

  @Override
  public boolean grantAuthorization(UUID principal, UUID resource, Privileges action) {
    boolean changed = delegate.grantAuthorization(principal, resource, action);
    if (changed) {
      auditor.recordPermission(AuditRecord.Action.GRANT, principal, resource, action);
    }
    return changed;
  }

  @Override
  public boolean revokeAuthorization(UUID principal, UUID resource, Privileges action) {
    boolean changed = delegate.revokeAuthorization(principal, resource, action);
    // Recorded whatever the flag says. In jCasbin, removePolicy and removeFilteredPolicy
    // delete the rows through the adapter before they check the in-memory model, so a server that
    // has not reloaded the policy deletes the rows and still returns false. A failed delete throws.
    auditor.recordPermission(AuditRecord.Action.REVOKE, principal, resource, action);
    return changed;
  }

  @Override
  public boolean clearAuthorizationsForPrincipal(UUID principal) {
    boolean changed = delegate.clearAuthorizationsForPrincipal(principal);
    auditor.recordPermission(AuditRecord.Action.CLEAR_PRINCIPAL_GRANTS, principal, null, null);
    return changed;
  }

  @Override
  public boolean clearAuthorizationsForResource(UUID resource) {
    boolean changed = delegate.clearAuthorizationsForResource(resource);
    auditor.recordPermission(AuditRecord.Action.CLEAR_RESOURCE_GRANTS, null, resource, null);
    return changed;
  }

  @Override
  public boolean addHierarchyChild(UUID parent, UUID child) {
    return delegate.addHierarchyChild(parent, child);
  }

  @Override
  public boolean removeHierarchyChild(UUID parent, UUID child) {
    return delegate.removeHierarchyChild(parent, child);
  }

  @Override
  public boolean removeHierarchyChildren(UUID resource) {
    return delegate.removeHierarchyChildren(resource);
  }

  @Override
  public void clearDeletedResources(List<DeletedResource> deleted) {
    delegate.clearDeletedResources(deleted);
    for (DeletedResource resource : deleted) {
      switch (resource.type()) {
        case TABLE, VOLUME, FUNCTION, REGISTERED_MODEL, SCHEMA, CATALOG ->
            auditor.recordPermission(
                AuditRecord.Action.CLEAR_RESOURCE_GRANTS,
                null,
                UUID.fromString(resource.id()),
                null);
        default -> {}
      }
    }
  }

  @Override
  public UUID getHierarchyParent(UUID resource) {
    return delegate.getHierarchyParent(resource);
  }

  @Override
  public boolean authorize(
      UUID principal, SecurableType resourceType, UUID resource, Privileges action) {
    return delegate.authorize(principal, resourceType, resource, action);
  }

  @Override
  public boolean authorizeAny(
      UUID principal, SecurableType resourceType, UUID resource, Privileges... actions) {
    return delegate.authorizeAny(principal, resourceType, resource, actions);
  }

  @Override
  public boolean authorizeAll(
      UUID principal, SecurableType resourceType, UUID resource, Privileges... actions) {
    return delegate.authorizeAll(principal, resourceType, resource, actions);
  }

  @Override
  public Optional<Boolean> authorizeResolvedTable(
      UUID principal,
      SecurableType type,
      UUID resource,
      TableHierarchy table,
      boolean requireAll,
      Privileges... privileges) {
    return delegate.authorizeResolvedTable(
        principal, type, resource, table, requireAll, privileges);
  }

  @Override
  public List<Privileges> listAuthorizations(UUID principal, UUID resource) {
    return delegate.listAuthorizations(principal, resource);
  }

  @Override
  public Map<UUID, List<Privileges>> listAuthorizations(UUID resource) {
    return delegate.listAuthorizations(resource);
  }

  @Override
  public boolean refreshAuthorizations(long operationStartNanos) {
    return delegate.refreshAuthorizations(operationStartNanos);
  }

  @Override
  public void loadOwner(UUID resource) {
    delegate.loadOwner(resource);
  }

  @Override
  public void reloadAuthorizations() {
    delegate.reloadAuthorizations();
  }

  @Override
  public void close() throws Exception {
    if (delegate instanceof AutoCloseable closeable) {
      closeable.close();
    }
  }
}
