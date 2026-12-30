package io.unitycatalog.server.auth;

import com.google.common.annotations.VisibleForTesting;
import dev.failsafe.ExecutionContext;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.model.DeletedResource;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.utils.HibernateConfigurator;
import io.unitycatalog.server.utils.ServerProperties;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.apache.commons.io.IOUtils;
import org.casbin.adapter.JDBCAdapter;
import org.casbin.jcasbin.main.Enforcer;
import org.casbin.jcasbin.main.SyncedEnforcer;
import org.casbin.jcasbin.model.Model;
import org.casbin.jcasbin.persist.Adapter;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An authorizer that uses the JCasbin library to enforce access control policies.
 *
 * <p>This class is an implementation of UnityCatalogAuthorizor that uses JCasbin as the back end to
 * both store and enforce access control policies.
 *
 * <p>The implementation stores the policies in a database using the JDBCAdapter class. jdbc-adapter
 * 2.7.0 pins one pooled connection for the authorizer lifetime; it does not check connections out
 * per operation, so this shares a connection bound with Hibernate rather than the connections
 * themselves. That checkout is forced to autocommit so policy reads do not sit idle-in-transaction
 * on the Hibernate pool's autocommit-off default. A {@link SyncedEnforcer} is used because the UC
 * server shares one authorizer across concurrent REST requests; jCasbin's plain {@link Enforcer} is
 * not thread-safe for concurrent {@code enforce()} and policy mutations.
 *
 * <p>{@link CasbinPolicyRefresher} polls the shared {@code casbin_rule} table so grants and
 * revocations made through other instances are picked up. Reload builds a fresh enforcer and swaps
 * it under the exclusive side of {@code reloadLock} so {@code enforce()} keeps using the previous
 * instance. Local writes take the shared side so they are not lost across the swap, but do not wait
 * for each other.
 */
public class JCasbinAuthorizer implements UnityCatalogAuthorizer, AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(JCasbinAuthorizer.class);

  private final AtomicReference<SyncedEnforcer> currentEnforcer = new AtomicReference<>();
  final ReadWriteLock reloadLock = new ReentrantReadWriteLock();
  private final JDBCAdapter adapter;
  private final SessionFactory sessionFactory;
  private final String modelText;
  private final CasbinPolicyRefresher refresher;

  private final boolean refreshEnabled;
  private volatile boolean reloadRequired;

  private static final int PRINCIPAL_INDEX = 0;
  private static final int RESOURCE_INDEX = 1;
  private static final int PRIVILEGE_INDEX = 2;

  private static final String HIERARCHY_POLICY = "g2";
  private static final String OWNER_LOOKUP_INDEX = "idx_casbin_rule_resource";
  private static final String OWNER_LOOKUP_INDEX_SQL =
      "CREATE INDEX " + OWNER_LOOKUP_INDEX + " ON casbin_rule (ptype, v1, v2)";
  private static final int HIERARCHY_PARENT_INDEX = 0;
  private static final int HIERARCHY_CHILD_INDEX = 1;
  // Resources per DELETE statement when clearing the rules of deleted resources.
  private static final int DELETE_BATCH_SIZE = 500;
  private static final List<String> GROUPING_POLICIES = List.of("g", HIERARCHY_POLICY);

  /**
   * jCasbin's role manager keeps a role object for every name that has been in a grouping link, and
   * removing the link leaves both roles in it. Each dropped table, volume, function, model or
   * schema would leave its roles behind until the next reload, which a single instance without
   * policy refresh never does. After this many removed links (or as many as the live links, if
   * there are more), the role links are rebuilt from the live policy.
   */
  private static final long DEFAULT_MIN_REMOVED_LINKS_BEFORE_REBUILD = 10_000;

  private final AtomicLong removedLinks = new AtomicLong();
  private volatile long minRemovedLinksBeforeRebuild = DEFAULT_MIN_REMOVED_LINKS_BEFORE_REBUILD;
  private volatile long rebuildAfterRemovedLinks = DEFAULT_MIN_REMOVED_LINKS_BEFORE_REBUILD;

  public JCasbinAuthorizer(
      HibernateConfigurator hibernateConfigurator, ServerProperties serverProperties)
      throws Exception {
    this.adapter =
        new JDBCAdapter(autocommitOnCheckout(hibernateConfigurator.getDataSource())) {
          @Override
          protected void migrate() throws SQLException {
            try {
              super.migrate();
              ensureOwnerLookupIndex(conn);
            } catch (SQLException | RuntimeException e) {
              try {
                conn.close();
              } catch (SQLException closeError) {
                e.addSuppressed(closeError);
              }
              throw e;
            }
          }

          @Override
          protected void retry(ExecutionContext<Void> context) throws SQLException {
            // The adapter replaces this connection without returning it to the pool.
            conn.close();
            super.retry(context);
          }
        };
    this.sessionFactory = hibernateConfigurator.getSessionFactory();

    InputStream modelStream = this.getClass().getResourceAsStream("/jcasbin_auth_model.conf");
    this.modelText = IOUtils.toString(modelStream, StandardCharsets.UTF_8);
    currentEnforcer.set(newEnforcer());

    this.refreshEnabled = serverProperties.isPolicyRefreshEnabled();
    this.refresher =
        new CasbinPolicyRefresher(
            this::reloadFromStore,
            hibernateConfigurator.getSessionFactory(),
            serverProperties.getPolicyRefreshMinProbeInterval());
    if (refreshEnabled) {
      refresher.start(serverProperties.getPolicyRefreshInterval());
    } else {
      LOGGER.info(
          "Casbin policy refresh is disabled. Authorization changes made through another server"
              + " instance will not be seen by this one, so running more than one instance against"
              + " this database is unsafe.");
    }
  }

  /** The adapter owns casbin_rule outside the Unity Catalog schema migrations. */
  private static void ensureOwnerLookupIndex(Connection connection) {
    try {
      if (hasOwnerLookupIndex(connection)) {
        return;
      }
      try (Statement statement = connection.createStatement()) {
        statement.executeUpdate(OWNER_LOOKUP_INDEX_SQL);
      }
    } catch (SQLException e) {
      // Another server may have created the index after the metadata check.
      try {
        if (hasOwnerLookupIndex(connection)) {
          return;
        }
      } catch (SQLException recheckError) {
        e.addSuppressed(recheckError);
      }
      LOGGER.warn(
          "Could not verify or create the permission lookup index. Ownership transfers may block"
              + " unrelated grants and revokes. Ask a database administrator to run: {}",
          OWNER_LOOKUP_INDEX_SQL,
          e);
    }
  }

  private static boolean hasOwnerLookupIndex(Connection connection) throws SQLException {
    DatabaseMetaData metadata = connection.getMetaData();
    String table = metadata.storesUpperCaseIdentifiers() ? "CASBIN_RULE" : "casbin_rule";
    try (ResultSet indexes =
        metadata.getIndexInfo(
            connection.getCatalog(), connection.getSchema(), table, false, false)) {
      while (indexes.next()) {
        if (OWNER_LOOKUP_INDEX.equalsIgnoreCase(indexes.getString("INDEX_NAME"))) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * jdbc-adapter 2.7.0 calls {@link DataSource#getConnection()} once and holds it. Force autocommit
   * on that checkout so {@code loadPolicy} does not leave Postgres/MySQL idle-in-transaction.
   */
  static DataSource autocommitOnCheckout(DataSource pool) {
    return (DataSource)
        Proxy.newProxyInstance(
            DataSource.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (proxy, method, args) -> {
              try {
                Object result = method.invoke(pool, args);
                if (!(result instanceof Connection connection)) {
                  return result;
                }
                try {
                  connection.setAutoCommit(true);
                  return connection;
                } catch (Exception e) {
                  try (connection) {
                    throw e;
                  }
                }
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }

  private SyncedEnforcer newEnforcer() {
    SyncedEnforcer enforcer = createEnforcer(adapter);
    enforcer.enableAutoSave(true);
    return enforcer;
  }

  /**
   * Creates every enforcer that can become the live one, so they all have the same type. Loads the
   * policy from the store, or starts empty when it is null.
   */
  private SyncedEnforcer createEnforcer(Adapter store) {
    Model model = new Model();
    model.loadModelFromText(modelText);
    return new IndexedEnforcer(model, store);
  }

  /**
   * Replaces native OWNER grants in the caller's transaction and returns the removed owners. The
   * caller must reload the live authorizer after commit.
   */
  public static List<UUID> replaceOwner(Session session, UUID resource, UUID newOwner) {
    // Owner-update transactions use READ_COMMITTED to avoid MySQL gap locks.
    List<UUID> oldOwners =
        session
            .createNativeQuery(
                "SELECT v0 FROM casbin_rule WHERE ptype = 'p' AND v1 = :resource AND"
                    + " v2 = :owner FOR UPDATE",
                String.class)
            .setParameter("resource", resource.toString())
            .setParameter("owner", Privileges.OWNER.getValue())
            .getResultList()
            .stream()
            .map(UUID::fromString)
            .toList();
    // The JDBC adapter commits on a separate connection. Use this transaction for both writes.
    session
        .createNativeMutationQuery(
            "DELETE FROM casbin_rule WHERE ptype = 'p' AND v1 = :resource AND v2 = :owner")
        .setParameter("resource", resource.toString())
        .setParameter("owner", Privileges.OWNER.getValue())
        .executeUpdate();
    addOwner(session, resource, newOwner);
    return oldOwners;
  }

  /** Saves an OWNER grant in the caller's transaction. */
  public static void addOwner(Session session, UUID resource, UUID newOwner) {
    session
        .createNativeMutationQuery(
            "INSERT INTO casbin_rule (ptype, v0, v1, v2) VALUES ('p', :principal, :resource,"
                + " :owner)")
        .setParameter("principal", newOwner.toString())
        .setParameter("resource", resource.toString())
        .setParameter("owner", Privileges.OWNER.getValue())
        .executeUpdate();
  }

  /** Saves the parent link in the transaction that creates the child. */
  public static void addHierarchyChild(Session session, UUID parent, UUID child) {
    session
        .createNativeMutationQuery(
            "INSERT INTO casbin_rule (ptype, v0, v1) VALUES (:ptype, :parent, :child)")
        .setParameter("ptype", HIERARCHY_POLICY)
        .setParameter("parent", parent.toString())
        .setParameter("child", child.toString())
        .executeUpdate();
  }

  /**
   * Rebuilds policy from {@code casbin_rule} on a new enforcer and swaps it in. Holds the exclusive
   * lock for the whole load so local grants are not applied to the outgoing instance.
   */
  void reloadFromStore() {
    reloadLock.writeLock().lock();
    try {
      replaceEnforcer(newEnforcer());
      reloadRequired = false;
    } finally {
      reloadLock.writeLock().unlock();
    }
  }

  /** Swaps in an enforcer whose role links were just built. Callers hold the reload write lock. */
  private void replaceEnforcer(SyncedEnforcer enforcer) {
    currentEnforcer.set(enforcer);
    removedLinks.set(0);
  }

  @Override
  public void loadOwner(UUID resource) {
    reloadLock.writeLock().lock();
    try {
      if (reloadRequired) {
        reloadAuthorizations();
        return;
      }
      // Read under the reload lock so a delayed create cannot restore a transferred owner.
      List<String> owners =
          sessionFactory.fromSession(
              session ->
                  session
                      .createNativeQuery(
                          "SELECT v0 FROM casbin_rule WHERE ptype = 'p' AND v1 = :resource AND"
                              + " v2 = :owner",
                          String.class)
                      .setParameter("resource", resource.toString())
                      .setParameter("owner", Privileges.OWNER.getValue())
                      .getResultList());
      List<String> parents =
          sessionFactory.fromSession(
              session ->
                  session
                      .createNativeQuery(
                          "SELECT v0 FROM casbin_rule WHERE ptype = :ptype AND v1 = :resource",
                          String.class)
                      .setParameter("ptype", HIERARCHY_POLICY)
                      .setParameter("resource", resource.toString())
                      .getResultList());
      SyncedEnforcer enforcer = currentEnforcer.get();
      enforcer.enableAutoSave(false);
      try {
        owners.forEach(
            owner -> enforcer.addPolicy(owner, resource.toString(), Privileges.OWNER.getValue()));
        parents.forEach(
            parent ->
                enforcer.addNamedGroupingPolicy(HIERARCHY_POLICY, parent, resource.toString()));
      } finally {
        enforcer.enableAutoSave(true);
      }
    } catch (RuntimeException | Error e) {
      // The resource committed, so later requests must be able to recover its saved policy.
      reloadRequired = true;
      throw new BaseException(ErrorCode.UNAVAILABLE, "Authorization policy must be reloaded.", e);
    } finally {
      reloadLock.writeLock().unlock();
    }
  }

  /**
   * Reloads this instance's policy after an ownership update. On failure, permission checks deny
   * every user, including metastore admins, until a reload succeeds. A denied request retries the
   * reload even when policy refresh is disabled. Native grant changes and permission listings also
   * retry the reload. The caller receives the failure even if the ownership update already
   * committed.
   */
  @Override
  public void reloadAuthorizations() {
    reloadLock.writeLock().lock();
    try {
      try {
        replaceEnforcer(newEnforcer());
        reloadRequired = false;
      } catch (RuntimeException | Error e) {
        // A committed transfer must not retain the previous owner's access after a failed reload.
        SyncedEnforcer denying = createEnforcer(null);
        denying.setAdapter(adapter);
        denying.enableAutoSave(true);
        replaceEnforcer(denying);
        reloadRequired = true;
        LOGGER.error("Could not reload policy after ownership transfer; access is denied", e);
        throw new BaseException(ErrorCode.UNAVAILABLE, "Authorization policy must be reloaded.", e);
      }
    } finally {
      reloadLock.writeLock().unlock();
    }
  }

  /**
   * Runs an operation on a fully loaded live policy.
   *
   * <p>Takes the <em>read</em> side of {@code reloadLock} on purpose: many grants may proceed
   * together (SyncedEnforcer still serializes mutations on one instance), while reload takes the
   * write side so a mutation cannot land on an enforcer that is about to be discarded. The lock
   * names refer to the live-enforcer pointer, not to Casbin read vs write.
   */
  private <T> T withPolicy(Function<SyncedEnforcer, T> action) {
    if (reloadRequired) {
      // Recover native grants even when OPA handles permission decisions.
      refreshAuthorizations(System.nanoTime());
    }
    reloadLock.readLock().lock();
    try {
      if (reloadRequired) {
        throw new BaseException(ErrorCode.UNAVAILABLE, "Authorization policy must be reloaded.");
      }
      return action.apply(currentEnforcer.get());
    } finally {
      reloadLock.readLock().unlock();
    }
  }

  @Override
  public boolean grantAuthorization(UUID principal, UUID resource, Privileges action) {
    return withPolicy(
        e -> e.addPolicy(principal.toString(), resource.toString(), action.toString()));
  }

  @Override
  public boolean revokeAuthorization(UUID principal, UUID resource, Privileges action) {
    return withPolicy(
        e -> e.removePolicy(principal.toString(), resource.toString(), action.toString()));
  }

  @Override
  public boolean clearAuthorizationsForPrincipal(UUID principal) {
    return withPolicy(e -> e.removeFilteredPolicy(PRINCIPAL_INDEX, principal.toString()));
  }

  @Override
  public boolean clearAuthorizationsForResource(UUID resource) {
    return withPolicy(e -> e.removeFilteredPolicy(RESOURCE_INDEX, resource.toString()));
  }

  @Override
  public boolean addHierarchyChild(UUID parent, UUID child) {
    return withPolicy(
        e -> e.addNamedGroupingPolicy(HIERARCHY_POLICY, parent.toString(), child.toString()));
  }

  @Override
  public boolean removeHierarchyChild(UUID parent, UUID child) {
    boolean removed =
        withPolicy(
            e ->
                e.removeNamedGroupingPolicy(HIERARCHY_POLICY, parent.toString(), child.toString()));
    if (removed) {
      countRemovedLinks(1);
    }
    return removed;
  }

  @Override
  public boolean removeHierarchyChildren(UUID resource) {
    // Only feeds countRemovedLinks: a child added between the two calls is removed but not counted.
    AtomicLong children = new AtomicLong();
    boolean removed =
        withPolicy(
            e -> {
              children.set(
                  e.getFilteredNamedGroupingPolicy(
                          HIERARCHY_POLICY, HIERARCHY_PARENT_INDEX, resource.toString())
                      .size());
              return e.removeFilteredNamedGroupingPolicy(
                  HIERARCHY_POLICY, HIERARCHY_PARENT_INDEX, resource.toString());
            });
    if (removed) {
      countRemovedLinks(children.get());
    }
    return removed;
  }

  /**
   * Counts removed grouping links and, once there are enough of them, rebuilds the role links so
   * the roles the removals left in jCasbin's role manager are released. Waiting for at least as
   * many removals as there are live links keeps the cost of the rebuild, which copies the live
   * policy, proportional to the removals. A failed rebuild keeps the live enforcer, and the next
   * one waits for more removals.
   */
  private void countRemovedLinks(long count) {
    if (removedLinks.addAndGet(count) < rebuildAfterRemovedLinks) {
      return;
    }
    reloadLock.writeLock().lock();
    try {
      long removed = removedLinks.get();
      if (reloadRequired || removed < rebuildAfterRemovedLinks) {
        return;
      }
      try {
        SyncedEnforcer live = currentEnforcer.get();
        long liveLinks = 0;
        for (String ptype : GROUPING_POLICIES) {
          liveLinks += live.getNamedGroupingPolicy(ptype).size();
        }
        if (removed >= liveLinks) {
          replaceEnforcer(rebuiltFrom(live));
        }
        rebuildAfterRemovedLinks = Math.max(minRemovedLinksBeforeRebuild, liveLinks);
      } catch (RuntimeException | Error e) {
        // The removal is already saved, so running out of memory for the copy must not fail it.
        LOGGER.warn("Could not rebuild the Casbin role links; keeping the current ones", e);
        rebuildAfterRemovedLinks = removed + minRemovedLinksBeforeRebuild;
      }
    } finally {
      reloadLock.writeLock().unlock();
    }
  }

  /**
   * Returns a new enforcer holding the live enforcer's policies and grouping links, built in memory
   * so it reads nothing from the database. Callers hold the reload write lock, so no local change
   * can land on the live enforcer while it is copied.
   */
  @VisibleForTesting
  SyncedEnforcer rebuiltFrom(SyncedEnforcer live) {
    SyncedEnforcer rebuilt = createEnforcer(null);
    List<List<String>> policies = live.getPolicy();
    if (!policies.isEmpty()) {
      rebuilt.addPolicies(policies);
    }
    for (String ptype : GROUPING_POLICIES) {
      List<List<String>> links = live.getNamedGroupingPolicy(ptype);
      if (!links.isEmpty()) {
        rebuilt.addNamedGroupingPolicies(ptype, links);
      }
    }
    // Attached only now: with an adapter, auto-save would write every copied rule to casbin_rule.
    rebuilt.setAdapter(adapter);
    rebuilt.enableAutoSave(true);
    return rebuilt;
  }

  /**
   * Removes the rules of all deleted resources at once. jCasbin re-indexes every remaining rule
   * after it removes one, so removing the rules of each deleted resource in turn would cost time in
   * proportion to the number of deleted resources times all the rules in the metastore. Instead
   * this deletes the rows in a few statements and swaps in an enforcer that holds the remaining
   * policy, under the exclusive side of {@code reloadLock} so no local change is lost.
   */
  @Override
  public void clearDeletedResources(List<DeletedResource> deleted) {
    if (deleted.isEmpty()) {
      return;
    }
    Set<String> resources =
        deleted.stream().map(DeletedResource::id).collect(Collectors.toUnmodifiableSet());
    Set<String> parents =
        deleted.stream()
            .filter(
                resource ->
                    resource.type() == SecurableType.SCHEMA
                        || resource.type() == SecurableType.CATALOG)
            .map(DeletedResource::id)
            .collect(Collectors.toUnmodifiableSet());
    if (reloadRequired) {
      refreshAuthorizations(System.nanoTime());
    }
    reloadLock.writeLock().lock();
    try {
      if (reloadRequired) {
        throw new BaseException(ErrorCode.UNAVAILABLE, "Authorization policy must be reloaded.");
      }
      deleteRules(List.copyOf(resources), List.copyOf(parents));
      replaceEnforcer(copyWithout(currentEnforcer.get(), resources, parents));
    } finally {
      reloadLock.writeLock().unlock();
    }
  }

  /**
   * Deletes the grants on {@code resources}, their links to their parents, and the links from
   * {@code parents} to their children.
   */
  private void deleteRules(List<String> resources, List<String> parents) {
    sessionFactory.inTransaction(
        session -> {
          for (int i = 0; i < resources.size(); i += DELETE_BATCH_SIZE) {
            List<String> batch =
                resources.subList(i, Math.min(resources.size(), i + DELETE_BATCH_SIZE));
            session
                .createNativeMutationQuery(
                    "DELETE FROM casbin_rule WHERE ptype IN ('p', :ptype) AND v1 IN (:resources)")
                .setParameter("ptype", HIERARCHY_POLICY)
                .setParameterList("resources", batch)
                .executeUpdate();
          }
          for (int i = 0; i < parents.size(); i += DELETE_BATCH_SIZE) {
            List<String> batch =
                parents.subList(i, Math.min(parents.size(), i + DELETE_BATCH_SIZE));
            session
                .createNativeMutationQuery(
                    "DELETE FROM casbin_rule WHERE ptype = :ptype AND v0 IN (:parents)")
                .setParameter("ptype", HIERARCHY_POLICY)
                .setParameterList("parents", batch)
                .executeUpdate();
          }
        });
  }

  /**
   * Returns a new enforcer with the live enforcer's policies and links, except those {@link
   * #deleteRules} deleted. It is built in memory, so it reads nothing from the database.
   */
  private SyncedEnforcer copyWithout(
      SyncedEnforcer live, Set<String> resources, Set<String> parents) {
    SyncedEnforcer copy = createEnforcer(null);
    List<List<String>> policies =
        live.getPolicy().stream()
            .filter(rule -> !resources.contains(rule.get(RESOURCE_INDEX)))
            .toList();
    if (!policies.isEmpty()) {
      copy.addPolicies(policies);
    }
    List<List<String>> grouping = live.getGroupingPolicy();
    if (!grouping.isEmpty()) {
      copy.addGroupingPolicies(grouping);
    }
    List<List<String>> links =
        live.getNamedGroupingPolicy(HIERARCHY_POLICY).stream()
            .filter(
                link ->
                    !resources.contains(link.get(HIERARCHY_CHILD_INDEX))
                        && !parents.contains(link.get(HIERARCHY_PARENT_INDEX)))
            .toList();
    if (!links.isEmpty()) {
      copy.addNamedGroupingPolicies(HIERARCHY_POLICY, links);
    }
    copy.setAdapter(adapter);
    copy.enableAutoSave(true);
    return copy;
  }

  @Override
  public UUID getHierarchyParent(UUID resource) {
    List<List<String>> policy =
        withPolicy(
            e ->
                e.getFilteredNamedGroupingPolicy(
                    HIERARCHY_POLICY, HIERARCHY_CHILD_INDEX, resource.toString()));
    if (policy.isEmpty() || policy.get(0).isEmpty()) {
      return null;
    }
    return UUID.fromString(policy.get(0).get(HIERARCHY_PARENT_INDEX));
  }

  @Override
  public boolean authorize(
      UUID principal, SecurableType resourceType, UUID resource, Privileges action) {
    return currentEnforcer
        .get()
        .enforce(principal.toString(), resource.toString(), action.toString());
  }

  @Override
  public boolean authorizeAny(
      UUID principal, SecurableType resourceType, UUID resource, Privileges... actions) {
    SyncedEnforcer enforcer = currentEnforcer.get();
    return Arrays.stream(actions)
        .anyMatch(
            action ->
                enforcer.enforce(principal.toString(), resource.toString(), action.toString()));
  }

  @Override
  public boolean authorizeAll(
      UUID principal, SecurableType resourceType, UUID resource, Privileges... actions) {
    SyncedEnforcer enforcer = currentEnforcer.get();
    return Arrays.stream(actions)
        .allMatch(
            action ->
                enforcer.enforce(principal.toString(), resource.toString(), action.toString()));
  }

  @Override
  public List<Privileges> listAuthorizations(UUID principal, UUID resource) {
    List<List<String>> list =
        withPolicy(e -> e.getPermissionsForUserInDomain(principal.toString(), resource.toString()));
    return list.stream()
        .map(l -> l.get(PRIVILEGE_INDEX))
        .map(Privileges::fromValue)
        .collect(Collectors.toList());
  }

  @Override
  public Map<UUID, List<Privileges>> listAuthorizations(UUID resource) {
    return withPolicy(e -> e.getFilteredPolicy(RESOURCE_INDEX, resource.toString())).stream()
        .collect(
            Collectors.groupingBy(
                l -> UUID.fromString(l.get(PRINCIPAL_INDEX)),
                Collectors.mapping(
                    l -> Privileges.fromValue(l.get(PRIVILEGE_INDEX)), Collectors.toList())));
  }

  /**
   * Reload after a deny if the in-memory policy may be stale. Returns true when the caller should
   * re-evaluate.
   */
  @Override
  public boolean refreshAuthorizations(long operationStartNanos) {
    try {
      if (reloadRequired) {
        reloadLock.writeLock().lock();
        try {
          if (reloadRequired) {
            reloadAuthorizations();
          }
          return true;
        } finally {
          reloadLock.writeLock().unlock();
        }
      }
      if (!refreshEnabled) {
        return false;
      }
      return refresher.checkAndReloadAfter(operationStartNanos);
    } catch (RuntimeException | Error e) {
      // The JDBC adapter throws Error after SQL retries fail.
      throw new BaseException(ErrorCode.UNAVAILABLE, "Authorization policy must be reloaded.", e);
    }
  }

  @Override
  public void close() {
    refresher.close();
    try {
      adapter.close();
    } catch (Exception e) {
      LOGGER.warn("Failed to close the Casbin JDBC adapter", e);
    }
  }

  CasbinPolicyRefresher getRefresher() {
    return refresher;
  }

  @VisibleForTesting
  void setMinRemovedLinksBeforeRebuild(long links) {
    minRemovedLinksBeforeRebuild = links;
    rebuildAfterRemovedLinks = links;
  }

  SyncedEnforcer getEnforcer() {
    return currentEnforcer.get();
  }
}
