package io.unitycatalog.server.auth;

import io.unitycatalog.server.persist.model.Privileges;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.locks.Lock;
import org.casbin.jcasbin.main.SyncedEnforcer;
import org.casbin.jcasbin.model.Model;
import org.casbin.jcasbin.persist.Adapter;
import org.casbin.jcasbin.rbac.RoleManager;

/**
 * A {@link SyncedEnforcer} that decides requests from the policy and role-link indexes.
 *
 * <p>jCasbin's {@code enforce} evaluates the model's matcher once for every {@code p} rule until
 * one allows the request, so a check that is denied, or allowed by a rule near the end, costs time
 * in proportion to all grants and owners in the metastore. Every table, volume, function and model
 * adds an OWNER rule, so with tens of thousands of objects a single check takes tens of
 * milliseconds, and a page of a listing filtered for a user who is not an owner or admin takes
 * seconds.
 *
 * <p>The matcher in {@code jcasbin_auth_model.conf} allows a request when a rule names the
 * principal, the privilege and either the resource itself or, for privileges other than OWNER, an
 * ancestor that reaches the resource through {@code g2} hierarchy links. This class answers exactly
 * that by looking each candidate rule up in the policy index, walking up from the resource through
 * the role manager. The matcher's {@code g(p.sub, r.sub)} only equals {@code p.sub == r.sub} while
 * there are no {@code g} rules; Unity Catalog writes none, so if any are loaded, or a request has
 * another shape, the matcher is evaluated as before.
 *
 * <p>This relies on the following, checked against jCasbin 1.99.0. Check them again when upgrading
 * jCasbin or changing the model:
 *
 * <ul>
 *   <li>{@link Model#hasPolicy} looks a rule up by its {@code List.toString()} text, so the lookup
 *       is exact only while no value contains {@code ", "}. Unity Catalog's principals and
 *       resources are ids and its actions are privilege names.
 *   <li>jCasbin creates the {@code g2} role manager as {@code DomainManager(10)}, which follows at
 *       most ten links.
 *   <li>No matching function is registered on the role managers.
 *   <li>Enforcement is on: {@code enableEnforce(false)}, which allows every request, is ignored.
 * </ul>
 */
class IndexedEnforcer extends SyncedEnforcer {

  private static final String POLICY = "p";
  private static final String USER_GROUPING = "g";
  private static final String HIERARCHY_GROUPING = "g2";
  private static final String OWNER = Privileges.OWNER.toString();

  /** jCasbin's default role manager follows at most this many links in {@code hasLink}. */
  private static final int MAX_HIERARCHY_LEVEL = 10;

  IndexedEnforcer(Model model, Adapter adapter) {
    super(model, adapter);
  }

  @Override
  public boolean enforce(Object... rvals) {
    if (rvals.length != 3
        || !(rvals[0] instanceof String principal)
        || !(rvals[1] instanceof String resource)
        || !(rvals[2] instanceof String action)) {
      return super.enforce(rvals);
    }
    Boolean decision;
    Lock lock = getReadWriteLock().readLock();
    lock.lock();
    try {
      decision = decide(principal, resource, action);
    } finally {
      lock.unlock();
    }
    return decision != null ? decision : super.enforce(rvals);
  }

  /** Returns the matcher's decision, or null when it has to be evaluated rule by rule. */
  private Boolean decide(String principal, String resource, String action) {
    Model model = getModel();
    if (!model.getPolicy("g", USER_GROUPING).isEmpty()) {
      return null;
    }
    if (OWNER.equals(action)) {
      return model.hasPolicy(POLICY, POLICY, List.of(principal, resource, action));
    }
    RoleManager hierarchy = getNamedRoleManager(HIERARCHY_GROUPING);
    if (hierarchy == null) {
      return null;
    }
    Set<String> visited = new HashSet<>();
    List<String> level = List.of(resource);
    for (int depth = 0; depth <= MAX_HIERARCHY_LEVEL && !level.isEmpty(); depth++) {
      List<String> parents = new ArrayList<>();
      for (String candidate : level) {
        if (!visited.add(candidate)) {
          continue;
        }
        if (model.hasPolicy(POLICY, POLICY, List.of(principal, candidate, action))) {
          return true;
        }
        // getUsers adds and removes a role for an unknown name, so walks must not run it
        // concurrently. Every walk takes this monitor; hasLink locks the role manager inside it.
        synchronized (hierarchy) {
          parents.addAll(hierarchy.getUsers(candidate));
        }
      }
      level = parents;
    }
    return false;
  }
}
