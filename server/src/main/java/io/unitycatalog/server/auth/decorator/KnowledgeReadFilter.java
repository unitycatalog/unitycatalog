package io.unitycatalog.server.auth.decorator;

import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.UnityAccessEvaluator.Batch;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.SnippetAssetLink;
import io.unitycatalog.server.model.SnippetAssetType;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.dao.SnippetAssetLinkDAO;
import io.unitycatalog.server.persist.dao.UserDAO;
import io.unitycatalog.server.persist.knowledge.AssetResolver;
import io.unitycatalog.server.persist.knowledge.AssetResolver.ResolvedAsset;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.SneakyThrows;
import org.hibernate.Session;
import org.hibernate.SessionFactory;

/**
 * Decides which knowledge records the current principal may read, from the Unity Catalog assets
 * they link. One instance serves the server.
 *
 * <p>A snippet is readable when the principal can read every linked table by its normal GET check.
 * External URLs need no check; with authorization disabled everything is readable. Each call makes
 * its own authorization batches, which are not thread-safe.
 */
public class KnowledgeReadFilter {
  private static final int IN_CHUNK_SIZE = 500;

  private final UnityAccessEvaluator evaluator;
  private final UserRepository userRepository;
  private final MetastoreRepository metastoreRepository;
  private final SessionFactory sessionFactory;
  private final AssetResolver assetResolver = new AssetResolver();
  private final boolean authorizationEnabled;

  @SneakyThrows
  public KnowledgeReadFilter(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties) {
    this.evaluator =
        new UnityAccessEvaluator(authorizer, serverProperties.isStrictPrivilegeChecksEnabled());
    this.userRepository = repositories.getUserRepository();
    this.metastoreRepository = repositories.getMetastoreRepository();
    this.sessionFactory = repositories.getSessionFactory();
    this.authorizationEnabled = serverProperties.isAuthorizationEnabled();
  }

  /** A securable named as a tag assignment names it: its type and its full name. */
  public record Securable(SecurableType type, String fullName) {}

  /** The principal and the metastore a check runs for. */
  private record Caller(UUID principal, UUID metastore) {}

  /**
   * Returns the ids the principal may read, in one transaction of its own. An id with no table link
   * is returned because there is nothing to check. That includes an id that names no snippet, so a
   * caller that needs a served snippet must check that separately.
   *
   * @param snippetIds ids to check
   */
  public Set<UUID> readableSnippetIds(Collection<UUID> snippetIds) {
    if (!authorizationEnabled) {
      return new HashSet<>(snippetIds);
    }
    if (snippetIds.isEmpty()) {
      return Set.of();
    }
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> readableSnippetIds(session, snippetIds),
        "Failed to check snippet access",
        /* readOnly= */ true);
  }

  /**
   * Returns the snippets the principal may read. The links of all the snippets are loaded together,
   * and each distinct linked asset is evaluated once.
   *
   * @param session the caller's session, inside its transaction
   */
  public Set<UUID> readableSnippetIds(Session session, Collection<UUID> snippetIds) {
    if (!authorizationEnabled) {
      return new HashSet<>(snippetIds);
    }
    Optional<Caller> caller = callerIn(session);
    if (caller.isEmpty()) {
      return Set.of();
    }
    Map<UUID, List<SnippetAssetLinkDAO>> links = linksOf(session, snippetIds);
    List<SnippetAssetLink> assetLinks = new ArrayList<>();
    for (SnippetAssetLinkDAO link : links.values().stream().flatMap(List::stream).toList()) {
      if (namesAsset(link)) {
        assetLinks.add(toAssetLink(link));
      }
    }
    Map<String, ResolvedAsset> assets = assetResolver.resolve(session, assetLinks);
    Set<UUID> readable = readableAssetIds(caller.get(), assets.values());
    Set<UUID> result = new HashSet<>();
    for (UUID snippetId : snippetIds) {
      List<SnippetAssetLinkDAO> own = links.getOrDefault(snippetId, List.of());
      if (own.stream()
          .filter(KnowledgeReadFilter::namesAsset)
          .allMatch(dao -> isReadable(dao, assets, readable))) {
        result.add(snippetId);
      }
    }
    return result;
  }

  /** Whether the principal may read the snippet. */
  public boolean canRead(UUID snippetId) {
    return readableSnippetIds(List.of(snippetId)).contains(snippetId);
  }

  /**
   * Returns the assets the principal may read, by each asset's own GET expression: a table or view
   * with GET_TABLE, a function with GET_FUNCTION. Each asset is checked once.
   */
  public Set<UUID> readableAssets(Collection<ResolvedAsset> assets) {
    if (!authorizationEnabled) {
      return assets.stream().map(ResolvedAsset::id).collect(Collectors.toSet());
    }
    return currentCaller().map(caller -> readableAssetIds(caller, assets)).orElse(Set.of());
  }

  /** Like {@link #readableAssets(Collection)}, inside the caller's transaction. */
  public Set<UUID> readableAssets(Session session, Collection<ResolvedAsset> assets) {
    if (!authorizationEnabled) {
      return assets.stream().map(ResolvedAsset::id).collect(Collectors.toSet());
    }
    return callerIn(session).map(caller -> readableAssetIds(caller, assets)).orElse(Set.of());
  }

  /**
   * Returns the securables the principal may read, inside the caller's transaction. Tables and
   * functions use GET_TABLE and GET_FUNCTION, schemas GET_SCHEMA and catalogs GET_CATALOG, with the
   * metastore bound. A name that matches no securable is not returned.
   */
  public Set<Securable> readableSecurables(Session session, Collection<Securable> securables) {
    if (!authorizationEnabled) {
      return new HashSet<>(securables);
    }
    Optional<Caller> caller = callerIn(session);
    if (caller.isEmpty()) {
      return Set.of();
    }
    Set<Securable> readable = new HashSet<>();
    readable.addAll(readableAssetSecurables(session, caller.get(), securables));
    readable.addAll(readableSchemaSecurables(session, caller.get(), securables));
    readable.addAll(readableCatalogSecurables(session, caller.get(), securables));
    return readable;
  }

  /**
   * Tables and functions are resolved in one call per type: a table and a function may share a
   * name, and the resolver keys its result by name alone.
   */
  private Set<Securable> readableAssetSecurables(
      Session session, Caller caller, Collection<Securable> securables) {
    Set<Securable> result = new HashSet<>();
    for (SecurableType type : List.of(SecurableType.TABLE, SecurableType.FUNCTION)) {
      result.addAll(readableAssetSecurablesOf(session, caller, type, securables));
    }
    return result;
  }

  private Set<Securable> readableAssetSecurablesOf(
      Session session,
      Caller caller,
      SecurableType securableType,
      Collection<Securable> securables) {
    List<String> references = namesOf(securables, securableType);
    Map<String, ResolvedAsset> assets =
        securableType == SecurableType.FUNCTION
            ? assetResolver.resolveFunctions(session, references)
            : assetResolver.resolve(
                session,
                references.stream()
                    .map(
                        name ->
                            new SnippetAssetLink()
                                .assetType(SnippetAssetType.UC_TABLE)
                                .assetId(name))
                    .toList());
    Set<UUID> readable = readableAssetIds(caller, assets.values());
    Set<Securable> result = new HashSet<>();
    for (String name : references) {
      ResolvedAsset asset = assets.get(name);
      if (asset != null && readable.contains(asset.id())) {
        result.add(new Securable(securableType, name));
      }
    }
    return result;
  }

  private Set<Securable> readableSchemaSecurables(
      Session session, Caller caller, Collection<Securable> securables) {
    List<String> names = namesOf(securables, SecurableType.SCHEMA);
    Map<String, Object[]> schemas = new HashMap<>();
    for (List<String> chunk : chunks(names)) {
      session
          .createSelectionQuery(
              "select concat(c.name, '.', s.name), s.id, c.id from SchemaInfoDAO s, CatalogInfoDAO"
                  + " c where s.catalogId = c.id and concat(c.name, '.', s.name) in :names",
              Object[].class)
          .setParameter("names", chunk)
          .getResultList()
          .forEach(row -> schemas.put((String) row[0], row));
    }
    Batch batch =
        evaluator.batch(
            caller.principal(),
            AuthorizeExpressions.GET_SCHEMA,
            Map.of(),
            IdentityUtils.requestOperationStart());
    Set<Securable> result = new HashSet<>();
    for (Securable securable : securables) {
      Object[] row = schemas.get(securable.fullName());
      if (securable.type() == SecurableType.SCHEMA
          && row != null
          && batch.evaluate(
              Map.of(
                  SecurableType.METASTORE, caller.metastore(),
                  SecurableType.CATALOG, (UUID) row[2],
                  SecurableType.SCHEMA, (UUID) row[1]))) {
        result.add(securable);
      }
    }
    return result;
  }

  private Set<Securable> readableCatalogSecurables(
      Session session, Caller caller, Collection<Securable> securables) {
    List<String> names = namesOf(securables, SecurableType.CATALOG);
    Map<String, UUID> catalogs = new HashMap<>();
    for (List<String> chunk : chunks(names)) {
      session
          .createSelectionQuery(
              "select c.name, c.id from CatalogInfoDAO c where c.name in :names", Object[].class)
          .setParameter("names", chunk)
          .getResultList()
          .forEach(row -> catalogs.put((String) row[0], (UUID) row[1]));
    }
    Batch batch =
        evaluator.batch(
            caller.principal(),
            AuthorizeExpressions.GET_CATALOG,
            Map.of(),
            IdentityUtils.requestOperationStart());
    Set<Securable> result = new HashSet<>();
    for (Securable securable : securables) {
      UUID catalog = catalogs.get(securable.fullName());
      if (securable.type() == SecurableType.CATALOG
          && catalog != null
          && batch.evaluate(
              Map.of(
                  SecurableType.METASTORE, caller.metastore(), SecurableType.CATALOG, catalog))) {
        result.add(securable);
      }
    }
    return result;
  }

  /**
   * The ids of the assets the caller may read, each checked once with its own expression: GET_TABLE
   * for a table, GET_FUNCTION for a function.
   */
  private Set<UUID> readableAssetIds(Caller caller, Collection<ResolvedAsset> assets) {
    Batch tables =
        evaluator.batch(
            caller.principal(),
            AuthorizeExpressions.GET_TABLE,
            Map.of(),
            IdentityUtils.requestOperationStart());
    Batch functions =
        evaluator.batch(
            caller.principal(),
            AuthorizeExpressions.GET_FUNCTION,
            Map.of(),
            IdentityUtils.requestOperationStart());
    Map<UUID, ResolvedAsset> distinct = new HashMap<>();
    assets.forEach(asset -> distinct.putIfAbsent(asset.id(), asset));
    Set<UUID> readable = new HashSet<>();
    for (ResolvedAsset asset : distinct.values()) {
      boolean isFunction = "ASSET_TYPE_UC_FUNCTION".equals(asset.assetType());
      SecurableType kind = isFunction ? SecurableType.FUNCTION : SecurableType.TABLE;
      Batch batch = isFunction ? functions : tables;
      if (batch.evaluate(
          Map.of(
              SecurableType.METASTORE,
              caller.metastore(),
              SecurableType.CATALOG,
              asset.catalogId(),
              SecurableType.SCHEMA,
              asset.schemaId(),
              kind,
              asset.id()))) {
        readable.add(asset.id());
      }
    }
    return readable;
  }

  private static boolean isReadable(
      SnippetAssetLinkDAO link, Map<String, ResolvedAsset> assets, Set<UUID> readable) {
    ResolvedAsset asset = assets.get(link.getAssetUuid().toString());
    return asset != null && readable.contains(asset.id());
  }

  private static SnippetAssetLink toAssetLink(SnippetAssetLinkDAO link) {
    return new SnippetAssetLink()
        .assetType(SnippetAssetType.fromValue(link.getAssetType()))
        .assetId(link.getAssetUuid().toString());
  }

  /** Whether a link names a Unity Catalog table that needs a read check. */
  private static boolean namesAsset(SnippetAssetLinkDAO link) {
    return link.getAssetUuid() != null
        && SnippetAssetType.UC_TABLE.getValue().equals(link.getAssetType());
  }

  private static List<String> namesOf(Collection<Securable> securables, SecurableType type) {
    return securables.stream()
        .filter(securable -> securable.type() == type)
        .map(Securable::fullName)
        .distinct()
        .toList();
  }

  private static <T> List<List<T>> chunks(List<T> values) {
    List<List<T>> chunks = new ArrayList<>();
    for (int start = 0; start < values.size(); start += IN_CHUNK_SIZE) {
      chunks.add(values.subList(start, Math.min(values.size(), start + IN_CHUNK_SIZE)));
    }
    return chunks;
  }

  private static Map<UUID, List<SnippetAssetLinkDAO>> linksOf(
      Session session, Collection<UUID> snippetIds) {
    Map<UUID, List<SnippetAssetLinkDAO>> bySnippet = new HashMap<>();
    List<UUID> ids = snippetIds.stream().distinct().toList();
    for (List<UUID> chunk : chunks(ids)) {
      session
          .createSelectionQuery(
              "from SnippetAssetLinkDAO where snippetId in :ids", SnippetAssetLinkDAO.class)
          .setParameter("ids", chunk)
          .getResultList()
          .forEach(
              link ->
                  bySnippet.computeIfAbsent(link.getSnippetId(), k -> new ArrayList<>()).add(link));
    }
    return bySnippet;
  }

  /** The principal and metastore inside the caller's session, empty for an unknown principal. */
  private Optional<Caller> callerIn(Session session) {
    String email = IdentityUtils.findPrincipalEmailAddress();
    if (email == null) {
      return Optional.empty();
    }
    UserDAO user = userRepository.getUserByEmail(session, email);
    if (user == null) {
      return Optional.empty();
    }
    return Optional.of(
        new Caller(
            user.getId(),
            Objects.requireNonNull(metastoreRepository.getMetastoreDAO(session)).getId()));
  }

  /** The principal and metastore outside a transaction, empty without a principal. */
  private Optional<Caller> currentCaller() {
    UUID principal = userRepository.findPrincipalId();
    return principal == null
        ? Optional.empty()
        : Optional.of(new Caller(principal, metastoreRepository.getMetastoreId()));
  }
}
