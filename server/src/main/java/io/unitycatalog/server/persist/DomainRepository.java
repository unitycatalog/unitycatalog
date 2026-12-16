package io.unitycatalog.server.persist;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateDomain;
import io.unitycatalog.server.model.Domain;
import io.unitycatalog.server.model.DomainIcon;
import io.unitycatalog.server.model.ListDomainsResponse;
import io.unitycatalog.server.model.UpdateDomain;
import io.unitycatalog.server.persist.dao.DomainDAO;
import io.unitycatalog.server.persist.knowledge.KnowledgeIndexRepository;
import io.unitycatalog.server.persist.utils.TagKeys;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.knowledge.KnowledgePageToken;
import io.unitycatalog.server.service.knowledge.KnowledgeTimes;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.hibernate.Session;
import org.hibernate.SessionFactory;

/** Persists domains and resolves their tag bindings. */
public class DomainRepository {
  private static final Pattern ID = Pattern.compile("^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$");
  private static final Pattern UUID_ID =
      Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
  private static final Pattern ICON = Pattern.compile("^[a-z0-9-]{1,64}$");
  private static final Pattern COLOR = Pattern.compile("^#[0-9A-Fa-f]{6}$");
  private static final String LIST_OPERATION = "listDomains";
  private final Repositories repositories;
  private final SessionFactory sessionFactory;
  private final int maxCount;

  public DomainRepository(
      Repositories repositories, SessionFactory sessionFactory, ServerProperties properties) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
    this.maxCount = Integer.parseInt(properties.get(ServerProperties.Property.DOMAINS_MAX_COUNT));
  }

  /** A created domain and its internal ID, which grants on the domain are keyed by. */
  public record Created(Domain domain, UUID id) {}

  public Created create(String requestedId, CreateDomain input) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          lockDomains(session);
          String id = requestedId == null ? UUID.randomUUID().toString() : requestedId;
          if (requestedId != null && !ID.matcher(requestedId).matches()) {
            throw invalid("Invalid domain_id");
          }
          String key = input.getTagKey();
          TagKeys.validate(key);
          if (key.contains("/")) {
            throw invalid("tag_key must not contain '/'");
          }
          if (find(session, id) != null) {
            throw new BaseException(ErrorCode.ALREADY_EXISTS, "domain_id already exists");
          }
          if (bound(session, key)) {
            throw new BaseException(ErrorCode.ALREADY_EXISTS, "tag_key already exists");
          }
          long count =
              session.createQuery("select count(d) from DomainDAO d", Long.class).getSingleResult();
          if (count >= maxCount) {
            throw new BaseException(ErrorCode.FAILED_PRECONDITION, "Domain limit reached");
          }
          validate(input.getSubtitle(), input.getDescription(), input.getIcon());
          DomainDAO dao = new DomainDAO();
          dao.setDomainId(id);
          dao.setTagKey(key);
          dao.setDraft(Boolean.TRUE.equals(input.getDraft()));
          dao.setSubtitle(input.getSubtitle());
          dao.setDescription(input.getDescription());
          setIcon(dao, input.getIcon());
          Date now = new Date();
          dao.setCreateTime(now);
          dao.setUpdateTime(now);
          session.persist(dao);
          return new Created(toModel(dao), dao.getId());
        },
        "Failed to create domain",
        false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /** The domain, or empty when it doesn't exist or is a draft the caller may not see. */
  public Optional<Domain> get(String id) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        s ->
            Optional.ofNullable(find(s, id))
                .filter(DomainRepository::isVisible)
                .map(DomainRepository::toModel),
        "Failed to get domain",
        true);
  }

  /** Returns the internal ID of a domain visible to this request. */
  public Optional<UUID> readableUuid(String domainId) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> readableUuidOf(session, domainId),
        "Failed to resolve domain",
        true);
  }

  /** One page of the domains the caller may see: drafts only for metastore admins. */
  public ListDomainsResponse list(Integer pageSize, Optional<String> pageToken) {
    int size = pageSize == null ? 1000 : pageSize;
    if (size < 1 || size > 1000) throw invalid("page_size must be between 1 and 1000");
    String scope =
        KnowledgePageToken.scope(
            String.valueOf(IdentityUtils.findPrincipalEmailAddress()), LIST_OPERATION);
    String cursor = pageToken.map(token -> cursorOf(token, scope)).orElse(null);
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          List<String> clauses = new ArrayList<>();
          if (cursor != null) clauses.add("domainId > :cursor");
          if (!IdentityUtils.isRequestMetastoreAdmin()) clauses.add("draft = false");
          String where = clauses.isEmpty() ? "" : " where " + String.join(" and ", clauses);
          var query =
              session
                  .createQuery("from DomainDAO" + where + " order by domainId", DomainDAO.class)
                  .setMaxResults(size + 1);
          if (cursor != null) query.setParameter("cursor", cursor);
          List<DomainDAO> rows = query.list();
          String next = null;
          if (rows.size() > size) {
            rows = rows.subList(0, size);
            next =
                KnowledgePageToken.encode(scope, List.of(rows.get(rows.size() - 1).getDomainId()));
          }
          return new ListDomainsResponse()
              .domains(rows.stream().map(DomainRepository::toModel).toList())
              .nextPageToken(next);
        },
        "Failed to list domains",
        true);
  }

  public Domain update(String id, UUID expectedId, UpdateDomain input, Set<String> mask) {
    if (mask.isEmpty() || !Set.of("icon", "subtitle", "description", "draft").containsAll(mask)) {
      throw invalid("Invalid update_mask");
    }
    validate(
        mask.contains("subtitle") ? input.getSubtitle() : null,
        mask.contains("description") ? input.getDescription() : null,
        mask.contains("icon") ? input.getIcon() : null);
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          lockDomains(session);
          DomainDAO dao = getOrThrow(session, id, expectedId);
          if (mask.contains("subtitle")) dao.setSubtitle(input.getSubtitle());
          if (mask.contains("description")) dao.setDescription(input.getDescription());
          if (mask.contains("icon")) setIcon(dao, input.getIcon());
          if (mask.contains("draft")) dao.setDraft(Boolean.TRUE.equals(input.getDraft()));
          dao.setUpdateTime(new Date());
          return toModel(dao);
        },
        "Failed to update domain",
        false);
  }

  /**
   * Deletes a domain. With {@code force}, its pages and their links are deleted in the same
   * transaction. Without it, a domain with pages is refused.
   */
  public void delete(String id, UUID expectedId, boolean force) {
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          lockDomains(session);
          DomainDAO dao = getOrThrow(session, id, expectedId);
          Long pageCount =
              session
                  .createSelectionQuery(
                      "select count(*) from PageDAO where domainId = :domainId", Long.class)
                  .setParameter("domainId", dao.getId())
                  .getSingleResult();
          if (pageCount > 0 && !force) {
            throw new BaseException(
                ErrorCode.FAILED_PRECONDITION,
                "Domain has dependent records; retry with force=true to delete them with the"
                    + " domain");
          }
          Long externalReferences =
              session
                  .createSelectionQuery(
                      "select count(*) from PageDAO p where p.domainId <> :domainId and"
                          + " (p.appliesTo in (select c.id from PageDAO c where c.domainId ="
                          + " :domainId) or p.origin in (select c.id from PageDAO c where"
                          + " c.domainId = :domainId) or p.destination in (select c.id from PageDAO"
                          + " c where c.domainId = :domainId))",
                      Long.class)
                  .setParameter("domainId", dao.getId())
                  .getSingleResult();
          if (externalReferences > 0) {
            throw new BaseException(
                ErrorCode.FAILED_PRECONDITION,
                "Domain pages are referenced by " + externalReferences + " pages");
          }
          List<UUID> remainingPages =
              session
                  .createSelectionQuery(
                      "select id from PageDAO where domainId = :domainId", UUID.class)
                  .setParameter("domainId", dao.getId())
                  .getResultList();
          KnowledgeIndexRepository index = new KnowledgeIndexRepository();
          remainingPages.forEach(pageId -> index.deletePage(session, pageId));
          session.remove(dao);
          return null;
        },
        "Failed to delete domain",
        false,
        Optional.of(Connection.TRANSACTION_READ_COMMITTED));
  }

  /**
   * Locks the metastore row until the transaction ends. Domain and page mutations take this lock
   * first, so each sees the others' committed decisions.
   *
   * @throws BaseException with INTERNAL if the server has not initialized the metastore
   */
  public void lockDomains(Session session) {
    if (repositories.getMetastoreRepository().getMetastoreDAOForUpdate(session) == null) {
      throw new BaseException(
          ErrorCode.INTERNAL,
          "No metastore found. Please check if the server is initialized properly.");
    }
  }

  /**
   * Returns the domain_id in a {@code domains/{domain_id}} name. A name that is not of that form
   * gives INVALID_ARGUMENT.
   */
  public static String domainIdOf(String name) {
    return domainIdOrEmpty(name).orElseThrow(() -> invalid("domain must be domains/{domain_id}"));
  }

  /** Returns the domain ID for a valid resource name, or empty for a malformed value. */
  public static Optional<String> domainIdOrEmpty(String name) {
    String prefix = "domains/";
    if (name == null || !name.startsWith(prefix)) {
      return Optional.empty();
    }
    String id = name.substring(prefix.length());
    if (!ID.matcher(id).matches() && !UUID_ID.matcher(id).matches()) {
      return Optional.empty();
    }
    return Optional.of(id);
  }

  /** Returns the UUID of the domain with this domain_id, inside the caller's transaction. */
  public static Optional<UUID> uuidOf(Session session, String domainId) {
    return session
        .createSelectionQuery("select id from DomainDAO where domainId = :domainId", UUID.class)
        .setParameter("domainId", domainId)
        .getResultList()
        .stream()
        .findFirst();
  }

  /**
   * Returns the {@code domains/{domain_id}} name for a domain UUID, inside the caller's
   * transaction.
   */
  public static Optional<String> nameOf(Session session, UUID id) {
    if (id == null) return Optional.empty();
    return Optional.ofNullable(session.find(DomainDAO.class, id))
        .map(dao -> "domains/" + dao.getDomainId());
  }

  /**
   * Returns the {@code domains/{domain_id}} names of the domains with these UUIDs, in one query. A
   * null id has no entry; the map is mutable so a null lookup is safe.
   */
  public static Map<UUID, String> namesOf(Session session, Collection<UUID> ids) {
    Map<UUID, String> names = new HashMap<>();
    List<UUID> present = ids.stream().filter(java.util.Objects::nonNull).distinct().toList();
    if (present.isEmpty()) return names;
    session
        .createSelectionQuery("from DomainDAO where id in :ids", DomainDAO.class)
        .setParameter("ids", present)
        .getResultList()
        .forEach(dao -> names.put(dao.getId(), "domains/" + dao.getDomainId()));
    return names;
  }

  /**
   * Like {@link #nameOf}, but a draft domain has no name for a caller who is not a metastore admin,
   * as for them it doesn't exist. Use it to render a domain in a response.
   */
  public static Optional<String> readableNameOf(Session session, UUID id) {
    if (id == null) return Optional.empty();
    return Optional.ofNullable(session.find(DomainDAO.class, id))
        .filter(DomainRepository::isVisible)
        .map(dao -> "domains/" + dao.getDomainId());
  }

  /**
   * Like {@link #namesOf}, but a draft domain has no entry for a caller who is not a metastore
   * admin.
   */
  public static Map<UUID, String> readableNamesOf(Session session, Collection<UUID> ids) {
    Map<UUID, String> names = new HashMap<>();
    List<UUID> present = ids.stream().filter(java.util.Objects::nonNull).distinct().toList();
    if (present.isEmpty()) return names;
    session
        .createSelectionQuery("from DomainDAO where id in :ids", DomainDAO.class)
        .setParameter("ids", present)
        .getResultList()
        .stream()
        .filter(DomainRepository::isVisible)
        .forEach(dao -> names.put(dao.getId(), "domains/" + dao.getDomainId()));
    return names;
  }

  /**
   * Returns, for each asset, the {@code domains/{domain_id}} names of the domains its effective tag
   * keys bind, sorted by domain id. An asset in no domain maps to an empty list. A draft domain is
   * left out unless the caller is a metastore admin. Runs one tag-key lookup for the whole batch,
   * so call it once per batch, inside a transaction.
   */
  public Map<UUID, List<String>> domainsOf(Session session, Collection<UUID> assetIds) {
    Map<UUID, Set<String>> keysByAsset =
        repositories.getTagRepository().effectiveTagKeys(session, assetIds);
    Set<String> keys = new HashSet<>();
    keysByAsset.values().forEach(keys::addAll);
    Map<String, String> domainIdByKey = new HashMap<>();
    List<String> keyList = new ArrayList<>(keys);
    String drafts = IdentityUtils.isRequestMetastoreAdmin() ? "" : " and draft = false";
    for (int start = 0; start < keyList.size(); start += 500) {
      session
          .createQuery("from DomainDAO where tagKey in :keys" + drafts, DomainDAO.class)
          .setParameter("keys", keyList.subList(start, Math.min(keyList.size(), start + 500)))
          .list()
          .forEach(dao -> domainIdByKey.put(dao.getTagKey(), dao.getDomainId()));
    }
    Map<UUID, List<String>> result = new HashMap<>();
    keysByAsset.forEach(
        (assetId, assetKeys) -> result.put(assetId, domainNames(assetKeys, domainIdByKey)));
    return result;
  }

  private static List<String> domainNames(Set<String> keys, Map<String, String> domainIdByKey) {
    return keys.stream()
        .filter(domainIdByKey::containsKey)
        .map(domainIdByKey::get)
        .sorted()
        .map(id -> "domains/" + id)
        .toList();
  }

  /**
   * Returns the key bound to a domain, inside the caller's transaction. A draft domain has no key
   * for a caller who is not a metastore admin.
   */
  public Optional<String> tagKey(Session session, String domainId) {
    return Optional.ofNullable(find(session, domainId))
        .filter(DomainRepository::isVisible)
        .map(DomainDAO::getTagKey);
  }

  /**
   * Returns the UUID of a domain the caller may see, inside the caller's transaction. A draft is
   * visible only to a metastore admin.
   */
  public static Optional<UUID> readableUuidOf(Session session, String domainId) {
    return Optional.ofNullable(find(session, domainId))
        .filter(DomainRepository::isVisible)
        .map(DomainDAO::getId);
  }

  // Export gating: the export's batch check, by the domain read rule.
  /** The domains among {@code ids} the caller may see, inside the caller's transaction. */
  public static Set<UUID> readableIds(Session session, Collection<UUID> ids) {
    Set<UUID> readable = new HashSet<>();
    if (ids.isEmpty()) return readable;
    session
        .createSelectionQuery("from DomainDAO where id in :ids", DomainDAO.class)
        .setParameter("ids", ids)
        .getResultList()
        .stream()
        .filter(DomainRepository::isVisible)
        .forEach(dao -> readable.add(dao.getId()));
    return readable;
  }

  /** A draft domain is visible to metastore admins only; a published one to everyone. */
  private static boolean isVisible(DomainDAO dao) {
    return !dao.isDraft() || IdentityUtils.isRequestMetastoreAdmin();
  }

  static boolean bound(Session session, String key) {
    return !session
        .createQuery("select id from DomainDAO where tagKey = :key", UUID.class)
        .setParameter("key", key)
        .setMaxResults(1)
        .list()
        .isEmpty();
  }

  private static DomainDAO find(Session session, String id) {
    return session
        .createQuery("from DomainDAO where domainId = :id", DomainDAO.class)
        .setParameter("id", id)
        .uniqueResult();
  }

  private static DomainDAO getOrThrow(Session session, String id, UUID expectedId) {
    DomainDAO dao = find(session, id);
    if (dao == null || !dao.getId().equals(expectedId) || !isVisible(dao)) {
      throw new BaseException(ErrorCode.NOT_FOUND, "Domain not found");
    }
    return dao;
  }

  private static void validate(String subtitle, String description, DomainIcon icon) {
    if ((subtitle != null && subtitle.length() > 280)
        || (description != null && description.length() > 4096)) {
      throw invalid("Domain text is too long");
    }
    if (icon != null
        && (icon.getName() == null
            || !ICON.matcher(icon.getName()).matches()
            || icon.getColor() == null
            || !COLOR.matcher(icon.getColor()).matches())) {
      throw invalid("Invalid icon");
    }
  }

  private static void setIcon(DomainDAO dao, DomainIcon icon) {
    dao.setIconName(icon == null ? null : icon.getName());
    dao.setIconColor(icon == null ? null : icon.getColor());
  }

  /**
   * Returns the model of a domain, as {@link #get} returns it. Batch callers render with this
   * function, so the export line of a domain equals its get response.
   */
  public static Domain toModel(DomainDAO dao) {
    Domain domain =
        new Domain()
            .name("domains/" + dao.getDomainId())
            .domainId(dao.getDomainId())
            .tagKey(dao.getTagKey())
            .effectiveDraft(dao.isDraft())
            .subtitle(dao.getSubtitle())
            .description(dao.getDescription())
            .createTime(KnowledgeTimes.format(dao.getCreateTime()))
            .updateTime(KnowledgeTimes.format(dao.getUpdateTime()));
    if (dao.getIconName() != null) {
      domain.icon(new DomainIcon().name(dao.getIconName()).color(dao.getIconColor()));
    }
    return domain;
  }

  /** Returns the domain_id a list page token resumes after, rejecting tokens of other lists. */
  private static String cursorOf(String token, String scope) {
    List<String> position = KnowledgePageToken.decode(token, scope);
    if (position.size() != 1) throw invalid("Invalid page_token");
    return position.get(0);
  }

  private static BaseException invalid(String message) {
    return new BaseException(ErrorCode.INVALID_ARGUMENT, message);
  }
}
