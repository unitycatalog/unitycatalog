package io.unitycatalog.server.persist.knowledge;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ListSnippetsResponse;
import io.unitycatalog.server.model.Snippet;
import io.unitycatalog.server.model.SnippetAssetLink;
import io.unitycatalog.server.model.SnippetAssetType;
import io.unitycatalog.server.persist.DomainRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.TagRepository;
import io.unitycatalog.server.persist.dao.SnippetAssetLinkDAO;
import io.unitycatalog.server.persist.dao.SnippetDAO;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.knowledge.KnowledgePageToken;
import io.unitycatalog.server.service.knowledge.KnowledgeTimes;
import io.unitycatalog.server.utils.IdentityUtils;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.hibernate.Session;
import org.hibernate.SessionFactory;

/**
 * Reads served snippets: get, list, and the batch renderer that search shares. A snippet is served
 * when a sync key still points at it and every Unity Catalog asset it names still exists.
 */
public class SnippetRepository {
  private static final String LIST_OPERATION = "listSnippets";

  private final Repositories repositories;
  private final SessionFactory sessionFactory;
  private final AssetResolver assetResolver = new AssetResolver();

  public SnippetRepository(Repositories repositories, SessionFactory sessionFactory) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
  }

  /** The NOT_FOUND error for a snippet that isn't served, named by the id the caller sent. */
  public static BaseException notFound(String snippetId) {
    return new BaseException(
        ErrorCode.NOT_FOUND, "Snippet not found: " + SnippetRows.NAME_PREFIX + snippetId);
  }

  /**
   * Returns the snippet if it is served.
   *
   * @throws BaseException NOT_FOUND if the snippet isn't served
   */
  public Snippet get(UUID snippetId) {
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          SnippetDAO snippet = session.find(SnippetDAO.class, snippetId);
          List<Snippet> rendered = snippet == null ? List.of() : render(session, List.of(snippet));
          if (rendered.isEmpty()) {
            throw notFound(snippetId.toString());
          }
          return rendered.get(0);
        },
        "Failed to get snippet",
        /* readOnly= */ true);
  }

  /**
   * Renders served snippets in the order of {@code rows}, omitting those whose linked tables have
   * been removed. The caller must hold a transaction on {@code session}.
   */
  public List<Snippet> render(Session session, List<SnippetDAO> rows) {
    if (rows.isEmpty()) {
      return List.of();
    }
    List<UUID> ids = rows.stream().map(SnippetDAO::getId).toList();
    Map<UUID, List<SnippetAssetLinkDAO>> links = SnippetRows.linksByIds(session, ids);
    Set<List<UUID>> served = servedKeys(session, ids);
    Map<UUID, List<UUID>> referenced = new HashMap<>();
    for (SnippetDAO row : rows) {
      referenced.put(
          row.getId(), referencedAssets(row, links.getOrDefault(row.getId(), List.of())));
    }
    Set<UUID> assetIds = new HashSet<>();
    referenced.values().forEach(assetIds::addAll);
    Map<UUID, String> names = assetResolver.fullNames(session, assetIds);
    Map<UUID, List<String>> domainsByAsset =
        repositories.getDomainRepository().domainsOf(session, linkedAssets(links));
    List<Snippet> rendered = new ArrayList<>();
    for (SnippetDAO row : rows) {
      boolean isServed = served.contains(List.of(row.getSourceId(), row.getId()));
      if (isServed && names.keySet().containsAll(referenced.get(row.getId()))) {
        List<SnippetAssetLinkDAO> own = links.getOrDefault(row.getId(), List.of());
        rendered.add(SnippetRows.toSnippet(row, own, names, domainNames(own, domainsByAsset)));
      }
    }
    return rendered;
  }

  /** The Unity Catalog tables named by the links. */
  private static Set<UUID> linkedAssets(Map<UUID, List<SnippetAssetLinkDAO>> links) {
    return links.values().stream()
        .flatMap(List::stream)
        .filter(SnippetRepository::isTableLink)
        .map(SnippetAssetLinkDAO::getAssetUuid)
        .filter(Objects::nonNull)
        .collect(Collectors.toSet());
  }

  /** Returns the linked tables' domains, sorted without duplicates. */
  private static List<String> domainNames(
      List<SnippetAssetLinkDAO> links, Map<UUID, List<String>> domainsByAsset) {
    return links.stream()
        .filter(SnippetRepository::isTableLink)
        .map(SnippetAssetLinkDAO::getAssetUuid)
        .filter(Objects::nonNull)
        .flatMap(assetId -> domainsByAsset.getOrDefault(assetId, List.of()).stream())
        .distinct()
        .sorted()
        .toList();
  }

  /**
   * Renders the served snippets among {@code snippetIds} in one batch, in the order of {@code
   * snippetIds}. An id that isn't served has no entry in the result.
   */
  public Map<UUID, Snippet> getAll(List<UUID> snippetIds) {
    if (snippetIds.isEmpty()) {
      return Map.of();
    }
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          Map<UUID, SnippetDAO> rows = new HashMap<>();
          session
              .createSelectionQuery("from SnippetDAO where id in :ids", SnippetDAO.class)
              .setParameter("ids", snippetIds)
              .getResultList()
              .forEach(row -> rows.put(row.getId(), row));
          List<SnippetDAO> ordered =
              snippetIds.stream().map(rows::get).filter(Objects::nonNull).toList();
          Map<String, Snippet> byName =
              render(session, ordered).stream()
                  .collect(Collectors.toMap(Snippet::getName, Function.identity()));
          Map<UUID, Snippet> result = new LinkedHashMap<>();
          for (UUID id : snippetIds) {
            Snippet snippet = byName.get(SnippetRows.name(id));
            if (snippet != null) {
              result.put(id, snippet);
            }
          }
          return result;
        },
        "Failed to get snippets",
        /* readOnly= */ true);
  }

  /**
   * Lists one page of served snippets the caller may read, newest first, in (create_time, id)
   * descending order. A value that names nothing gives an empty page. The page token is bound to
   * the caller and the filter.
   *
   * @throws BaseException INVALID_ARGUMENT for a malformed page token
   */
  public ListSnippetsResponse list(
      Map<String, String> filter,
      int pageSize,
      Optional<String> pageToken,
      KnowledgeReadFilter readFilter) {
    String scope =
        KnowledgePageToken.scope(
            String.valueOf(IdentityUtils.findPrincipalEmailAddress()),
            LIST_OPERATION,
            canonicalFilter(filter));
    Optional<Position> start = pageToken.map(token -> Position.parse(token, scope));
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> listPage(session, filter, pageSize, start, scope, readFilter),
        "Failed to list snippets",
        /* readOnly= */ true);
  }

  private ListSnippetsResponse listPage(
      Session session,
      Map<String, String> filter,
      int pageSize,
      Optional<Position> start,
      String scope,
      KnowledgeReadFilter readFilter) {
    Optional<Criteria> criteria =
        Criteria.of(session, assetResolver, repositories.getDomainRepository(), filter);
    if (criteria.isEmpty()) {
      return new ListSnippetsResponse().snippets(List.of());
    }
    // Scan in keyset order until one visible snippet beyond the page is found or the rows run out.
    // A row that links a dropped asset is skipped here, so a page can be short; the next token is
    // the last returned row.
    List<Listed> visible = new ArrayList<>();
    Optional<Position> cursor = start;
    boolean hasRows = true;
    while (hasRows && visible.size() <= pageSize) {
      List<SnippetDAO> rows = fetch(session, criteria.get(), cursor, pageSize + 1);
      hasRows = rows.size() == pageSize + 1;
      Set<UUID> readable =
          readFilter.readableSnippetIds(session, rows.stream().map(SnippetDAO::getId).toList());
      List<SnippetDAO> readableRows =
          rows.stream().filter(row -> readable.contains(row.getId())).toList();
      Map<String, SnippetDAO> byName =
          readableRows.stream()
              .collect(Collectors.toMap(row -> SnippetRows.name(row.getId()), row -> row));
      for (Snippet snippet : render(session, readableRows)) {
        visible.add(new Listed(snippet, Position.of(byName.get(snippet.getName()))));
      }
      if (!rows.isEmpty()) {
        cursor = Optional.of(Position.of(rows.get(rows.size() - 1)));
      }
    }
    boolean hasNext = visible.size() > pageSize;
    List<Snippet> page = visible.stream().limit(pageSize).map(Listed::snippet).toList();
    String nextPageToken = hasNext ? visible.get(pageSize - 1).position().encode(scope) : null;
    return new ListSnippetsResponse().snippets(page).nextPageToken(nextPageToken);
  }

  /** Fetches up to {@code limit} rows after {@code cursor}, newest first. */
  private static List<SnippetDAO> fetch(
      Session session, Criteria criteria, Optional<Position> cursor, int limit) {
    StringBuilder hql = new StringBuilder("from SnippetDAO s");
    List<String> predicates = new ArrayList<>();
    // A replaced snippet has no sync key from its own source, so it is never listed.
    predicates.add(
        "exists (select k.recordId from SyncKeyDAO k where k.sourceId = s.sourceId"
            + " and k.recordId = s.id)");
    predicates.addAll(criteria.predicates());
    cursor.ifPresent(
        position ->
            predicates.add("(s.createTime < :time or (s.createTime = :time and s.id < :id))"));
    if (!predicates.isEmpty()) {
      hql.append(" where ").append(String.join(" and ", predicates));
    }
    hql.append(" order by s.createTime desc, s.id desc");
    var query = session.createSelectionQuery(hql.toString(), SnippetDAO.class);
    criteria.params().forEach(query::setParameter);
    cursor.ifPresent(
        position ->
            query.setParameter("time", position.createTime()).setParameter("id", position.id()));
    return query.setMaxResults(limit).getResultList();
  }

  /** The (source, snippet) pairs that a sync key still points at, for the given snippets. */
  private static Set<List<UUID>> servedKeys(Session session, List<UUID> ids) {
    return session
        .createSelectionQuery(
            "select k.sourceId, k.recordId from SyncKeyDAO k where k.recordId in :ids",
            Object[].class)
        .setParameter("ids", ids)
        .getResultList()
        .stream()
        .map(row -> List.of((UUID) row[0], (UUID) row[1]))
        .collect(Collectors.toSet());
  }

  /** The table ids named by a snippet's links. */
  private static List<UUID> referencedAssets(SnippetDAO row, List<SnippetAssetLinkDAO> links) {
    List<UUID> ids = new ArrayList<>();
    links.stream()
        .filter(SnippetRepository::isTableLink)
        .map(SnippetAssetLinkDAO::getAssetUuid)
        .filter(Objects::nonNull)
        .forEach(ids::add);
    return ids;
  }

  private static boolean isTableLink(SnippetAssetLinkDAO link) {
    return SnippetAssetType.UC_TABLE.getValue().equals(link.getAssetType());
  }

  private static String canonicalFilter(Map<String, String> filter) {
    try {
      return SnippetRows.MAPPER.writeValueAsString(new TreeMap<>(filter));
    } catch (JsonProcessingException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The filter's predicates and parameters, resolved against the current asset names. */
  private record Criteria(List<String> predicates, Map<String, Object> params) {
    private static final String LINK = "exists (select l.id from SnippetAssetLinkDAO l where";

    /** Returns the criteria, or empty when a table names no asset, so the page is empty. */
    static Optional<Criteria> of(
        Session session,
        AssetResolver resolver,
        DomainRepository domains,
        Map<String, String> filter) {
      List<String> predicates = new ArrayList<>();
      Map<String, Object> params = new HashMap<>();
      for (Map.Entry<String, String> clause : new TreeMap<>(filter).entrySet()) {
        String value = clause.getValue();
        switch (clause.getKey()) {
          case "domain" -> {
            Optional<String> tagKey =
                DomainRepository.domainIdOrEmpty(value).flatMap(id -> domains.tagKey(session, id));
            if (tagKey.isEmpty()) {
              return Optional.empty();
            }
            predicates.add(SnippetFilterQuery.linksCarryingTag());
            params.put(TagRepository.TAG_KEY_PARAM, tagKey.get());
          }
          case "source" -> {
            Optional<UUID> sourceId = SnippetFilterQuery.sourceIdOrEmpty(value);
            if (sourceId.isEmpty()) {
              return Optional.empty();
            }
            predicates.add("s.sourceId = :sourceId");
            params.put("sourceId", sourceId.get());
          }
          case "table" -> {
            Optional<UUID> id = assetId(session, resolver, SnippetAssetType.UC_TABLE, value);
            if (id.isEmpty()) {
              return Optional.empty();
            }
            predicates.add(
                LINK
                    + " l.snippetId = s.id and l.assetType = :tableType and l.assetUuid ="
                    + " :tableId)");
            params.put("tableType", SnippetAssetType.UC_TABLE.getValue());
            params.put("tableId", id.get());
          }
          default ->
              throw new IllegalArgumentException("Unexpected filter field: " + clause.getKey());
        }
      }
      return Optional.of(new Criteria(predicates, params));
    }

    /** The id of the named asset of {@code type}, or empty when it names no asset. */
    private static Optional<UUID> assetId(
        Session session, AssetResolver resolver, SnippetAssetType type, String name) {
      SnippetAssetLink link = new SnippetAssetLink().assetType(type).assetId(name);
      return Optional.ofNullable(resolver.resolve(session, List.of(link)).get(name))
          .map(AssetResolver.ResolvedAsset::id);
    }
  }

  /** A page position: the create time and id of the last row a page returned. */
  private record Position(Date createTime, UUID id) {
    static Position of(SnippetDAO snippet) {
      return new Position(snippet.getCreateTime(), snippet.getId());
    }

    String encode(String scope) {
      return KnowledgePageToken.encode(
          scope, List.of(KnowledgeTimes.format(createTime), id.toString()));
    }

    static Position parse(String token, String scope) {
      List<String> parts = KnowledgePageToken.decode(token, scope);
      if (parts.size() != 2) {
        throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page token");
      }
      try {
        return new Position(KnowledgeTimes.parse(parts.get(0)), UUID.fromString(parts.get(1)));
      } catch (IllegalArgumentException e) {
        throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page token", e);
      }
    }
  }

  /** A snippet on a page, with the position of its row. */
  private record Listed(Snippet snippet, Position position) {}
}
