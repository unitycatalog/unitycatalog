package io.unitycatalog.server.persist.knowledge;

import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.model.SnippetAssetLink;
import io.unitycatalog.server.model.SnippetAssetType;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.KnowledgeTermDAO;
import io.unitycatalog.server.persist.utils.TransactionManager;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.hibernate.SessionFactory;
import org.hibernate.query.SelectionQuery;

/** Reads served search candidates, postings and current asset names in batches. */
public class KnowledgeSearchRepository {
  // Read at call time: Repositories builds this before its domain repository exists.
  private final Repositories repositories;
  private final SessionFactory sessionFactory;
  private final AssetResolver assetResolver = new AssetResolver();

  public KnowledgeSearchRepository(Repositories repositories, SessionFactory sessionFactory) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
  }

  /** Returns at most limit matching records, in stable ID order. */
  public List<UUID> matching(List<String> terms, Map<String, String> filter, int limit) {
    return read(
        session -> {
          List<UUID> ids = new ArrayList<>();
          String type = filter.get("record_type");
          if (!"PAGE".equals(type) && !filter.containsKey("page_type")) {
            Map<String, String> snippetFilter = new HashMap<>(filter);
            snippetFilter.remove("record_type");
            var restriction =
                SnippetFilterQuery.of(session, repositories.getDomainRepository(), snippetFilter);
            var query =
                session.createSelectionQuery(
                    "select kt.recordId from KnowledgeTermDAO kt where kt.recordType = 'SNIPPET'"
                        + " and kt.term in :terms and kt.recordId in (select s.id from SnippetDAO s"
                        + " where "
                        + restriction.where()
                        + ") group by kt.recordId having count(distinct kt.term) = :count order by"
                        + " kt.recordId",
                    UUID.class);
            query.setParameter("terms", terms).setParameter("count", (long) terms.size());
            bind(query, restriction.params());
            ids.addAll(query.setMaxResults(limit).getResultList());
          }
          if (!"SNIPPET".equals(type)) {
            var restriction = PageFilterQuery.of(session, filter);
            var query =
                session.createSelectionQuery(
                    "select kt.recordId from KnowledgeTermDAO kt where kt.recordType = 'PAGE' and"
                        + " kt.term in :terms and kt.recordId in (select p.id from PageDAO p where "
                        + restriction.where()
                        + ") group by kt.recordId having count(distinct kt.term) = :count order by"
                        + " kt.recordId",
                    UUID.class);
            query.setParameter("terms", terms).setParameter("count", (long) terms.size());
            bind(query, restriction.params());
            ids.addAll(query.setMaxResults(limit).getResultList());
          }
          return ids.stream().sorted(Comparator.comparing(UUID::toString)).limit(limit).toList();
        },
        "Failed to search knowledge");
  }

  public record SearchMetadata(Date createTime, String title) {}

  /** Returns creation times and titles for candidate records in two bounded queries. */
  public Map<UUID, SearchMetadata> searchMetadata(Collection<UUID> ids) {
    if (ids.isEmpty()) return Map.of();
    return read(
        session -> {
          Map<UUID, SearchMetadata> result = new HashMap<>();
          for (String entity : List.of("SnippetDAO", "PageDAO")) {
            String title = "displayName";
            session
                .createSelectionQuery(
                    "select s.id, s.createTime, s."
                        + title
                        + " from "
                        + entity
                        + " s where s.id"
                        + " in :ids",
                    Object[].class)
                .setParameter("ids", ids)
                .getResultList()
                .forEach(
                    row ->
                        result.put(
                            (UUID) row[0], new SearchMetadata((Date) row[1], (String) row[2])));
          }
          return result;
        },
        "Failed to search knowledge");
  }

  /** Returns matching term postings for the candidate record IDs. */
  public List<KnowledgeTermDAO> postings(Collection<UUID> ids, Collection<String> terms) {
    if (ids.isEmpty()) return List.of();
    return read(
        session ->
            session
                .createSelectionQuery(
                    "from KnowledgeTermDAO kt where kt.recordId in :ids and kt.term in :terms",
                    KnowledgeTermDAO.class)
                .setParameter("ids", ids)
                .setParameter("terms", terms)
                .getResultList(),
        "Failed to search knowledge");
  }

  /** Finds candidates whose linked UC asset's current full name appears in the query. */
  public Set<UUID> exactAssetNameMatches(Collection<UUID> ids, String lowerQuery) {
    if (ids.isEmpty()) return Set.of();
    return read(
        session -> {
          List<Object[]> links = new ArrayList<>();
          links.addAll(
              session
                  .createSelectionQuery(
                      "select l.snippetId, l.assetUuid from SnippetAssetLinkDAO l"
                          + " where l.snippetId in :ids and l.assetUuid is not null"
                          + " and l.assetType = 'ASSET_TYPE_UC_TABLE'",
                      Object[].class)
                  .setParameter("ids", ids)
                  .getResultList());
          links.addAll(
              session
                  .createSelectionQuery(
                      "select l.pageId, l.assetUuid from PageAssetLinkDAO l where l.pageId in :ids"
                          + " and l.assetUuid is not null and l.assetType = 'ASSET_TYPE_UC_TABLE'",
                      Object[].class)
                  .setParameter("ids", ids)
                  .getResultList());
          links.addAll(
              session
                  .createSelectionQuery(
                      "select p.id, p.mappingUuid from PageDAO p where p.id in :ids and"
                          + " p.pageType = 'PROPERTY' and p.mappingUuid is not null"
                          + " and p.mappingType = 'ASSET_TYPE_UC_TABLE'",
                      Object[].class)
                  .setParameter("ids", ids)
                  .getResultList());
          Set<UUID> assetIds = new HashSet<>();
          links.forEach(row -> assetIds.add((UUID) row[1]));
          Map<UUID, String> names = assetResolver.fullNames(session, assetIds);
          Set<UUID> matches = new HashSet<>();
          for (Object[] row : links) {
            String name = names.get((UUID) row[1]);
            if (name != null && lowerQuery.contains(name.toLowerCase(Locale.ROOT))) {
              matches.add((UUID) row[0]);
            }
          }
          return matches;
        },
        "Failed to search knowledge");
  }

  public record PageAssetVisibility(
      List<String> tables, List<String> assetNames, Set<String> assetTerms) {}

  private record PageAssetRef(
      UUID pageId, String assetType, UUID assetId, boolean mapping, String column) {}

  private static final class VisibilityBuilder {
    private final Set<String> tables = new java.util.LinkedHashSet<>();
    private final Set<String> assetNames = new java.util.LinkedHashSet<>();
    private final Set<String> assetTerms = new java.util.LinkedHashSet<>();
    private boolean hasUnreadableAsset;

    private PageAssetVisibility build() {
      return new PageAssetVisibility(
          List.copyOf(tables), List.copyOf(assetNames), Set.copyOf(assetTerms));
    }
  }

  /** Returns readable asset names for pages with at least one unreadable grounded asset. */
  public Map<UUID, PageAssetVisibility> partlyReadablePages(
      Collection<UUID> ids, KnowledgeReadFilter readFilter) {
    if (ids.isEmpty()) return Map.of();
    return read(
        session -> {
          List<PageAssetRef> refs = new ArrayList<>();
          session
              .createSelectionQuery(
                  "select l.pageId, l.assetType, l.assetUuid, false, '' from PageAssetLinkDAO l"
                      + " where l.pageId in :ids and l.assetUuid is not null"
                      + " and l.assetType = 'ASSET_TYPE_UC_TABLE' union all select p.id,"
                      + " p.mappingType, p.mappingUuid, true, p.pageColumn from PageDAO p where"
                      + " p.id in :ids and p.pageType = 'PROPERTY' and p.mappingUuid is not null"
                      + " and p.mappingType = 'ASSET_TYPE_UC_TABLE'",
                  Object[].class)
              .setParameter("ids", ids)
              .getResultList()
              .forEach(
                  row ->
                      refs.add(
                          new PageAssetRef(
                              (UUID) row[0],
                              (String) row[1],
                              (UUID) row[2],
                              (Boolean) row[3],
                              (String) row[4])));
          List<SnippetAssetLink> tableRefs =
              refs.stream()
                  .filter(ref -> "ASSET_TYPE_UC_TABLE".equals(ref.assetType()))
                  .map(
                      ref ->
                          new SnippetAssetLink()
                              .assetType(SnippetAssetType.UC_TABLE)
                              .assetId(ref.assetId().toString()))
                  .distinct()
                  .toList();
          Map<UUID, AssetResolver.ResolvedAsset> tables =
              resolvedById(assetResolver.resolve(session, tableRefs));
          Set<UUID> readableTables = readFilter.readableAssets(session, tables.values());
          Map<UUID, VisibilityBuilder> visibility = new HashMap<>();
          for (PageAssetRef ref : refs) {
            VisibilityBuilder page =
                visibility.computeIfAbsent(ref.pageId(), id -> new VisibilityBuilder());
            var asset = tables.get(ref.assetId());
            // A deleted asset resolves to nothing: skip it, as the base search does, so stale
            // postings and scores stay put; only an unreadable existing asset limits the page.
            if (asset == null) continue;
            if (!readableTables.contains(ref.assetId())) {
              page.hasUnreadableAsset = true;
              continue;
            }
            page.tables.add(asset.fullName());
            page.assetNames.add(asset.fullName());
            page.assetTerms.add(asset.fullName());
            if (ref.mapping() && ref.column() != null) page.assetTerms.add(ref.column());
          }
          Map<UUID, PageAssetVisibility> result = new HashMap<>();
          visibility.forEach(
              (pageId, builder) -> {
                if (builder.hasUnreadableAsset) result.put(pageId, builder.build());
              });
          return result;
        },
        "Failed to search knowledge");
  }

  private static Map<UUID, AssetResolver.ResolvedAsset> resolvedById(
      Map<String, AssetResolver.ResolvedAsset> resolved) {
    Map<UUID, AssetResolver.ResolvedAsset> result = new HashMap<>();
    resolved.values().forEach(asset -> result.put(asset.id(), asset));
    return result;
  }

  private <T> T read(TransactionManager.DatabaseOperation<T> work, String message) {
    return TransactionManager.executeWithTransaction(sessionFactory, work, message, true);
  }

  private static void bind(SelectionQuery<?> query, Map<String, Object> params) {
    params.forEach(query::setParameter);
  }
}
