package io.unitycatalog.server.persist.knowledge;

import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.model.Page;
import io.unitycatalog.server.model.PageAssetLink;
import io.unitycatalog.server.model.SnippetAssetLink;
import io.unitycatalog.server.model.SnippetAssetType;
import io.unitycatalog.server.persist.DomainRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.DomainDAO;
import io.unitycatalog.server.persist.dao.PageAssetLinkDAO;
import io.unitycatalog.server.persist.dao.PageDAO;
import io.unitycatalog.server.persist.knowledge.AssetResolver.ResolvedAsset;
import io.unitycatalog.server.persist.utils.TransactionManager;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.hibernate.Session;
import org.hibernate.SessionFactory;

/**
 * Reads one page of a knowledge export: domains and published or draft pages, in (kind, id) order,
 * with each page's asset links. Each export page is read in one read-only transaction and uses the
 * same renderers as the corresponding get calls.
 *
 * <p>The page holds at most {@code size} records. A page's asset link lines do not count. A record
 * the {@link ReadRule} refuses is left out before it is counted.
 */
public class KnowledgeExportRepository {
  private static final String FAILURE = "Failed to export knowledge";

  /** The kinds of export records, in export order. {@code ASSET_LINK} names only the read rule. */
  public enum Kind {
    DOMAIN,
    PAGE,
    ASSET_LINK
  }

  /**
   * Returns the ids of the records of a batch that the caller may read, inside the export's
   * transaction. The export asks once per batch of one kind; this is where the read rules apply.
   */
  @FunctionalInterface
  public interface ReadRule {
    Set<UUID> readable(Session session, Kind kind, Collection<UUID> ids);
  }

  /** A line's key and object, rendered by the caller. */
  public record Line(String key, Object value) {}

  /** The record a page resumes after: its kind and id. */
  public record Position(Kind kind, UUID id) {}

  /** Identifies a linked asset by type and current full name. */
  public record AssetKey(String type, String name) {}

  /** A page's lines, continuation position, and snapshot data for Turtle. */
  public record ExportPage(
      List<Line> lines, Optional<Position> next, Map<AssetKey, ResolvedAsset> assets) {}

  private static final List<Kind> RECORD_KINDS = List.of(Kind.DOMAIN, Kind.PAGE);

  private final Repositories repositories;
  private final SessionFactory sessionFactory;

  public KnowledgeExportRepository(Repositories repositories, SessionFactory sessionFactory) {
    this.repositories = repositories;
    this.sessionFactory = sessionFactory;
  }

  /**
   * Reads one page of the export after {@code start}.
   *
   * @param filter the parsed domain and page_type filter; an unknown domain matches no records
   * @param size the most records the page holds
   * @param start the record the previous page ended with, or empty for the first page
   * @param readable the read rule applied before records count toward the page
   * @param readFilter the typed-page read filter for page records
   * @param includeAssets whether to resolve visible asset identities in a per-page snapshot
   */
  public ExportPage page(
      Map<String, String> filter,
      int size,
      Optional<Position> start,
      ReadRule readable,
      KnowledgeReadFilter readFilter,
      boolean includeAssets) {
    // Turtle renders asset names and resolves their IDs in separate queries. One snapshot keeps
    // a concurrent rename or replacement from changing which asset an exported name refers to.
    Optional<Integer> isolation =
        includeAssets
            ? Optional.of(TransactionManager.snapshotIsolation(sessionFactory))
            : Optional.empty();
    return TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> page(session, filter, size, start, readable, readFilter, includeAssets),
        FAILURE,
        /* readOnly= */ true,
        isolation);
  }

  private ExportPage page(
      Session session,
      Map<String, String> filter,
      int size,
      Optional<Position> start,
      ReadRule readable,
      KnowledgeReadFilter readFilter,
      boolean includeAssets) {
    Scope scope = Scope.of(session, filter, readable);
    List<Rendered> records = new ArrayList<>();
    for (Kind kind : kindsOf(filter)) {
      if (start.isPresent() && kind.compareTo(start.get().kind()) < 0) continue;
      UUID after = start.filter(p -> p.kind() == kind).map(Position::id).orElse(null);
      scan(session, kind, scope, after, size, readable, readFilter, records);
      if (records.size() > size) break;
    }
    boolean more = records.size() > size;
    List<Rendered> kept = more ? records.subList(0, size) : records;
    Optional<Position> next = Optional.empty();
    if (more) {
      Rendered last = kept.get(size - 1);
      next = Optional.of(new Position(last.kind(), last.id()));
    }
    List<Line> lines = lines(session, kept, readable);
    return new ExportPage(lines, next, includeAssets ? assets(session, lines) : Map.of());
  }

  /**
   * Resolve visible catalog links in the export snapshot. Page targets were checked by page-link
   * rendering; external URLs are already direct IRIs and need no catalog lookup.
   */
  private Map<AssetKey, ResolvedAsset> assets(Session session, List<Line> lines) {
    List<SnippetAssetLink> references = new ArrayList<>();
    for (Line line : lines) {
      if (line.value() instanceof Page page && page.getDataMapping() != null) {
        var mapping = page.getDataMapping();
        references.add(
            new SnippetAssetLink()
                .assetType(SnippetAssetType.fromValue(mapping.getAssetType().getValue()))
                .assetId(mapping.getAssetId()));
      } else if (line.value() instanceof PageAssetLink link
          && link.getAssetType() != null
          && "ASSET_TYPE_UC_TABLE".equals(link.getAssetType().getValue())) {
        references.add(
            new SnippetAssetLink()
                .assetType(SnippetAssetType.fromValue(link.getAssetType().getValue()))
                .assetId(link.getAssetId()));
      }
    }
    Map<AssetKey, ResolvedAsset> result = new HashMap<>();
    AssetResolver resolver = new AssetResolver();
    for (SnippetAssetType type : List.of(SnippetAssetType.UC_TABLE)) {
      List<SnippetAssetLink> sameType =
          references.stream().filter(link -> type.equals(link.getAssetType())).toList();
      resolver
          .resolve(session, sameType)
          .forEach((name, asset) -> result.put(new AssetKey(type.getValue(), name), asset));
    }
    return result;
  }

  /** The record kinds the filter keeps. */
  private static List<Kind> kindsOf(Map<String, String> filter) {
    return filter.containsKey("page_type") ? List.of(Kind.PAGE) : RECORD_KINDS;
  }

  /** Appends the kind's records after {@code after} to {@code out}, until out holds size + 1. */
  private void scan(
      Session session,
      Kind kind,
      Scope scope,
      UUID after,
      int size,
      ReadRule readable,
      KnowledgeReadFilter readFilter,
      List<Rendered> out) {
    UUID cursor = after;
    while (out.size() <= size) {
      int want = size + 1 - out.size();
      Batch batch = batch(session, kind, scope, cursor, want, readable, readFilter);
      out.addAll(batch.visible());
      if (batch.fetched() == 0) return;
      cursor = batch.last();
      if (batch.fetched() < want) return;
    }
  }

  /**
   * Fetches up to {@code limit} rows of a kind after {@code after}, and renders the readable ones.
   */
  private Batch batch(
      Session session,
      Kind kind,
      Scope scope,
      UUID after,
      int limit,
      ReadRule readable,
      KnowledgeReadFilter readFilter) {
    return switch (kind) {
      case DOMAIN -> domains(session, scope, after, limit, readable);
      case PAGE -> pages(session, scope, after, limit, readable, readFilter);
      case ASSET_LINK -> throw new IllegalArgumentException("Asset links are read with their page");
    };
  }

  private Batch domains(Session session, Scope scope, UUID after, int limit, ReadRule readable) {
    if (scope.unknownDomain()) return Batch.EMPTY;
    List<String> predicates = new ArrayList<>();
    Map<String, Object> params = new HashMap<>();
    scope
        .domain()
        .ifPresent(
            id -> {
              predicates.add("d.id = :domain");
              params.put("domain", id);
            });
    List<DomainDAO> rows =
        fetch(session, DomainDAO.class, "DomainDAO d", predicates, params, after, limit);
    List<DomainDAO> visible = readableRows(session, Kind.DOMAIN, rows, DomainDAO::getId, readable);
    List<Rendered> rendered =
        visible.stream()
            .map(dao -> new Rendered(Kind.DOMAIN, dao.getId(), DomainRepository.toModel(dao)))
            .toList();
    return new Batch(rows.size(), lastId(rows, DomainDAO::getId), rendered);
  }

  private Batch pages(
      Session session,
      Scope scope,
      UUID after,
      int limit,
      ReadRule readable,
      KnowledgeReadFilter readFilter) {
    if (scope.unknownDomain()) return Batch.EMPTY;
    PageFilterQuery.Restriction restriction =
        PageFilterQuery.of(session, scope.pageFilter(), /* includeDrafts= */ true);
    List<PageDAO> rows =
        fetch(
            session,
            PageDAO.class,
            "PageDAO p",
            List.of("(" + restriction.where() + ")"),
            restriction.params(),
            after,
            limit);
    List<PageDAO> visible = readableRows(session, Kind.PAGE, rows, PageDAO::getId, readable);
    List<Page> pages = repositories.getPageRepository().renderAll(session, visible, readFilter);
    return new Batch(
        rows.size(),
        lastId(rows, PageDAO::getId),
        aligned(Kind.PAGE, visible, PageDAO::getId, pages));
  }

  /** The rows, in order, a ReadRule-checked batch allows. */
  private static <T> List<T> readableRows(
      Session session, Kind kind, List<T> rows, Function<T, UUID> id, ReadRule readable) {
    if (rows.isEmpty()) return rows;
    Set<UUID> allowed = readable.readable(session, kind, rows.stream().map(id).toList());
    return rows.stream().filter(row -> allowed.contains(id.apply(row))).toList();
  }

  /** Pairs rendered values with the rows they came from; the two lists are in the same order. */
  private static <T, V> List<Rendered> aligned(
      Kind kind, List<T> rows, Function<T, UUID> id, List<V> values) {
    List<Rendered> rendered = new ArrayList<>();
    for (int i = 0; i < rows.size(); i++) {
      rendered.add(new Rendered(kind, id.apply(rows.get(i)), values.get(i)));
    }
    return rendered;
  }

  private static <T> UUID lastId(List<T> rows, Function<T, UUID> id) {
    return rows.isEmpty() ? null : id.apply(rows.get(rows.size() - 1));
  }

  /**
   * Fetches up to {@code limit} rows in id order after {@code after}, under the predicates. Each
   * predicate is a condition over the alias, which the entity names in {@code entity}.
   */
  private static <T> List<T> fetch(
      Session session,
      Class<T> type,
      String entity,
      List<String> predicates,
      Map<String, Object> params,
      UUID after,
      int limit) {
    List<String> all = new ArrayList<>(predicates);
    String alias = entity.substring(entity.lastIndexOf(' ') + 1);
    if (after != null) all.add(alias + ".id > :after");
    String where = all.isEmpty() ? "" : " where " + String.join(" and ", all);
    var query =
        session.createSelectionQuery("from " + entity + where + " order by " + alias + ".id", type);
    params.forEach(query::setParameter);
    if (after != null) query.setParameter("after", after);
    return query.setMaxResults(limit).getResultList();
  }

  /** The lines of the kept records, with each kept page's readable asset links after it. */
  private List<Line> lines(Session session, List<Rendered> kept, ReadRule readable) {
    List<UUID> pageIds =
        kept.stream().filter(r -> r.kind() == Kind.PAGE).map(Rendered::id).toList();
    Map<UUID, List<Line>> links = links(session, pageIds, readable);
    List<Line> lines = new ArrayList<>();
    for (Rendered record : kept) {
      lines.add(new Line(keyOf(record.kind()), record.value()));
      if (record.kind() == Kind.PAGE) {
        lines.addAll(links.getOrDefault(record.id(), List.of()));
      }
    }
    return lines;
  }

  /** The readable asset links of the pages, one query, grouped by page, in link order. */
  private Map<UUID, List<Line>> links(Session session, List<UUID> pageIds, ReadRule readable) {
    Map<UUID, List<Line>> byPage = new HashMap<>();
    if (pageIds.isEmpty()) return byPage;
    List<PageAssetLinkDAO> rows =
        session
            .createSelectionQuery(
                "from PageAssetLinkDAO where pageId in :pageIds order by createTime, id",
                PageAssetLinkDAO.class)
            .setParameter("pageIds", pageIds)
            .getResultList();
    List<PageAssetLinkDAO> visible =
        readableRows(session, Kind.ASSET_LINK, rows, PageAssetLinkDAO::getId, readable);
    for (PageRepository.PageLink link :
        repositories.getPageRepository().renderPageLinks(session, visible)) {
      byPage
          .computeIfAbsent(link.pageId(), id -> new ArrayList<>())
          .add(new Line("asset_link", link.link()));
    }
    return byPage;
  }

  private static String keyOf(Kind kind) {
    return switch (kind) {
      case DOMAIN -> "domain";
      case PAGE -> "page";
      case ASSET_LINK -> "asset_link";
    };
  }

  /** A rendered record: its kind, its id, and its object. */
  private record Rendered(Kind kind, UUID id, Object value) {}

  /**
   * One batch: how many rows were fetched, the last fetched id, and the readable rendered records.
   */
  private record Batch(int fetched, UUID last, List<Rendered> visible) {
    static final Batch EMPTY = new Batch(0, null, List.of());
  }

  /** Domain restriction resolved once under the caller's read rules. */
  private record Scope(Map<String, String> filter, Optional<UUID> domain, boolean unknownDomain) {
    static Scope of(Session session, Map<String, String> filter, ReadRule readable) {
      String name = filter.get("domain");
      Optional<UUID> domain =
          name == null
              ? Optional.empty()
              : DomainRepository.domainIdOrEmpty(name)
                  .flatMap(d -> DomainRepository.readableUuidOf(session, d));
      return new Scope(filter, domain, name != null && domain.isEmpty());
    }

    Map<String, String> pageFilter() {
      Map<String, String> result = new HashMap<>();
      for (String field : List.of("domain", "page_type")) {
        if (filter.containsKey(field)) result.put(field, filter.get(field));
      }
      return result;
    }
  }
}
