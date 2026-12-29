package io.unitycatalog.server.mcp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.SerializableString;
import com.fasterxml.jackson.core.io.CharacterEscapes;
import com.fasterxml.jackson.core.io.SerializedString;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter.Securable;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.Domain;
import io.unitycatalog.server.model.Page;
import io.unitycatalog.server.model.PageAssetLink;
import io.unitycatalog.server.model.PageAssetType;
import io.unitycatalog.server.model.PageState;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.Snippet;
import io.unitycatalog.server.model.SnippetAssetLink;
import io.unitycatalog.server.model.SnippetAssetType;
import io.unitycatalog.server.persist.DomainRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.PageDAO;
import io.unitycatalog.server.persist.knowledge.AssetResolver;
import io.unitycatalog.server.persist.knowledge.PageFilterQuery;
import io.unitycatalog.server.persist.knowledge.PageRepository;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.persist.utils.TransactionManager.DatabaseOperation;
import io.unitycatalog.server.service.AuthorizedService;
import io.unitycatalog.server.service.knowledge.KeywordRanker;
import io.unitycatalog.server.service.knowledge.KnowledgeTokenizer;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.hibernate.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Adapts ontology tools to the catalog repositories and their read rules. */
public final class ServerKnowledgeAccess extends AuthorizedService implements KnowledgeAccess {
  private static final Logger FEEDBACK =
      LoggerFactory.getLogger("io.unitycatalog.server.mcp.feedback");
  private static final ObjectMapper FEEDBACK_MAPPER = feedbackMapper();

  private static ObjectMapper feedbackMapper() {
    var mapper =
        JsonRpc.MAPPER.copy().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    mapper
        .getFactory()
        .setCharacterEscapes(
            new CharacterEscapes() {
              private final int[] ascii = CharacterEscapes.standardAsciiEscapesForJSON();

              @Override
              public int[] getEscapeCodesForAscii() {
                return ascii;
              }

              @Override
              public SerializableString getEscapeSequence(int ch) {
                return switch (ch) {
                  case 0x2028 -> new SerializedString("\\u2028");
                  case 0x2029 -> new SerializedString("\\u2029");
                  default -> null;
                };
              }
            });
    return mapper;
  }

  private final Repositories repositories;
  private final KnowledgeReadFilter readFilter;
  private final int candidateCap;

  ServerKnowledgeAccess(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      KnowledgeReadFilter readFilter,
      ServerProperties properties) {
    super(authorizer, repositories, properties);
    this.repositories = repositories;
    this.readFilter = readFilter;
    this.candidateCap = properties.getKnowledgeSearchCandidateCap();
  }

  /** Builds a service using the shared caller read filter. */
  public static OntologyMcpService createService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties properties,
      KnowledgeReadFilter readFilter) {
    return new OntologyMcpService(
        new ServerKnowledgeAccess(authorizer, repositories, readFilter, properties));
  }

  @Override
  public Failure classifyFailure(RuntimeException error) {
    if (error instanceof BaseException e) {
      return switch (e.getErrorCode()) {
        case NOT_FOUND, CATALOG_NOT_FOUND, SCHEMA_NOT_FOUND, TABLE_NOT_FOUND, PERMISSION_DENIED ->
            new Failure(FailureKind.NOT_FOUND, null);
        case INVALID_ARGUMENT, ALREADY_EXISTS, FAILED_PRECONDITION ->
            new Failure(FailureKind.CLIENT, e.getMessage());
        default -> new Failure(FailureKind.INTERNAL, null);
      };
    }
    return new Failure(FailureKind.INTERNAL, null);
  }

  @Override
  public void recordCallerRole() {
    // Resolve curator domains before any page transaction takes its locks, as PageService does.
    if (isMetastoreAdmin()) return;
    Set<UUID> curated = new HashSet<>();
    for (UUID domain : repositories.getPageRepository().domainIdsForAuthorization()) {
      if (canManageDomainPages(domain)) curated.add(domain);
    }
    PageFilterQuery.setCuratorDomains(curated);
  }

  @Override
  public DomainPage listDomains(String token, int size) {
    var page = repositories.getDomainRepository().list(size, Optional.ofNullable(token));
    List<DomainSummary> domains =
        page.getDomains() == null
            ? List.of()
            : page.getDomains().stream().map(ServerKnowledgeAccess::domain).toList();
    return new DomainPage(domains, page.getNextPageToken());
  }

  private static DomainSummary domain(Domain value) {
    return new DomainSummary(
        value.getName(), value.getTagKey(), value.getSubtitle(), value.getDescription());
  }

  @Override
  public CreateResult createPage(CreatePage input) {
    String domainName =
        input.domain().startsWith("domains/") ? input.domain() : "domains/" + input.domain();
    String domainId = DomainRepository.domainIdOf(domainName);
    if (repositories.getDomainRepository().get(domainId).isEmpty()) throw notFound();
    Page page =
        new Page()
            .displayName(input.title())
            .domain(domainName)
            .body(input.content())
            .state(PageState.DRAFT)
            .description(input.description())
            .synonyms(input.synonyms());
    Optional<UUID> requestId = Optional.ofNullable(input.requestId()).map(UUID::fromString);
    String caller = IdentityUtils.findPrincipalEmailAddress();
    PageRepository.PageGate gate =
        (ignored, owner, state) -> {
          if (!"DRAFT".equals(state) || !Objects.equals(owner, caller)) throw notOwnDraft();
        };
    Page created =
        repositories.getPageRepository().create(page, requestId, caller, readFilter, gate);
    // The requested page is checked on create, not the stored page on request-ID replay.
    List<String> owners = created.getOwnerIds();
    boolean ownsDraft =
        caller == null
            ? owners == null || owners.isEmpty()
            : owners != null && owners.size() == 1 && caller.equals(owners.get(0));
    if (created.getState() != PageState.DRAFT || !ownsDraft) throw notOwnDraft();
    UUID pageId = pageId(created.getName());
    List<LinkError> errors = new ArrayList<>();
    int index = 0;
    for (CreateLink link : input.linkedAssets()) {
      String assetId = link.assetId();
      try {
        PageAssetType type =
            switch (link.assetType()) {
              case "table" -> PageAssetType.UC_TABLE;
              case "url" -> PageAssetType.EXTERNAL_URL;
              case "page" -> PageAssetType.ACCOUNT_PAGE;
              default -> throw new IllegalArgumentException("Invalid asset type");
            };
        if (type == PageAssetType.UC_TABLE) assetId = readableTableName(assetId);
        if (type == PageAssetType.ACCOUNT_PAGE) {
          repositories.getPageRepository().get(pageId(assetId), readFilter);
        }
        repositories
            .getPageRepository()
            .createLink(
                pageId,
                link.category(),
                new PageAssetLink()
                    .assetType(type)
                    .assetId(assetId)
                    .assetScopeId(
                        repositories.getMetastoreRepository().getMetastoreId().toString()),
                readFilter,
                gate);
      } catch (RuntimeException e) {
        errors.add(new LinkError(index, link.assetId(), "Asset not found, unreadable, or invalid"));
      }
      index++;
    }
    return new CreateResult(
        created.getName(), created.getDisplayName(), "DRAFT", created.getDomain(), errors);
  }

  private static BaseException notOwnDraft() {
    return new BaseException(
        ErrorCode.FAILED_PRECONDITION, "request_id refers to a page that is no longer your draft");
  }

  private String readableTableName(String reference) {
    return read(
        session -> {
          var asset = resolveTable(session, reference);
          if (!readFilter.readableAssets(session, List.of(asset)).contains(asset.id())) {
            throw notFound();
          }
          return asset.fullName();
        });
  }

  private static AssetResolver.ResolvedAsset resolveTable(Session session, String reference) {
    var link = new SnippetAssetLink().assetType(SnippetAssetType.UC_TABLE).assetId(reference);
    var asset = new AssetResolver().resolve(session, List.of(link)).get(reference);
    if (asset == null) throw notFound();
    return asset;
  }

  @Override
  public PageDetail page(String id) {
    Page page = repositories.getPageRepository().get(pageId(id), readFilter);
    List<LinkRef> links = new ArrayList<>();
    for (String category :
        List.of(
            "SOURCE",
            "RELATED_ASSETS",
            "DATA_MAPPING",
            "CHILD_OF",
            "EQUIVALENT_TO",
            "REPLACES",
            "CHILD_RELATIONSHIP_OF",
            "EQUIVALENT_RELATIONSHIP")) {
      Optional<String> token = Optional.empty();
      do {
        var response =
            repositories
                .getPageRepository()
                .listLinks(pageId(id), category, 100, token, readFilter);
        if (response.getAssetLinks() != null) {
          for (PageAssetLink link : response.getAssetLinks()) {
            links.add(
                new LinkRef(
                    category,
                    link.getAssetType().getValue(),
                    link.getAssetId(),
                    link.getAssetScopeId()));
          }
        }
        token = Optional.ofNullable(response.getNextPageToken());
      } while (token.isPresent());
    }
    Map<String, Object> typed = new HashMap<>();
    if (page.getDatatype() != null) typed.put("datatype", page.getDatatype().getValue());
    if (page.getAppliesTo() != null) typed.put("applies_to", page.getAppliesTo());
    if (page.getDataMapping() != null) {
      typed.put(
          "data_mapping",
          Map.of(
              "asset_type",
              page.getDataMapping().getAssetType().getValue(),
              "asset_id",
              page.getDataMapping().getAssetId()));
      if (page.getColumn() != null) typed.put("column", page.getColumn());
    }
    if (page.getOrigin() != null) typed.put("origin", page.getOrigin());
    if (page.getDestination() != null) typed.put("destination", page.getDestination());
    if (page.getCardinality() != null) typed.put("cardinality", page.getCardinality().getValue());
    if (page.getAxioms() != null) typed.put("axioms", page.getAxioms());
    return new PageDetail(
        page.getName(),
        page.getDomain(),
        page.getDisplayName(),
        page.getBody(),
        page.getDescription(),
        page.getSynonyms(),
        page.getState().getValue(),
        page.getPageType().getValue(),
        page.getOwnerIds(),
        typed,
        links);
  }

  @Override
  public void feedback(Feedback input) {
    ObjectNode entry = FEEDBACK_MAPPER.valueToTree(input);
    String caller = IdentityUtils.findPrincipalEmailAddress();
    if (caller == null) entry.putNull("caller");
    else entry.put("caller", caller);
    try {
      FEEDBACK.info("{}", FEEDBACK_MAPPER.writeValueAsString(entry));
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize feedback", e);
    }
  }

  @Override
  public SearchPage search(String query, int max) {
    List<String> terms = KnowledgeTokenizer.queryTokens(query).stream().distinct().toList();
    List<SearchHit> results = new ArrayList<>();
    if (terms.isEmpty()) return new SearchPage(results, false);
    var index = repositories.getKnowledgeSearchRepository();
    List<UUID> snippetCandidates =
        index.matching(terms, Map.of("record_type", "SNIPPET"), candidateCap);
    List<UUID> pageCandidates =
        read(
            session -> {
              var restriction = PageFilterQuery.of(session, Map.of(), true);
              var selection =
                  session.createSelectionQuery(
                      "select kt.recordId from KnowledgeTermDAO kt where kt.recordType = 'PAGE' and"
                          + " kt.term in :terms and kt.recordId in (select p.id from PageDAO p"
                          + " where "
                          + restriction.where()
                          + ") group by kt.recordId having count(distinct kt.term) = :count"
                          + " order by kt.recordId",
                      UUID.class);
              selection.setParameter("terms", terms).setParameter("count", (long) terms.size());
              restriction.params().forEach(selection::setParameter);
              return selection.setMaxResults(candidateCap).getResultList();
            });
    Set<UUID> uniqueCandidates = new LinkedHashSet<>(snippetCandidates);
    uniqueCandidates.addAll(pageCandidates);
    List<UUID> candidates = List.copyOf(uniqueCandidates);
    boolean partial =
        snippetCandidates.size() >= candidateCap || pageCandidates.size() >= candidateCap;
    Set<UUID> readable = readFilter.readableSnippetIds(candidates);
    List<UUID> ids = candidates.stream().filter(readable::contains).toList();
    var visibility = index.partlyReadablePages(ids, readFilter);
    var metadata = index.searchMetadata(ids);
    ids =
        ids.stream()
            .filter(metadata::containsKey)
            .sorted(
                Comparator.comparing(
                        (UUID id) -> metadata.get(id).createTime(), Comparator.reverseOrder())
                    .thenComparing(UUID::toString))
            .toList();
    Map<UUID, Integer> positions = new HashMap<>();
    for (int i = 0; i < ids.size(); i++) positions.put(ids.get(i), i);
    Map<UUID, Set<String>> visibleTerms = new HashMap<>();
    visibility.forEach(
        (id, assets) -> {
          Set<String> tokens = new HashSet<>();
          assets.assetTerms().forEach(value -> tokens.addAll(KnowledgeTokenizer.tokens(value)));
          visibleTerms.put(id, tokens);
        });
    List<KeywordRanker.Posting> postings = new ArrayList<>();
    index.postings(ids, terms).stream()
        .filter(
            row ->
                !row.getField().equals("asset")
                    || !visibleTerms.containsKey(row.getRecordId())
                    || visibleTerms.get(row.getRecordId()).contains(row.getTerm()))
        .map(row -> new KeywordRanker.Posting(row.getRecordId(), row.getField(), row.getTerm()))
        .forEach(postings::add);
    postings.sort(Comparator.comparingInt(row -> positions.get(row.recordId())));
    String lower = query.toLowerCase(Locale.ROOT);
    Set<UUID> exact = new HashSet<>(index.exactAssetNameMatches(ids, lower));
    visibility.forEach(
        (id, assets) -> {
          exact.remove(id);
          if (assets.assetNames().stream()
              .anyMatch(value -> lower.contains(value.toLowerCase(Locale.ROOT)))) exact.add(id);
        });
    // Preserve the REST keyword search title tie-break (KnowledgeSearchService).
    List<KeywordRanker.Rank> ranks = KeywordRanker.rank(postings, terms, exact);
    String normalizedQuery = normalizeTitle(query);
    List<UUID> ranked = new ArrayList<>();
    for (int start = 0; start < ranks.size(); ) {
      int end = start + 1;
      while (end < ranks.size()
          && Double.compare(ranks.get(start).score(), ranks.get(end).score()) == 0) {
        end++;
      }
      List<KeywordRanker.Rank> tie = new ArrayList<>(ranks.subList(start, end));
      tie.sort(
          Comparator.comparingInt(
              rank -> {
                var row = metadata.get(rank.recordId());
                return titleMatchPriority(row == null ? null : row.title(), normalizedQuery);
              }));
      tie.forEach(rank -> ranked.add(rank.recordId()));
      start = end;
    }
    Map<UUID, Snippet> snippets = repositories.getSnippetRepository().getAll(ranked);
    List<UUID> pageIds = ranked.stream().filter(id -> !snippets.containsKey(id)).toList();
    Map<UUID, Page> pages = readablePages(pageIds);
    for (UUID id : ranked) {
      if (results.size() >= max) break;
      Snippet snippet = snippets.get(id);
      if (snippet != null) {
        results.add(snippetResult(snippet));
      } else if (pages.containsKey(id)) {
        results.add(pageResult(pages.get(id)));
      }
    }
    return new SearchPage(results, partial);
  }

  private static int titleMatchPriority(String title, String query) {
    String normalizedTitle = normalizeTitle(title);
    if (normalizedTitle.equals(query)) return 0;
    return normalizedTitle.startsWith(query) ? 1 : 2;
  }

  private static String normalizeTitle(String value) {
    if (value == null) return "";
    // The same form as KnowledgeTokenizer, so a title that matches as terms also compares equal.
    return Normalizer.normalize(value, Normalizer.Form.NFKC).strip().toLowerCase(Locale.ROOT);
  }

  /** Batch-renders pages under the full read rule, including indexed readable drafts. */
  private Map<UUID, Page> readablePages(List<UUID> ids) {
    if (ids.isEmpty()) return Map.of();
    return read(
        session -> {
          Map<UUID, Page> pages = new HashMap<>();
          var restriction = PageFilterQuery.of(session, Map.of(), true);
          for (int start = 0; start < ids.size(); start += 500) {
            var selection =
                session
                    .createSelectionQuery(
                        "from PageDAO p where p.id in :ids and " + restriction.where(),
                        PageDAO.class)
                    .setParameter("ids", ids.subList(start, Math.min(start + 500, ids.size())));
            restriction.params().forEach(selection::setParameter);
            List<PageDAO> rows = selection.getResultList();
            List<Page> rendered =
                repositories.getPageRepository().renderAll(session, rows, readFilter);
            for (int i = 0; i < rows.size(); i++) pages.put(rows.get(i).getId(), rendered.get(i));
          }
          return pages;
        });
  }

  static PageHit pageResult(Page page) {
    return new PageHit(
        page.getName(),
        page.getDisplayName(),
        page.getDomain() == null ? List.of() : List.of(page.getDomain()),
        page.getDescription(),
        page.getSynonyms(),
        page.getState().getValue(),
        page.getPageType().getValue());
  }

  private SnippetHit snippetResult(Snippet snippet) {
    String source = sourceDisplayName(snippet.getSource());
    List<LinkRef> links = new ArrayList<>();
    if (snippet.getAssetLinks() != null) {
      for (SnippetAssetLink link : snippet.getAssetLinks()) {
        links.add(
            new LinkRef(
                link.getCategory().getValue(),
                link.getAssetType().getValue(),
                link.getAssetId(),
                link.getAssetScopeId()));
      }
    }
    List<String> domains = snippet.getDomains() == null ? List.of() : snippet.getDomains();
    return new SnippetHit(
        snippet.getName(),
        snippet.getDisplayName(),
        domains,
        snippet.getBody(),
        snippet.getSynonyms(),
        source,
        links);
  }

  String sourceDisplayName(String sourceName) {
    if (sourceName == null) return null;
    try {
      UUID id = UUID.fromString(sourceName.substring("sources/".length()));
      return repositories.getKnowledgeSourceRepository().get(id).getDisplayName();
    } catch (BaseException e) {
      if (e.getErrorCode() == ErrorCode.NOT_FOUND) return null;
      throw e;
    }
  }

  @Override
  public AssetDetail asset(String type, String name, int offset, int size) {
    SecurableType securable =
        switch (type) {
          case "table" -> SecurableType.TABLE;
          case "schema" -> SecurableType.SCHEMA;
          case "catalog" -> SecurableType.CATALOG;
          default -> throw notFound();
        };
    if (securable == SecurableType.TABLE) name = readableTableName(name);
    requireReadable(securable, name);
    List<Tag> tags = tags(securable, name);
    List<String> domains = domainNames(securable, name);
    if (securable == SecurableType.TABLE) {
      var table = repositories.getTableRepository().getTable(name);
      var columns =
          table.getColumns() == null
              ? List.<Column>of()
              : table.getColumns().stream()
                  .map(
                      column ->
                          new Column(column.getName(), column.getTypeText(), column.getComment()))
                  .toList();
      return new AssetDetail(
          name,
          table.getTableType() == null ? null : table.getTableType().getValue(),
          table.getComment(),
          columns,
          tags,
          domains,
          null,
          null);
    }
    ChildWindow window = new ChildWindow(offset, size);
    String comment;
    Optional<String> token = Optional.empty();
    if (securable == SecurableType.CATALOG) {
      comment = repositories.getCatalogRepository().getCatalog(name).getComment();
      do {
        var response =
            repositories.getSchemaRepository().listSchemas(name, Optional.of(100), token);
        if (response.getSchemas() != null) {
          List<Child> batch =
              response.getSchemas().stream()
                  .map(
                      schema ->
                          new Child(
                              schema.getName(),
                              schema.getFullName(),
                              "schema",
                              schema.getComment()))
                  .toList();
          addReadable(window, SecurableType.SCHEMA, batch);
        }
        token = Optional.ofNullable(response.getNextPageToken());
      } while (token.isPresent() && !window.hasMore);
    } else {
      var schema = repositories.getSchemaRepository().getSchema(name);
      comment = schema.getComment();
      String catalog = schema.getCatalogName();
      do {
        var response =
            repositories
                .getTableRepository()
                .listTables(catalog, schema.getName(), Optional.of(100), token, true, true);
        if (response.getTables() != null) {
          List<Child> batch =
              response.getTables().stream()
                  .map(
                      table ->
                          new Child(
                              table.getName(),
                              catalog + "." + schema.getName() + "." + table.getName(),
                              "table",
                              table.getComment()))
                  .toList();
          addReadable(window, SecurableType.TABLE, batch);
        }
        token = Optional.ofNullable(response.getNextPageToken());
      } while (token.isPresent() && !window.hasMore);
    }
    long next = (long) offset + size;
    return new AssetDetail(
        name,
        null,
        comment,
        null,
        tags,
        domains,
        window.children,
        window.hasMore && next <= Integer.MAX_VALUE ? (int) next : null);
  }

  /** A page in the readable child sequence, with one extra readable child to detect a successor. */
  private static final class ChildWindow {
    private int skip;
    private final int size;
    private final List<Child> children = new ArrayList<>();
    private boolean hasMore;

    ChildWindow(int offset, int size) {
      this.skip = offset;
      this.size = size;
    }
  }

  /** Checks a repository page in one batch, before applying the caller-visible offset. */
  private void addReadable(ChildWindow window, SecurableType type, List<Child> batch) {
    List<Securable> candidates =
        batch.stream().map(child -> new Securable(type, child.fullName())).toList();
    Set<Securable> readable = read(session -> readFilter.readableSecurables(session, candidates));
    for (Child child : batch) {
      if (!readable.contains(new Securable(type, child.fullName()))) continue;
      if (window.skip > 0) {
        window.skip--;
      } else if (window.children.size() < window.size) {
        window.children.add(child);
      } else {
        window.hasMore = true;
        break;
      }
    }
  }

  private void requireReadable(SecurableType type, String name) {
    if (!isReadable(type, name)) throw notFound();
  }

  private boolean isReadable(SecurableType type, String name) {
    return read(
        session -> {
          var securable = new Securable(type, name);
          return readFilter.readableSecurables(session, List.of(securable)).contains(securable);
        });
  }

  /** Returns only the tags assigned directly to this securable. */
  private List<Tag> tags(SecurableType type, String name) {
    var values = repositories.getTagRepository().listTags(type, name).getTags();
    return values == null
        ? List.of()
        : values.stream().map(tag -> new Tag(tag.getTagKey(), tag.getTagValue())).toList();
  }

  /** Uses the domain membership helper, which includes catalog and schema tag keys. */
  private List<String> domainNames(SecurableType type, String name) {
    return read(
        session -> {
          UUID id =
              switch (type) {
                case CATALOG ->
                    repositories.getCatalogRepository().getCatalogIdOrThrow(session, name);
                case SCHEMA ->
                    repositories.getSchemaRepository().getSchemaDaoOrThrow(session, name).getId();
                case TABLE -> resolveTable(session, name).id();
                default -> throw notFound();
              };
          return repositories
              .getDomainRepository()
              .domainsOf(session, List.of(id))
              .getOrDefault(id, List.of());
        });
  }

  private static UUID pageId(String value) {
    String id = value.startsWith("pages/") ? value.substring(6) : value;
    try {
      UUID parsed = UUID.fromString(id);
      if (!parsed.toString().equalsIgnoreCase(id)) throw new IllegalArgumentException();
      return parsed;
    } catch (IllegalArgumentException e) {
      throw notFound();
    }
  }

  private static BaseException notFound() {
    return new BaseException(ErrorCode.NOT_FOUND, "Not found");
  }

  private <T> T read(DatabaseOperation<T> op) {
    return TransactionManager.executeWithTransaction(
        repositories.getSessionFactory(), op, "Failed to read knowledge", true);
  }
}
