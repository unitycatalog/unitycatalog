package io.unitycatalog.server.persist.knowledge;

import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ListPageAssetLinksResponse;
import io.unitycatalog.server.model.ListPagesResponse;
import io.unitycatalog.server.model.Page;
import io.unitycatalog.server.model.PageAssetLink;
import io.unitycatalog.server.model.PageAssetType;
import io.unitycatalog.server.model.PageState;
import io.unitycatalog.server.model.SnippetAssetLink;
import io.unitycatalog.server.model.SnippetAssetType;
import io.unitycatalog.server.persist.DomainRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.dao.PageAssetLinkDAO;
import io.unitycatalog.server.persist.dao.PageDAO;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.knowledge.KnowledgePageToken;
import io.unitycatalog.server.utils.IdentityUtils;
import jakarta.persistence.OptimisticLockException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.StaleObjectStateException;
import org.hibernate.StaleStateException;
import org.hibernate.exception.ConstraintViolationException;
import org.hibernate.exception.LockAcquisitionException;

/** Transactional operations on pages and their immutable links. */
public class PageRepository {
  private static final int MAX_BODY_BYTES = 1024 * 1024;
  private static final String PAGE_PREFIX = "pages/";
  private final Repositories repositories;
  private final SessionFactory sessions;
  private final AssetResolver assets = new AssetResolver();
  private final KnowledgeIndexRepository index = new KnowledgeIndexRepository();

  public PageRepository(Repositories repositories, SessionFactory sessions) {
    this.repositories = repositories;
    this.sessions = sessions;
  }

  /** Domain IDs for request-time page authorization, read without taking the page-write lock. */
  public List<UUID> domainIdsForAuthorization() {
    return read(
        session ->
            session.createSelectionQuery("select id from DomainDAO", UUID.class).getResultList(),
        "Failed to list domains for page authorization");
  }

  /**
   * The page write permission, checked inside the write transaction against the page as stored (or,
   * on create, as requested). Throwing from {@link #check} fails the operation.
   */
  @FunctionalInterface
  public interface PageGate {
    void check(UUID domainId, String ownerId, String state);
  }

  public static BaseException notFound(String id) {
    return new BaseException(ErrorCode.NOT_FOUND, "Page not found: " + PAGE_PREFIX + id);
  }

  public static BaseException invalid(String message) {
    return new BaseException(ErrorCode.INVALID_ARGUMENT, message);
  }

  private static BaseException precondition(String message) {
    return new BaseException(ErrorCode.FAILED_PRECONDITION, message);
  }

  private static String pageCount(long count) {
    return count + (count == 1 ? " page" : " pages");
  }

  public Page create(
      Page input,
      Optional<UUID> requestId,
      String requester,
      KnowledgeReadFilter readFilter,
      PageGate gate) {
    String name = displayName(input.getDisplayName());
    return write(
        session -> {
          repositories.getDomainRepository().lockDomains(session);
          String domainId = DomainRepository.domainIdOf(input.getDomain());
          UUID domain =
              DomainRepository.readableUuidOf(session, domainId)
                  .orElseThrow(
                      () ->
                          new BaseException(
                              ErrorCode.NOT_FOUND, "Domain not found: " + input.getDomain()));
          String owner = ownerOnCreate(session, input.getOwnerIds(), requester);
          String state = input.getState() == null ? "DRAFT" : input.getState().getValue();
          if (gate != null) gate.check(domain, owner, state);
          if (requestId.isPresent()) {
            PageDAO previous =
                session
                    .createSelectionQuery(
                        "from PageDAO where createRequestId = :requestId", PageDAO.class)
                    .setParameter("requestId", requestId.get())
                    .getSingleResultOrNull();
            if (previous != null) {
              if (!Objects.equals(previous.getCreateRequester(), requester)) {
                throw new BaseException(ErrorCode.ALREADY_EXISTS, "request_id is already in use");
              }
              return render(session, findReadable(session, previous.getId()), readFilter);
            }
          }
          Date now = new Date();
          PageDAO page =
              PageDAO.builder()
                  .id(UUID.randomUUID())
                  .domainId(domain)
                  .displayName(name)
                  .body(body(input.getBody()))
                  .synonymsJson(synonyms(input.getSynonyms()))
                  .description(description(input.getDescription()))
                  .pageType(
                      input.getPageType() == null ? "DEFAULT" : input.getPageType().getValue())
                  .state(state)
                  .ownerId(owner)
                  .createRequestId(requestId.orElse(null))
                  .createRequester(requester)
                  .createTime(now)
                  .updateTime(now)
                  .build();
          if ("PROPERTY".equals(page.getPageType())) {
            requireReadableMapping(session, input.getDataMapping(), readFilter);
          }
          applyTypedFields(
              session,
              page,
              input,
              Set.of(
                  "datatype",
                  "applies_to",
                  "data_mapping",
                  "column",
                  "origin",
                  "destination",
                  "cardinality",
                  "axioms"),
              true);
          requireClassDescription(page);
          if ("PUBLISHED".equals(state)) {
            requireNameAvailable(session, page);
            page.setPublishedDisplayName(publishedNameKey(page));
          }
          session.persist(page);
          session.flush();
          reindex(session, page);
          return render(session, page, readFilter);
        },
        "Failed to create page",
        null,
        input.getDisplayName());
  }

  /** The page, or NOT_FOUND when it doesn't exist or the caller may not read it. */
  public Page get(UUID id, KnowledgeReadFilter readFilter) {
    return read(
        session -> render(session, findReadable(session, id), readFilter), "Failed to get page");
  }

  public ListPagesResponse list(
      Map<String, String> filter,
      int size,
      Optional<String> token,
      KnowledgeReadFilter readFilter) {
    String scope = scope("listPages", new TreeMap<>(filter).toString());
    int offset = offset(token, scope);
    return read(
        session -> {
          var restriction = PageFilterQuery.of(session, filter, true, true);
          var query =
              session.createSelectionQuery(
                  "from PageDAO p where " + restriction.where() + " order by p.createTime, p.id",
                  PageDAO.class);
          restriction.params().forEach(query::setParameter);
          List<PageDAO> rows = query.setFirstResult(offset).setMaxResults(size + 1).getResultList();
          List<PageDAO> selected = rows.stream().limit(size).toList();
          RenderContext context = renderContext(session, selected, readFilter);
          List<Page> result = selected.stream().map(row -> summary(row, context)).toList();
          return new ListPagesResponse()
              .pages(result)
              .nextPageToken(rows.size() > size ? token(scope, offset + size) : null);
        },
        "Failed to list pages");
  }

  public Page update(
      UUID id, Page input, Set<String> mask, KnowledgeReadFilter readFilter, PageGate gate) {
    return write(
        session -> {
          repositories.getDomainRepository().lockDomains(session);
          PageDAO page = findReadable(session, id);
          if (mask.contains("domain")
              && !Objects.equals(
                  input.getDomain(),
                  DomainRepository.nameOf(session, page.getDomainId()).orElse(null))) {
            throw invalid("moving a page to another domain isn't supported");
          }
          if (gate != null) gate.check(page.getDomainId(), page.getOwnerId(), page.getState());
          if (mask.size() == 1 && mask.contains("domain")) {
            return render(session, page, readFilter);
          }
          if (mask.contains("display_name")) {
            page.setDisplayName(displayName(input.getDisplayName()));
          }
          if (mask.contains("body")) page.setBody(body(input.getBody()));
          if (mask.contains("synonyms")) page.setSynonymsJson(synonyms(input.getSynonyms()));
          if (mask.contains("description")) {
            page.setDescription(description(input.getDescription()));
          }
          if ("PROPERTY".equals(page.getPageType()) && mask.contains("data_mapping")) {
            requireReadableMapping(session, input.getDataMapping(), readFilter);
          }
          applyTypedFields(session, page, input, mask, false);
          requireClassDescription(page);
          if (mask.contains("owner_ids")) {
            page.setOwnerId(ownerOnUpdate(session, input.getOwnerIds()));
          }
          if (mask.contains("state")) {
            if (input.getState() == null) throw invalid("state is required");
            page.setState(input.getState().getValue());
          }
          if ("PUBLISHED".equals(page.getState())) {
            requireNameAvailable(session, page);
            page.setPublishedDisplayName(publishedNameKey(page));
          } else {
            page.setPublishedDisplayName(null);
          }
          page.setUpdateTime(new Date());
          session.flush();
          reindex(session, page);
          return render(session, page, readFilter);
        },
        "Failed to update page",
        id,
        mask.contains("display_name") ? input.getDisplayName() : null);
  }

  public void delete(UUID id, PageGate gate) {
    write(
        session -> {
          repositories.getDomainRepository().lockDomains(session);
          PageDAO page = findReadable(session, id);
          if (gate != null) gate.check(page.getDomainId(), page.getOwnerId(), page.getState());
          long references =
              session
                  .createSelectionQuery(
                      "select count(*) from PageDAO where appliesTo = :id or origin = :id"
                          + " or destination = :id",
                      Long.class)
                  .setParameter("id", id)
                  .getSingleResult();
          if (references > 0) {
            throw precondition("Page is referenced by " + pageCount(references));
          }
          index.deletePage(session, id);
          return null;
        },
        "Failed to delete page");
  }

  public PageAssetLink createLink(
      UUID pageId,
      String category,
      PageAssetLink input,
      KnowledgeReadFilter readFilter,
      PageGate gate) {
    checkCategory(category);
    return write(
        session -> {
          repositories.getDomainRepository().lockDomains(session);
          PageDAO page = findReadable(session, pageId);
          if (gate != null) gate.check(page.getDomainId(), page.getOwnerId(), page.getState());
          if (input.getAssetType() == PageAssetType.UC_TABLE
              && input.getAssetId() != null
              && !input.getAssetId().isEmpty()
              && repositories
                  .getMetastoreRepository()
                  .getMetastoreDAO(session)
                  .getId()
                  .toString()
                  .equals(input.getAssetScopeId())) {
            validateLinkSource(page, category, input.getAssetType());
            requireReadableTable(session, input.getAssetId(), readFilter, false);
          }
          PageAssetLinkDAO link = linkDraft(session, pageId, category, input, true);
          List<PageAssetLinkDAO> existing = links(session, pageId, category);
          for (PageAssetLinkDAO row : existing) {
            if (row.getAssetType().equals(link.getAssetType())
                && Objects.equals(row.getAssetUuid(), link.getAssetUuid())
                && Objects.equals(row.getAssetUrl(), link.getAssetUrl())) {
              return renderReadableCreatedLink(session, row, readFilter);
            }
          }
          if (existing.size() >= 200) {
            throw precondition("A page has at most 200 links per category");
          }
          session.persist(link);
          session.flush();
          reindex(session, page);
          return renderReadableCreatedLink(session, link, readFilter);
        },
        "Failed to create page asset link");
  }

  private PageAssetLink renderReadableCreatedLink(
      Session session, PageAssetLinkDAO link, KnowledgeReadFilter readFilter) {
    if (readableLinks(session, List.of(link), readFilter).isEmpty()) {
      throw new BaseException(ErrorCode.NOT_FOUND, "Asset not found");
    }
    return renderLink(session, link);
  }

  /**
   * The link, or NOT_FOUND when the caller may not read its page or its target, or the target was
   * dropped. A link the caller may not read is reported as a missing link.
   */
  public PageAssetLink getLink(
      UUID pageId, String category, UUID linkId, KnowledgeReadFilter readFilter) {
    checkCategory(category);
    return read(
        session -> {
          findReadable(session, pageId);
          PageAssetLinkDAO link = findLink(session, pageId, category, linkId);
          if (readableLinks(session, List.of(link), readFilter).isEmpty()) throw linkNotFound();
          return renderLink(session, link);
        },
        "Failed to get page asset link");
  }

  /** One page of the links of a page the caller may read, leaving out those it can't read. */
  public ListPageAssetLinksResponse listLinks(
      UUID pageId,
      String category,
      int size,
      Optional<String> token,
      KnowledgeReadFilter readFilter) {
    checkCategory(category);
    String scope = scope("listPageAssetLinks", pageId + "/" + category);
    int offset = offset(token, scope);
    return read(
        session -> {
          findReadable(session, pageId);
          List<PageAssetLink> visible =
              renderLinks(
                  session, readableLinks(session, links(session, pageId, category), readFilter));
          int start = Math.min(offset, visible.size());
          int end = Math.min(start + size, visible.size());
          return new ListPageAssetLinksResponse()
              .assetLinks(visible.subList(start, end))
              .nextPageToken(end < visible.size() ? token(scope, end) : null);
        },
        "Failed to list page asset links");
  }

  public void deleteLink(UUID pageId, String category, UUID linkId, PageGate gate) {
    checkCategory(category);
    write(
        session -> {
          repositories.getDomainRepository().lockDomains(session);
          PageDAO page = findReadable(session, pageId);
          if (gate != null) gate.check(page.getDomainId(), page.getOwnerId(), page.getState());
          PageAssetLinkDAO link = findLink(session, pageId, category, linkId);
          if (category.equals("DATA_MAPPING")) {
            Long count =
                session
                    .createSelectionQuery(
                        "select count(*) from PageDAO where appliesTo = :page and mappingType ="
                            + " :type and mappingUuid = :asset",
                        Long.class)
                    .setParameter("page", pageId)
                    .setParameter("type", link.getAssetType())
                    .setParameter("asset", link.getAssetUuid())
                    .getSingleResult();
            if (count > 0) throw precondition("data_mapping is used by " + pageCount(count));
          }
          session.remove(link);
          session.flush();
          reindex(session, page);
          return null;
        },
        "Failed to delete page asset link");
  }

  private PageDAO find(Session session, UUID id) {
    PageDAO page = session.find(PageDAO.class, id);
    if (page == null) throw notFound(id.toString());
    return page;
  }

  /** The page, or NOT_FOUND when it doesn't exist or the caller may not read it. */
  private PageDAO findReadable(Session session, UUID id) {
    PageDAO page = find(session, id);
    if (readablePageIds(session, List.of(id)).isEmpty()) throw notFound(id.toString());
    return page;
  }

  /** The pages among {@code ids} that exist and that the caller may read, in one query. */
  static Set<UUID> readablePageIds(Session session, Collection<UUID> ids) {
    if (ids.isEmpty()) return Set.of();
    var rule = PageFilterQuery.readRule(session);
    String visibility = PageFilterQuery.served();
    if (rule.isPresent()) visibility += " and " + rule.get().where();
    var query =
        session
            .createSelectionQuery(
                "select p.id from PageDAO p where p.id in :ids and " + visibility, UUID.class)
            .setParameter("ids", ids);
    rule.ifPresent(r -> r.params().forEach(query::setParameter));
    return new HashSet<>(query.getResultList());
  }

  /** The IDs of pages that are served, without the current caller's read filter. */
  static Set<UUID> servedPageIds(Session session, Collection<UUID> ids) {
    if (ids.isEmpty()) return Set.of();
    return new HashSet<>(
        session
            .createSelectionQuery(
                "select p.id from PageDAO p where p.id in :ids and " + PageFilterQuery.served(),
                UUID.class)
            .setParameter("ids", ids)
            .getResultList());
  }

  /**
   * The links the caller may read, in order, in batches: a table link needs the table read check, a
   * page link the page read rule for its target, and a URL link nothing more.
   */
  private List<PageAssetLinkDAO> readableLinks(
      Session session, List<PageAssetLinkDAO> rows, KnowledgeReadFilter readFilter) {
    Set<UUID> readableTables =
        readableAssetsOfType(session, rows, readFilter, SnippetAssetType.UC_TABLE);
    Set<UUID> readablePages =
        readablePageIds(
            session,
            rows.stream()
                .filter(row -> "ASSET_TYPE_ACCOUNT_PAGE".equals(row.getAssetType()))
                .map(PageAssetLinkDAO::getAssetUuid)
                .collect(Collectors.toSet()));
    return rows.stream()
        .filter(
            row ->
                switch (row.getAssetType()) {
                  case "ASSET_TYPE_UC_TABLE" -> readableTables.contains(row.getAssetUuid());
                  case "ASSET_TYPE_ACCOUNT_PAGE" -> readablePages.contains(row.getAssetUuid());
                  case "ASSET_TYPE_EXTERNAL_URL" -> true;
                  default -> false;
                })
        .toList();
  }

  private Set<UUID> readableAssetsOfType(
      Session session,
      List<PageAssetLinkDAO> rows,
      KnowledgeReadFilter readFilter,
      SnippetAssetType type) {
    return readFilter.readableAssets(session, resolvedAssetsOfType(session, rows, type).values());
  }

  private Map<String, AssetResolver.ResolvedAsset> resolvedAssetsOfType(
      Session session, List<PageAssetLinkDAO> rows, SnippetAssetType type) {
    List<SnippetAssetLink> links =
        rows.stream()
            .filter(row -> type.getValue().equals(row.getAssetType()) && row.getAssetUuid() != null)
            .map(
                row ->
                    new SnippetAssetLink().assetType(type).assetId(row.getAssetUuid().toString()))
            .toList();
    return assets.resolve(session, links);
  }

  /** The ids of the links the caller may read among {@code ids}, for the export's read rule. */
  public Set<UUID> readableLinkIds(
      Session session, Collection<UUID> ids, KnowledgeReadFilter readFilter) {
    if (ids.isEmpty()) return Set.of();
    List<PageAssetLinkDAO> rows =
        session
            .createSelectionQuery("from PageAssetLinkDAO where id in :ids", PageAssetLinkDAO.class)
            .setParameter("ids", ids)
            .getResultList();
    return readableLinks(session, rows, readFilter).stream()
        .map(PageAssetLinkDAO::getId)
        .collect(Collectors.toSet());
  }

  static String displayName(String name) {
    if (name != null && name.chars().anyMatch(c -> c <= 0x1f || c == 0x7f)) {
      throw invalid("display_name must not contain control characters");
    }
    String value = name == null ? "" : name.trim();
    if (value.isEmpty() || value.length() > 200) {
      throw invalid("display_name must be 1 to 200 characters");
    }
    return value;
  }

  private static String body(String value) {
    if (value != null && value.getBytes(StandardCharsets.UTF_8).length > MAX_BODY_BYTES) {
      throw invalid("body must be at most 1 MiB");
    }
    return value;
  }

  private static String description(String value) {
    if (value != null && value.length() > 4096) {
      throw invalid("description must be at most 4096 characters");
    }
    return value;
  }

  void applyTypedFields(
      Session session, PageDAO page, Page input, Set<String> mask, boolean creating) {
    applyTypedFields(session, page, input, mask, creating, Set.of());
  }

  void applyTypedFields(
      Session session,
      PageDAO page,
      Page input,
      Set<String> mask,
      boolean creating,
      Set<String> pendingFields) {
    applyTypedFields(session, page, input, mask, creating, pendingFields, true);
  }

  void applyTypedFields(
      Session session,
      PageDAO page,
      Page input,
      Set<String> mask,
      boolean creating,
      Set<String> pendingFields,
      boolean requireServedReferences) {
    checkTypedField(page, "PROPERTY", "datatype", input.getDatatype(), mask, creating);
    checkTypedField(
        page,
        "PROPERTY",
        "applies_to",
        pendingFields.contains("applies_to") ? Boolean.TRUE : input.getAppliesTo(),
        mask,
        creating);
    checkTypedField(page, "PROPERTY", "data_mapping", input.getDataMapping(), mask, creating);
    checkTypedField(page, "PROPERTY", "column", input.getColumn(), mask, creating);
    checkTypedField(
        page,
        "RELATIONSHIP",
        "origin",
        pendingFields.contains("origin") ? Boolean.TRUE : input.getOrigin(),
        mask,
        creating);
    checkTypedField(
        page,
        "RELATIONSHIP",
        "destination",
        pendingFields.contains("destination") ? Boolean.TRUE : input.getDestination(),
        mask,
        creating);
    checkTypedField(page, "RELATIONSHIP", "cardinality", input.getCardinality(), mask, creating);
    checkTypedField(page, "RELATIONSHIP", "axioms", input.getAxioms(), mask, creating);
    if (mask.contains("datatype")) {
      page.setDatatype(input.getDatatype() == null ? null : input.getDatatype().getValue());
    }
    if (mask.contains("applies_to")) {
      page.setAppliesTo(
          classReference(session, input.getAppliesTo(), "applies_to", requireServedReferences));
    }
    if (mask.contains("data_mapping")) setMapping(session, page, input.getDataMapping());
    if (mask.contains("column")) page.setPageColumn(input.getColumn());
    if (mask.contains("origin")) {
      page.setOrigin(classReference(session, input.getOrigin(), "origin", requireServedReferences));
    }
    if (mask.contains("destination")) {
      page.setDestination(
          classReference(session, input.getDestination(), "destination", requireServedReferences));
    }
    if (mask.contains("cardinality")) {
      page.setCardinality(
          input.getCardinality() == null ? null : input.getCardinality().getValue());
    }
    if (mask.contains("axioms")) {
      if (input.getAxioms() != null
          && input.getAxioms().getBytes(StandardCharsets.UTF_8).length > 65536) {
        throw invalid("axioms must be at most 64 KiB in UTF-8");
      }
      page.setAxioms(input.getAxioms());
    }
    if ("PROPERTY".equals(page.getPageType())) {
      if (page.getDatatype() == null) throw invalid("datatype is required");
      if (page.getAppliesTo() == null && !pendingFields.contains("applies_to")) {
        throw invalid("applies_to is required");
      }
      if (pendingFields.contains("applies_to")) {
        validateDeferredMapping(session, page);
      } else if (creating
          || mask.contains("applies_to")
          || mask.contains("data_mapping")
          || mask.contains("column")) {
        validateMapping(session, page);
      }
    }
    if ("RELATIONSHIP".equals(page.getPageType())) {
      if (page.getOrigin() == null && !pendingFields.contains("origin")) {
        throw invalid("origin is required");
      }
      if (page.getDestination() == null && !pendingFields.contains("destination")) {
        throw invalid("destination is required");
      }
    }
  }

  private void requireReadableMapping(
      Session session,
      io.unitycatalog.server.model.PageDataMapping mapping,
      KnowledgeReadFilter readFilter) {
    if (mapping != null
        && mapping.getAssetType() == PageAssetType.UC_TABLE
        && mapping.getAssetId() != null
        && !mapping.getAssetId().isBlank()) {
      requireReadableTable(session, mapping.getAssetId(), readFilter, true);
    }
  }

  private void requireReadableTable(
      Session session, String reference, KnowledgeReadFilter readFilter, boolean mapping) {
    MergeRequestParser.checkAssetReference(
        reference, mapping ? "data_mapping.asset_id" : "asset_id");
    var link = new SnippetAssetLink().assetType(SnippetAssetType.UC_TABLE).assetId(reference);
    var resolved = assets.resolve(session, List.of(link)).get(reference);
    if (resolved == null
        || readFilter == null
        || !readFilter.readableAssets(session, List.of(resolved)).contains(resolved.id())) {
      if (mapping) throw invalid("data_mapping asset does not exist");
      throw new BaseException(ErrorCode.NOT_FOUND, "Asset not found");
    }
  }

  private void setMapping(
      Session session, PageDAO page, io.unitycatalog.server.model.PageDataMapping mapping) {
    if (mapping == null) {
      page.setMappingType(null);
      page.setMappingUuid(null);
      return;
    }
    PageAssetType type = mapping.getAssetType();
    if (type != PageAssetType.UC_TABLE
        || mapping.getAssetId() == null
        || mapping.getAssetId().isBlank()) {
      throw invalid("data_mapping requires a table and asset_id");
    }
    MergeRequestParser.checkAssetReference(mapping.getAssetId(), "data_mapping.asset_id");
    var link =
        new SnippetAssetLink()
            .assetType(SnippetAssetType.fromValue(type.getValue()))
            .assetId(mapping.getAssetId());
    var asset = assets.resolve(session, List.of(link)).get(mapping.getAssetId());
    if (asset == null) throw invalid("data_mapping asset does not exist");
    page.setMappingType(type.getValue());
    page.setMappingUuid(asset.id());
  }

  private void validateDeferredMapping(Session session, PageDAO page) {
    if (page.getPageColumn() != null && page.getPageColumn().length() > 255) {
      throw invalid("column must be at most 255 characters");
    }
    if (page.getMappingUuid() == null) {
      if (page.getPageColumn() != null) throw invalid("column requires data_mapping");
      return;
    }
    if (page.getPageColumn() == null) return;
    if (!"ASSET_TYPE_UC_TABLE".equals(page.getMappingType())) {
      throw invalid("column requires a table data_mapping");
    }
    List<String> matches = columnMatches(session, page);
    String exact = matches.stream().filter(page.getPageColumn()::equals).findFirst().orElse(null);
    if (exact == null && matches.size() == 1) exact = matches.get(0);
    if (exact != null) page.setPageColumn(exact);
  }

  void validateMapping(Session session, PageDAO page) {
    if (page.getPageColumn() != null && page.getPageColumn().length() > 255) {
      throw invalid("column must be at most 255 characters");
    }
    if (page.getMappingUuid() == null) {
      if (page.getPageColumn() != null) throw invalid("column requires data_mapping");
      return;
    }
    if (page.getAppliesTo() != null) {
      Long count =
          session
              .createSelectionQuery(
                  "select count(*) from PageAssetLinkDAO where pageId = :page and category ="
                      + " 'DATA_MAPPING' and assetType = :type and assetUuid = :asset",
                  Long.class)
              .setParameter("page", page.getAppliesTo())
              .setParameter("type", page.getMappingType())
              .setParameter("asset", page.getMappingUuid())
              .getSingleResult();
      if (count == 0) throw invalid("data_mapping must be a DATA_MAPPING link of applies_to");
    }
    if (page.getPageColumn() == null) return;
    if (!"ASSET_TYPE_UC_TABLE".equals(page.getMappingType())) {
      throw invalid("column requires a table data_mapping");
    }
    List<String> matches = columnMatches(session, page);
    if (matches.isEmpty()) throw invalid("column must name a column of the mapped table");
    String exact = matches.stream().filter(page.getPageColumn()::equals).findFirst().orElse(null);
    if (exact == null && matches.size() == 1) exact = matches.get(0);
    if (exact == null) {
      throw invalid(
          "column matches more than one column of the mapped table; use its exact spelling");
    }
    page.setPageColumn(exact);
  }

  private static List<String> columnMatches(Session session, PageDAO page) {
    return session
        .createSelectionQuery(
            "select c.name from ColumnInfoDAO c where c.table.id = :table"
                + " and lower(c.name) = :name",
            String.class)
        .setParameter("table", page.getMappingUuid())
        .setParameter("name", page.getPageColumn().toLowerCase(Locale.ROOT))
        .getResultList();
  }

  private static void checkTypedField(
      PageDAO page, String type, String field, Object value, Set<String> mask, boolean creating) {
    if (!type.equals(page.getPageType())
        && (value != null || (!creating && mask.contains(field)))) {
      throw invalid(field + " is only allowed for " + type + " pages");
    }
  }

  private UUID classReference(
      Session session, String reference, String field, boolean requireServedReference) {
    if (reference == null) return null;
    String id =
        reference.startsWith(PAGE_PREFIX) ? reference.substring(PAGE_PREFIX.length()) : reference;
    UUID uuid =
        AssetResolver.uuid(id).orElseThrow(() -> invalid(field + " must name a CLASS page"));
    // Check visibility before loading the type, so missing and hidden targets fail alike.
    if (requireServedReference && readablePageIds(session, List.of(uuid)).isEmpty()) {
      throw invalid(field + " must name an existing CLASS page");
    }
    PageDAO target = session.find(PageDAO.class, uuid);
    if (target == null || !"CLASS".equals(target.getPageType())) {
      throw invalid(field + " must name an existing CLASS page");
    }
    return uuid;
  }

  static void requireClassDescription(PageDAO page) {
    if ("CLASS".equals(page.getPageType())
        && (page.getDescription() == null || page.getDescription().isBlank())) {
      throw invalid("description is required for a CLASS page");
    }
  }

  private static String synonyms(List<String> values) {
    return SnippetRows.writeList(MergeRequestParser.normalizeSynonyms(values));
  }

  private String ownerOnCreate(Session session, List<String> owners, String requester) {
    if (owners != null && owners.size() > 1) throw invalid("owner_ids accepts zero or one user");
    if (owners != null && !owners.isEmpty()) return existingOwner(session, owners.get(0));
    return requester;
  }

  private String ownerOnUpdate(Session session, List<String> owners) {
    if (owners == null || owners.size() != 1) throw invalid("owner_ids must name exactly one user");
    return existingOwner(session, owners.get(0));
  }

  private String existingOwner(Session session, String email) {
    if (email != null && repositories.getUserRepository().getUserByEmail(session, email) != null) {
      return email;
    }
    throw invalid("owner_ids must name an existing user");
  }

  public static void requireNameAvailable(Session session, PageDAO page) {
    String key = publishedNameKey(page);
    if (key == null) return;
    requireScopeAvailable(session, page);
  }

  private static void requireScopeAvailable(Session session, PageDAO page) {
    if (publishedNameKey(page) == null) return;
    String scope =
        switch (page.getPageType()) {
          case "DEFAULT", "CLASS" -> "p.pageType in ('DEFAULT', 'CLASS')";
          case "PROPERTY" -> "p.pageType = 'PROPERTY' and p.appliesTo = :appliesTo";
          case "RELATIONSHIP" ->
              "p.pageType = 'RELATIONSHIP' and p.origin = :origin and p.destination = :destination";
          default -> throw invalid("Invalid page_type");
        };
    var query =
        session
            .createSelectionQuery(
                "select count(*) from PageDAO p where p.domainId = :domain and p.state ="
                    + " 'PUBLISHED' and p.displayName = :name and p.id <> :id and "
                    + scope,
                Long.class)
            .setParameter("domain", page.getDomainId())
            .setParameter("name", page.getDisplayName())
            .setParameter("id", page.getId());
    switch (page.getPageType()) {
      case "PROPERTY" -> query.setParameter("appliesTo", page.getAppliesTo());
      case "RELATIONSHIP" -> {
        query.setParameter("origin", page.getOrigin());
        query.setParameter("destination", page.getDestination());
      }
      default -> {}
    }
    if (query.getSingleResult() > 0) throw publishedNameConflict(page.getDisplayName(), null);
  }

  static BaseException publishedNameConflict(String name, Throwable cause) {
    return new BaseException(
        ErrorCode.ALREADY_EXISTS,
        name == null
            ? "A published page already has that name"
            : "A published page already has the name: " + name.trim(),
        cause);
  }

  static boolean isPublishedNameConflict(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof ConstraintViolationException violation) {
        String constraint = violation.getConstraintName();
        SQLException sql = violation.getSQLException();
        String message = sql == null ? null : sql.getMessage();
        if ((constraint != null
                && constraint.toLowerCase(Locale.ROOT).contains("uq_pages_published_name"))
            || (message != null
                && message.toLowerCase(Locale.ROOT).contains("uq_pages_published_name"))) {
          return true;
        }
      }
    }
    return false;
  }

  private static final class PublishedNameViolation extends RuntimeException {
    @java.io.Serial private static final long serialVersionUID = 1L;
    private final String displayName;

    private PublishedNameViolation(String displayName, RuntimeException cause) {
      super(cause);
      this.displayName = displayName;
    }
  }

  static String publishedNameOfViolation(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof PublishedNameViolation violation) return violation.displayName;
    }
    return null;
  }

  static RuntimeException withPublishedName(RuntimeException error, String name) {
    return name != null && publishedNameOfViolation(error) == null && isPublishedNameConflict(error)
        ? new PublishedNameViolation(name, error)
        : error;
  }

  static String publishedNameKey(PageDAO page) {
    String name = page.getDisplayName();
    return switch (page.getPageType()) {
      case "DEFAULT", "CLASS" -> name;
      case "PROPERTY" -> page.getAppliesTo() == null ? null : name + "\u001f" + page.getAppliesTo();
      case "RELATIONSHIP" ->
          page.getOrigin() == null || page.getDestination() == null
              ? null
              : name + "\u001f" + page.getOrigin() + "\u001f" + page.getDestination();
      default -> throw invalid("Invalid page_type");
    };
  }

  private record RenderContext(
      Map<UUID, String> domains,
      Set<UUID> readableReferences,
      Map<UUID, AssetResolver.ResolvedAsset> tables) {}

  private RenderContext renderContext(
      Session session, List<PageDAO> rows, KnowledgeReadFilter readFilter) {
    Map<UUID, String> domains =
        DomainRepository.namesOf(session, rows.stream().map(PageDAO::getDomainId).toList());
    Set<UUID> references =
        rows.stream()
            .flatMap(
                row ->
                    java.util.stream.Stream.of(
                        row.getAppliesTo(), row.getOrigin(), row.getDestination()))
            .filter(Objects::nonNull)
            .collect(Collectors.toSet());
    Set<UUID> existing =
        readFilter == null || references.isEmpty()
            ? Set.of()
            : Set.copyOf(
                session
                    .createSelectionQuery("select id from PageDAO where id in :ids", UUID.class)
                    .setParameter("ids", references)
                    .getResultList());
    Set<UUID> readable = readFilter == null ? Set.of() : readablePageIds(session, existing);
    return new RenderContext(
        domains, readable, readableMappings(session, rows, readFilter, SnippetAssetType.UC_TABLE));
  }

  private Map<UUID, AssetResolver.ResolvedAsset> readableMappings(
      Session session, List<PageDAO> rows, KnowledgeReadFilter readFilter, SnippetAssetType type) {
    if (readFilter == null) return Map.of();
    List<SnippetAssetLink> links =
        rows.stream()
            .filter(
                row -> type.getValue().equals(row.getMappingType()) && row.getMappingUuid() != null)
            .map(
                row ->
                    new SnippetAssetLink().assetType(type).assetId(row.getMappingUuid().toString()))
            .toList();
    if (links.isEmpty()) return Map.of();
    var resolved = assets.resolve(session, links);
    Set<UUID> readable = readFilter.readableAssets(session, resolved.values());
    Map<UUID, AssetResolver.ResolvedAsset> result = new java.util.HashMap<>();
    resolved.values().stream()
        .filter(asset -> readable.contains(asset.id()))
        .forEach(asset -> result.put(asset.id(), asset));
    return result;
  }

  private Page summary(PageDAO row, RenderContext context) {
    var asset =
        row.getMappingUuid() == null || !"ASSET_TYPE_UC_TABLE".equals(row.getMappingType())
            ? null
            : context.tables().get(row.getMappingUuid());
    var mapping =
        asset == null
            ? null
            : new io.unitycatalog.server.model.PageDataMapping()
                .assetType(PageAssetType.fromValue(row.getMappingType()))
                .assetId(asset.fullName());
    return new Page()
        .name(PAGE_PREFIX + row.getId())
        .domain(context.domains().get(row.getDomainId()))
        .displayName(row.getDisplayName())
        .synonyms(SnippetRows.readList(row.getSynonymsJson()))
        .description(row.getDescription())
        .ownerIds(row.getOwnerId() == null ? List.of() : List.of(row.getOwnerId()))
        .createTime(row.getCreateTime().toInstant().atOffset(ZoneOffset.UTC))
        .pageType(io.unitycatalog.server.model.PageType.fromValue(row.getPageType()))
        .datatype(
            row.getDatatype() == null
                ? null
                : io.unitycatalog.server.model.PropertyDatatype.fromValue(row.getDatatype()))
        .appliesTo(visibleReference(context, row.getAppliesTo()))
        .dataMapping(mapping)
        .column(mapping == null ? null : row.getPageColumn())
        .origin(visibleReference(context, row.getOrigin()))
        .destination(visibleReference(context, row.getDestination()))
        .cardinality(
            row.getCardinality() == null
                ? null
                : io.unitycatalog.server.model.RelationshipCardinality.fromValue(
                    row.getCardinality()))
        .axioms(row.getAxioms())
        .state(PageState.fromValue(row.getState()))
        .updateTime(row.getUpdateTime().toInstant().atOffset(ZoneOffset.UTC));
  }

  private static String visibleReference(RenderContext context, UUID id) {
    return id != null && context.readableReferences().contains(id) ? PAGE_PREFIX + id : null;
  }

  public Page render(Session session, PageDAO row, KnowledgeReadFilter readFilter) {
    return renderAll(session, List.of(row), readFilter).get(0);
  }

  /** Renders pages and their readable typed fields in batches, preserving row order. */
  public List<Page> renderAll(Session session, List<PageDAO> rows, KnowledgeReadFilter readFilter) {
    RenderContext context = renderContext(session, rows, readFilter);
    return rows.stream().map(row -> render(row, context)).toList();
  }

  private Page render(PageDAO row, RenderContext context) {
    return summary(row, context).body(row.getBody());
  }

  public void reindex(Session session, PageDAO page) {
    index.removeRecord(session, page.getId());
    List<PageAssetLinkDAO> rows = links(session, page.getId(), null);
    Set<UUID> ids =
        rows.stream()
            .filter(row -> "ASSET_TYPE_UC_TABLE".equals(row.getAssetType()))
            .map(PageAssetLinkDAO::getAssetUuid)
            .filter(Objects::nonNull)
            .collect(Collectors.toSet());
    if (page.getMappingUuid() != null) ids.add(page.getMappingUuid());
    index.indexPage(session, page, rows, assets.fullNames(session, ids));
  }

  private List<PageAssetLinkDAO> links(Session session, UUID page, String category) {
    var query =
        session
            .createSelectionQuery(
                "from PageAssetLinkDAO where pageId = :page"
                    + (category == null ? "" : " and category = :category")
                    + " order by createTime, id",
                PageAssetLinkDAO.class)
            .setParameter("page", page);
    if (category != null) query.setParameter("category", category);
    return query.getResultList();
  }

  private PageAssetLinkDAO findLink(Session session, UUID pageId, String category, UUID linkId) {
    PageAssetLinkDAO link = session.find(PageAssetLinkDAO.class, linkId);
    if (link == null || !pageId.equals(link.getPageId()) || !category.equals(link.getCategory())) {
      throw linkNotFound();
    }
    return link;
  }

  private static BaseException linkNotFound() {
    return new BaseException(ErrorCode.NOT_FOUND, "Page asset link not found");
  }

  private static void checkCategory(String category) {
    if (!Set.of(
            "SOURCE",
            "RELATED_ASSETS",
            "DATA_MAPPING",
            "CHILD_OF",
            "EQUIVALENT_TO",
            "REPLACES",
            "CHILD_RELATIONSHIP_OF",
            "EQUIVALENT_RELATIONSHIP")
        .contains(category)) {
      throw invalid("Invalid asset link category");
    }
  }

  private PageAssetLinkDAO linkDraft(
      Session session, UUID pageId, String category, PageAssetLink input, boolean scopeRequired) {
    String scope =
        repositories.getMetastoreRepository().getMetastoreDAO(session).getId().toString();
    return linkDraft(session, pageId, category, input, scopeRequired, scope, null);
  }

  PageAssetLinkDAO linkDraft(
      Session session,
      UUID pageId,
      String category,
      PageAssetLink input,
      boolean scopeRequired,
      String scope,
      Map<String, AssetResolver.ResolvedAsset> resolvedTables) {
    return linkDraft(
        session, find(session, pageId), category, input, scopeRequired, scope, resolvedTables);
  }

  PageAssetLinkDAO linkDraft(
      Session session,
      PageDAO page,
      String category,
      PageAssetLink input,
      boolean scopeRequired,
      String scope,
      Map<String, AssetResolver.ResolvedAsset> resolvedTables) {
    UUID pageId = page.getId();
    checkCategory(category);
    if (input.getAssetType() == null
        || input.getAssetId() == null
        || input.getAssetId().isEmpty()) {
      throw invalid("asset_type and asset_id are required");
    }
    if ((scopeRequired && input.getAssetScopeId() == null)
        || (input.getAssetScopeId() != null && !scope.equals(input.getAssetScopeId()))) {
      throw invalid("asset_scope_id must equal the metastore ID");
    }
    validateLinkSource(page, category, input.getAssetType());
    UUID target = null;
    String url = null;
    switch (input.getAssetType()) {
      case UC_TABLE -> {
        MergeRequestParser.checkAssetReference(input.getAssetId(), "asset_id");
        var reference =
            new SnippetAssetLink()
                .assetType(SnippetAssetType.fromValue(input.getAssetType().getValue()))
                .assetId(input.getAssetId());
        var resolved =
            resolvedTables == null
                ? assets.resolve(session, List.of(reference)).get(input.getAssetId())
                : resolvedTables.get(input.getAssetId());
        if (resolved == null) {
          throw new BaseException(ErrorCode.NOT_FOUND, "Asset not found: " + input.getAssetId());
        }
        target = resolved.id();
      }
      case ACCOUNT_PAGE -> {
        String reference = input.getAssetId();
        if (reference.startsWith(PAGE_PREFIX)) {
          reference = reference.substring(PAGE_PREFIX.length());
        }
        target =
            AssetResolver.uuid(reference).orElseThrow(() -> invalid("asset_id must be a page ID"));
        if (pageId.equals(target)) throw invalid("asset_id cannot name the page itself");
        if (scopeRequired && readablePageIds(session, List.of(target)).isEmpty()) {
          throw new BaseException(ErrorCode.NOT_FOUND, "Page not found");
        }
        PageDAO targetPage = find(session, target);
        requireLinkTargetType(category, targetPage);
      }
      case EXTERNAL_URL -> {
        url = input.getAssetId();
        MergeRequestParser.checkUrl(url);
      }
    }
    return PageAssetLinkDAO.builder()
        .id(UUID.randomUUID())
        .pageId(pageId)
        .category(category)
        .assetType(input.getAssetType().getValue())
        .assetScopeId(scope)
        .assetUuid(target)
        .assetUrl(url)
        .createTime(new Date())
        .build();
  }

  void validateLinkSource(PageDAO page, String category, PageAssetType type) {
    if (Set.of("SOURCE", "RELATED_ASSETS").contains(category)) {
      return;
    }
    String requiredType =
        Set.of("CHILD_RELATIONSHIP_OF", "EQUIVALENT_RELATIONSHIP").contains(category)
            ? "RELATIONSHIP"
            : "CLASS";
    if (!requiredType.equals(page.getPageType())) {
      throw invalid("category " + category + " requires a " + requiredType + " page");
    }
    boolean allowed =
        category.equals("DATA_MAPPING")
            ? type == PageAssetType.UC_TABLE
            : type == PageAssetType.ACCOUNT_PAGE;
    if (!allowed) throw invalid("asset_type is invalid for category " + category);
  }

  /** The page type a PAGE link's category requires of its target, shared with finish. */
  static void requireLinkTargetType(String category, PageDAO target) {
    if (Set.of("CHILD_OF", "EQUIVALENT_TO", "REPLACES").contains(category)
        && !"CLASS".equals(target.getPageType())) {
      throw invalid("asset_id must name a CLASS page");
    }
    if (Set.of("CHILD_RELATIONSHIP_OF", "EQUIVALENT_RELATIONSHIP").contains(category)
        && !"RELATIONSHIP".equals(target.getPageType())) {
      throw invalid("asset_id must name a RELATIONSHIP page");
    }
  }

  private PageAssetLink renderLink(Session session, PageAssetLinkDAO row) {
    return renderLinks(session, List.of(row)).stream()
        .findFirst()
        .orElseThrow(() -> new BaseException(ErrorCode.NOT_FOUND, "Linked asset not found"));
  }

  /** A rendered link and the page it belongs to. */
  record PageLink(UUID pageId, PageAssetLink link) {}

  private List<PageAssetLink> renderLinks(Session session, List<PageAssetLinkDAO> rows) {
    return renderPageLinks(session, rows).stream().map(PageLink::link).toList();
  }

  /**
   * Renders links of any pages in batches, in the order of {@code rows}, for the export and the
   * list alike. A link whose target was dropped is left out.
   */
  List<PageLink> renderPageLinks(Session session, List<PageAssetLinkDAO> rows) {
    Map<String, AssetResolver.ResolvedAsset> tables =
        resolvedAssetsOfType(session, rows, SnippetAssetType.UC_TABLE);
    Set<UUID> pageIds =
        rows.stream()
            .filter(row -> "ASSET_TYPE_ACCOUNT_PAGE".equals(row.getAssetType()))
            .map(PageAssetLinkDAO::getAssetUuid)
            .filter(Objects::nonNull)
            .collect(Collectors.toSet());
    Set<UUID> existingPages =
        pageIds.isEmpty()
            ? Set.of()
            : Set.copyOf(
                session
                    .createSelectionQuery(
                        "select p.id from PageDAO p where p.id in :ids and "
                            + PageFilterQuery.served(),
                        UUID.class)
                    .setParameter("ids", pageIds)
                    .getResultList());
    List<PageLink> rendered = new ArrayList<>();
    for (PageAssetLinkDAO row : rows) {
      String type = row.getAssetType();
      String target = row.getAssetUrl();
      if ("ASSET_TYPE_UC_TABLE".equals(type)) {
        String id = row.getAssetUuid() == null ? null : row.getAssetUuid().toString();
        var resolved = tables.get(id);
        if (resolved == null) continue;
        target = resolved.fullName();
      } else if ("ASSET_TYPE_ACCOUNT_PAGE".equals(type)) {
        if (!existingPages.contains(row.getAssetUuid())) continue;
        target = row.getAssetUuid().toString();
      } else if (!"ASSET_TYPE_EXTERNAL_URL".equals(type)) {
        continue;
      }
      rendered.add(new PageLink(row.getPageId(), renderLink(row, target)));
    }
    return rendered;
  }

  private static PageAssetLink renderLink(PageAssetLinkDAO row, String target) {
    return new PageAssetLink()
        .name(
            PAGE_PREFIX
                + row.getPageId()
                + "/asset-link-categories/"
                + row.getCategory()
                + "/asset-links/"
                + row.getId())
        .assetType(PageAssetType.fromValue(row.getAssetType()))
        .assetScopeId(row.getAssetScopeId())
        .assetId(target)
        .createTime(row.getCreateTime().toInstant().atOffset(ZoneOffset.UTC));
  }

  private static String scope(String operation, String filter) {
    return KnowledgePageToken.scope(
        String.valueOf(IdentityUtils.findPrincipalEmailAddress()), operation, filter);
  }

  private static int offset(Optional<String> pageToken, String scope) {
    if (pageToken.isEmpty()) return 0;
    List<String> values = KnowledgePageToken.decode(pageToken.get(), scope);
    if (values.size() != 1 || !values.get(0).matches("[0-9]{1,9}")) {
      throw invalid("Invalid page token");
    }
    return Integer.parseInt(values.get(0));
  }

  private static String token(String scope, int offset) {
    return KnowledgePageToken.encode(scope, List.of(String.valueOf(offset)));
  }

  private <T> T read(TransactionManager.DatabaseOperation<T> op, String message) {
    return TransactionManager.executeWithTransaction(sessions, op, message, true);
  }

  private <T> T write(TransactionManager.DatabaseOperation<T> op, String message) {
    return write(op, message, null);
  }

  private <T> T write(TransactionManager.DatabaseOperation<T> op, String message, UUID pageId) {
    return write(op, message, pageId, null);
  }

  private <T> T write(
      TransactionManager.DatabaseOperation<T> op, String message, UUID pageId, String displayName) {
    try {
      return TransactionManager.executeWithTransaction(
          sessions, op, message, false, Optional.of(Connection.TRANSACTION_READ_COMMITTED));
    } catch (BaseException error) {
      // A source delete or finish can remove a synced page after this transaction read it.
      // Recheck in a fresh transaction after rollback; an extant page or unrelated error is not
      // 404.
      if (pageId != null
          && error.getErrorCode() == ErrorCode.INTERNAL
          && isStalePageUpdate(error, pageId)
          && read(session -> session.find(PageDAO.class, pageId) == null, "Failed to check page")) {
        throw notFound(pageId.toString());
      }
      if (isPublishedNameConflict(error)) {
        String name = publishedNameOfViolation(error);
        if (name == null) name = displayName;
        if (name == null && pageId != null) {
          name =
              read(
                  session -> {
                    PageDAO page = session.find(PageDAO.class, pageId);
                    return page == null ? null : page.getDisplayName();
                  },
                  "Failed to check page name");
        }
        throw publishedNameConflict(name, error);
      }
      throw error;
    }
  }

  /** Recognizes only a stale page update, not a generic lock failure or failed cleanup. */
  private static boolean isStalePageUpdate(Throwable error, UUID pageId) {
    boolean stale = false;
    boolean optimistic = false;
    boolean lockFailure = false;
    boolean h2ConcurrentUpdate = false;
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      // A 404 must not hide a failed rollback or session close.
      if (cause.getSuppressed().length != 0) return false;
      if (cause instanceof StaleObjectStateException object) {
        if (!PageDAO.class.getName().equals(object.getEntityName())
            || !pageId.equals(object.getIdentifier())) return false;
        stale = true;
      } else if (cause instanceof StaleStateException) {
        stale = true;
      }
      if (cause instanceof OptimisticLockException exception) {
        Object entity = exception.getEntity();
        if (entity != null && (!(entity instanceof PageDAO page) || !pageId.equals(page.getId()))) {
          return false;
        }
        optimistic = true;
      }
      if (cause instanceof LockAcquisitionException) lockFailure = true;
      // H2's CONCURRENT_UPDATE_1 reports its affected table and vendor code 90131.
      if (cause instanceof SQLException sql
          && sql.getClass().getName().startsWith("org.h2.")
          && sql.getErrorCode() == 90131
          && sql.getMessage() != null
          && sql.getMessage().toLowerCase(Locale.ROOT).contains("uc_pages")) {
        h2ConcurrentUpdate = true;
      }
    }
    return stale || h2ConcurrentUpdate || (optimistic && !lockFailure);
  }
}
