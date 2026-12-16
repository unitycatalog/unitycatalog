package io.unitycatalog.server.service.knowledge;

import static io.unitycatalog.server.model.SecurableType.DOMAIN;
import static io.unitycatalog.server.model.SecurableType.METASTORE;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Patch;
import com.linecorp.armeria.server.annotation.Post;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.auth.decorator.UnityAccessEvaluator;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.Page;
import io.unitycatalog.server.model.PageAssetLink;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.knowledge.PageFilterQuery;
import io.unitycatalog.server.persist.knowledge.PageRepository;
import io.unitycatalog.server.service.AuthorizedService;
import io.unitycatalog.server.service.UnityCatalogRestService;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import lombok.SneakyThrows;

/**
 * Serves knowledge pages and page asset links. A page or link the caller may not read is NOT_FOUND,
 * like a missing one. Every handler that reads a page records first whether the caller is a
 * metastore admin, for the page read rule.
 */
public class PageService extends AuthorizedService implements UnityCatalogRestService {
  private static final JsonMapper PAGE_MAPPER =
      JsonMapper.builder().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();
  private static final Set<String> MASK_FIELDS =
      Set.of(
          "display_name",
          "body",
          "synonyms",
          "description",
          "state",
          "owner_ids",
          "domain",
          "datatype",
          "applies_to",
          "data_mapping",
          "column",
          "origin",
          "destination",
          "cardinality",
          "axioms");
  private final PageRepository pages;
  private final KnowledgeReadFilter readFilter;
  private final UnityAccessEvaluator curatorEvaluator;

  public PageService(
      UnityCatalogAuthorizer authorizer, Repositories repositories, ServerProperties properties) {
    this(
        authorizer,
        repositories,
        properties,
        new KnowledgeReadFilter(authorizer, repositories, properties));
  }

  @SneakyThrows
  public PageService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties properties,
      KnowledgeReadFilter readFilter) {
    super(authorizer, repositories, properties);
    this.pages = repositories.getPageRepository();
    this.readFilter = readFilter;
    this.curatorEvaluator =
        new UnityAccessEvaluator(authorizer, properties.isStrictPrivilegeChecksEnabled());
  }

  @Post("/pages")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse createPage(@Param("request_id") Optional<String> requestId, JsonNode input) {
    preparePageReads();
    Page page = pageInput(input);
    String requester = IdentityUtils.findPrincipalEmailAddress();
    PageRepository.PageGate gate =
        (domainId, ownerId, pageState) -> {
          if (!isOwnDraft(pageState, ownerId, requester)) requirePageManager(domainId);
        };
    return KnowledgeJson.response(
        pages.create(page, requestId.map(PageService::requestId), requester, readFilter, gate));
  }

  @Get("/pages")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse listPages(
      @Param("page_size") Optional<Integer> pageSize,
      @Param("page_token") Optional<String> pageToken,
      @Param("filter") Optional<String> filter) {
    var fields =
        KnowledgeFilter.parse(
            filter.orElse(null),
            Set.of("domain", "state", "page_type", "applies_to", "origin", "destination"));
    int size = pageListSize(pageSize);
    preparePageReads();
    return KnowledgeJson.response(pages.list(fields, size, pageToken, readFilter));
  }

  @Get("/pages/{page_id}")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse getPage(@Param("page_id") String pageId) {
    preparePageReads();
    return KnowledgeJson.response(pages.get(pageId(pageId), readFilter));
  }

  @Patch("/pages/{page_id}")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse updatePage(
      @Param("page_id") String pageId,
      @Param("update_mask") Optional<String> updateMask,
      JsonNode input) {
    preparePageReads();
    Page page = pageInput(input);
    Set<String> mask = mask(updateMask);
    String requester = IdentityUtils.findPrincipalEmailAddress();
    PageRepository.PageGate gate =
        (domainId, ownerId, state) -> {
          String targetState =
              mask.contains("state") && page.getState() != null
                  ? page.getState().getValue()
                  : state;
          String targetOwner = targetOwner(page.getOwnerIds(), ownerId, mask);
          // An owner may edit their own draft; publishing or unpublishing it, or handing it to
          // someone else, needs a page manager or domain admin, as does any other edit.
          boolean ownDraftEdit =
              isOwnDraft(state, ownerId, requester)
                  && "DRAFT".equals(targetState)
                  && requester != null
                  && requester.equals(targetOwner);
          if (!ownDraftEdit) requirePageManager(domainId);
        };
    return KnowledgeJson.response(pages.update(pageId(pageId), page, mask, readFilter, gate));
  }

  @Delete("/pages/{page_id}")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deletePage(@Param("page_id") String pageId) {
    preparePageReads();
    String requester = IdentityUtils.findPrincipalEmailAddress();
    pages.delete(
        pageId(pageId),
        (domainId, ownerId, state) -> {
          if (!isOwnDraft(state, ownerId, requester)) requirePageManager(domainId);
        });
    return HttpResponse.ofJson(Map.of());
  }

  @Post("/pages/{page_id}/asset-link-categories/{category}/asset-links")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse createLink(
      @Param("page_id") String pageId, @Param("category") String category, PageAssetLink input) {
    preparePageReads();
    String requester = IdentityUtils.findPrincipalEmailAddress();
    return KnowledgeJson.response(
        pages.createLink(pageId(pageId), category, input, readFilter, editGate(requester)));
  }

  @Get("/pages/{page_id}/asset-link-categories/{category}/asset-links")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse listLinks(
      @Param("page_id") String pageId,
      @Param("category") String category,
      @Param("page_size") Optional<Integer> pageSize,
      @Param("page_token") Optional<String> pageToken) {
    int size = KnowledgePageToken.pageSize(pageSize.orElse(null), 100, 50);
    preparePageReads();
    return KnowledgeJson.response(
        pages.listLinks(pageId(pageId), category, size, pageToken, readFilter));
  }

  @Get("/pages/{page_id}/asset-link-categories/{category}/asset-links/{link_id}")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse getLink(
      @Param("page_id") String pageId,
      @Param("category") String category,
      @Param("link_id") String linkId) {
    preparePageReads();
    return KnowledgeJson.response(
        pages.getLink(pageId(pageId), category, linkId(linkId), readFilter));
  }

  @Delete("/pages/{page_id}/asset-link-categories/{category}/asset-links/{link_id}")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deleteLink(
      @Param("page_id") String pageId,
      @Param("category") String category,
      @Param("link_id") String linkId) {
    preparePageReads();
    String requester = IdentityUtils.findPrincipalEmailAddress();
    pages.deleteLink(pageId(pageId), category, linkId(linkId), editGate(requester));
    return HttpResponse.ofJson(Map.of());
  }

  /** Resolve curator domains before page transactions acquire the metastore row lock. */
  private void preparePageReads() {
    if (isMetastoreAdmin()) return;
    List<UUID> domains = pages.domainIdsForAuthorization();
    UUID principal = userRepository.findPrincipalId();
    Set<UUID> curated = new HashSet<>();
    if (principal != null) {
      long operationStart = IdentityUtils.requestOperationStart();
      for (UUID domain : domains) {
        if (curatorEvaluator.evaluate(
            principal,
            "#authorize(#principal, #domain, MODIFY) || #authorize(#principal, #domain, MANAGE)",
            Map.of(DOMAIN, domain),
            Map.of(),
            operationStart)) {
          curated.add(domain);
        }
      }
    }
    PageFilterQuery.setCuratorDomains(curated);
  }

  /** The gate for a page's links, the same as editing the page: own drafts only without a grant. */
  private PageRepository.PageGate editGate(String requester) {
    return (domainId, ownerId, state) -> {
      if (!isOwnDraft(state, ownerId, requester)) requirePageManager(domainId);
    };
  }

  /** Whether the operation stays inside one person's own draft, which needs no domain grant. */
  private static boolean isOwnDraft(String state, String owner, String requester) {
    return "DRAFT".equals(state) && requester != null && requester.equals(owner);
  }

  private static String targetOwner(List<String> owners, String current, Set<String> mask) {
    return mask.contains("owner_ids") && owners != null && !owners.isEmpty()
        ? owners.get(0)
        : current;
  }

  /** Page manager (MODIFY) or domain admin (MANAGE) on the domain; a metastore admin passes. */
  private void requirePageManager(UUID domainId) {
    if (!canManageDomainPages(domainId)) {
      throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
    }
  }

  /**
   * The page list's length: 1 to 100, 50 when omitted. Unlike the link list, 0 is rejected rather
   * than read as the default.
   */
  private static int pageListSize(Optional<Integer> pageSize) {
    if (pageSize.isPresent() && pageSize.get() == 0) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page size");
    }
    return KnowledgePageToken.pageSize(pageSize.orElse(null), 100, 50);
  }

  private static Page pageInput(JsonNode input) {
    if (input == null || !input.isObject()) throw PageRepository.invalid("page must be an object");
    try {
      return PAGE_MAPPER.treeToValue(input, Page.class);
    } catch (JsonMappingException failure) {
      String field = failure.getPath().isEmpty() ? "page" : failure.getPath().get(0).getFieldName();
      throw PageRepository.invalid((field == null ? "page" : field) + " is invalid");
    } catch (JsonProcessingException failure) {
      throw PageRepository.invalid("page is invalid");
    }
  }

  private static Set<String> mask(Optional<String> mask) {
    if (mask.isEmpty() || mask.get().isBlank()) {
      throw PageRepository.invalid("update_mask is required");
    }
    Set<String> fields = new LinkedHashSet<>();
    for (String field : mask.get().split(",", -1)) {
      String name = field.trim();
      if (!MASK_FIELDS.contains(name)) {
        throw PageRepository.invalid("Invalid update_mask field: " + name);
      }
      fields.add(name);
    }
    return fields;
  }

  private static UUID requestId(String id) {
    try {
      UUID value = canonicalId(id);
      if (value.version() != 4 || value.variant() != 2) throw new IllegalArgumentException();
      return value;
    } catch (IllegalArgumentException e) {
      throw PageRepository.invalid("request_id must be a UUIDv4");
    }
  }

  private static UUID pageId(String id) {
    try {
      return canonicalId(id);
    } catch (IllegalArgumentException e) {
      throw PageRepository.notFound(id);
    }
  }

  private static UUID linkId(String id) {
    try {
      return canonicalId(id);
    } catch (IllegalArgumentException e) {
      throw new BaseException(ErrorCode.NOT_FOUND, "Page asset link not found");
    }
  }

  private static UUID canonicalId(String id) {
    UUID value = UUID.fromString(id);
    if (!value.toString().equalsIgnoreCase(id)) throw new IllegalArgumentException();
    return value;
  }
}
