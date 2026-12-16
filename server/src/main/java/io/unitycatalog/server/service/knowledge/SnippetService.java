package io.unitycatalog.server.service.knowledge;

import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Param;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.knowledge.SnippetRepository;
import io.unitycatalog.server.service.AuthorizedService;
import io.unitycatalog.server.service.UnityCatalogRestService;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Serves the snippets that knowledge sources produce. */
public class SnippetService extends AuthorizedService implements UnityCatalogRestService {
  private static final int DEFAULT_PAGE_SIZE = 50;
  private static final int MAX_PAGE_SIZE = 100;
  private static final Set<String> FILTER_FIELDS = Set.of("table", "source", "domain");

  private final SnippetRepository snippetRepository;
  private final KnowledgeReadFilter readFilter;

  public SnippetService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties,
      KnowledgeReadFilter readFilter) {
    super(authorizer, repositories, serverProperties);
    this.snippetRepository = repositories.getSnippetRepository();
    this.readFilter = readFilter;
  }

  @Get("/snippets/{snippet_id}")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse getSnippet(@Param("snippet_id") String snippetId) {
    requireAdmin();
    UUID id = parseSnippetId(snippetId);
    // A snippet the caller can't read is NOT_FOUND, the same as a missing one.
    if (!readFilter.canRead(id)) {
      throw SnippetRepository.notFound(snippetId);
    }
    return HttpResponse.ofJson(snippetRepository.get(id));
  }

  @Get("/snippets")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse listSnippets(
      @Param("page_size") Optional<Integer> pageSize,
      @Param("page_token") Optional<String> pageToken,
      @Param("filter") Optional<String> filter) {
    requireAdmin();
    Map<String, String> filters = KnowledgeFilter.parse(filter.orElse(null), FILTER_FIELDS);
    int size = KnowledgePageToken.pageSize(pageSize.orElse(null), MAX_PAGE_SIZE, DEFAULT_PAGE_SIZE);
    return HttpResponse.ofJson(snippetRepository.list(filters, size, pageToken, readFilter));
  }

  private void requireAdmin() {
    if (!isMetastoreAdmin()) throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
  }

  /** A malformed id is reported as not found, the same as an unknown one. */
  private static UUID parseSnippetId(String snippetId) {
    try {
      return UUID.fromString(snippetId);
    } catch (IllegalArgumentException e) {
      throw SnippetRepository.notFound(snippetId);
    }
  }
}
