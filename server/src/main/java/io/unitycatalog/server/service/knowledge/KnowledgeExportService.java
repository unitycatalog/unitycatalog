package io.unitycatalog.server.service.knowledge;

import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.ResponseHeaders;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Param;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.DomainRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.knowledge.KnowledgeExportRepository;
import io.unitycatalog.server.persist.knowledge.KnowledgeExportRepository.ExportPage;
import io.unitycatalog.server.persist.knowledge.KnowledgeExportRepository.Kind;
import io.unitycatalog.server.persist.knowledge.KnowledgeExportRepository.Line;
import io.unitycatalog.server.persist.knowledge.KnowledgeExportRepository.Position;
import io.unitycatalog.server.persist.knowledge.PageFilterQuery;
import io.unitycatalog.server.persist.knowledge.PageRepository;
import io.unitycatalog.server.service.AuthorizedService;
import io.unitycatalog.server.service.UnityCatalogRestService;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.hibernate.Session;

/** Serves paged Turtle exports, restricted to admins when authorization is enabled. */
public class KnowledgeExportService extends AuthorizedService implements UnityCatalogRestService {
  private static final String FORMAT = "TURTLE";
  private static final String SCOPE = "exportKnowledge";
  private static final Set<String> FILTER_FIELDS = Set.of("domain", "page_type");
  private final KnowledgeExportRepository exportRepository;
  private final Repositories repositories;
  private final PageRepository pageRepository;
  private final KnowledgeReadFilter readFilter;
  private final int pageSize;

  public KnowledgeExportService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties) {
    this(
        authorizer,
        repositories,
        serverProperties,
        new KnowledgeReadFilter(authorizer, repositories, serverProperties));
  }

  public KnowledgeExportService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties,
      KnowledgeReadFilter readFilter) {
    super(authorizer, repositories, serverProperties);
    this.exportRepository = repositories.getKnowledgeExportRepository();
    this.repositories = repositories;
    this.pageRepository = repositories.getPageRepository();
    this.readFilter = readFilter;
    this.pageSize = serverProperties.getKnowledgeExportPageSize();
  }

  @Get("/export")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse exportKnowledge(
      @Param("filter") Optional<String> filter,
      @Param("page_token") Optional<String> pageToken,
      @Param("format") Optional<String> format) {
    // Records the caller's admin status for the repositories that render draft domains.
    if (!isMetastoreAdmin()) throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
    String selectedFormat = format.orElse(FORMAT);
    if (!FORMAT.equals(selectedFormat)) throw invalid("format must be TURTLE");
    Map<String, String> fields = KnowledgeFilter.parse(filter.orElse(null), FILTER_FIELDS);
    PageFilterQuery.validatePageType(fields.get("page_type"));
    String scope =
        KnowledgePageToken.scope(
            String.valueOf(IdentityUtils.findPrincipalEmailAddress()),
            SCOPE,
            new TreeMap<>(fields).toString(),
            selectedFormat);
    Optional<Position> start = pageToken.map(token -> position(token, scope));
    ExportPage page =
        exportRepository.page(fields, pageSize, start, this::readable, readFilter, true);
    String base = serverProperties.get(Property.KNOWLEDGE_IRI_BASE);
    if (base == null || base.isBlank()) base = "urn:unitycatalog:{metastore_id}:";
    if (base.contains("{metastore_id}")) {
      base =
          base.replace(
              "{metastore_id}", repositories.getMetastoreRepository().getMetastoreId().toString());
    }
    String next = page.next().map(position -> token(scope, position)).orElse(null);
    String body =
        new KnowledgeTurtle(base, page.assets())
            .render(page.lines().stream().map(this::lineOf).toList(), next);
    return HttpResponse.of(
        ResponseHeaders.of(HttpStatus.OK, HttpHeaderNames.CONTENT_TYPE, "text/turtle"),
        HttpData.ofUtf8(body));
  }

  /** Applies domain and page-link visibility; the page query applies the page read rule. */
  private Set<UUID> readable(Session session, Kind kind, Collection<UUID> ids) {
    return switch (kind) {
      case DOMAIN -> DomainRepository.readableIds(session, ids);
      // The page query already applies the page read rule.
      case PAGE -> new HashSet<>(ids);
      case ASSET_LINK -> pageRepository.readableLinkIds(session, ids, readFilter);
    };
  }

  private String lineOf(Line line) {
    return KnowledgeJson.line(line.key(), line.value());
  }

  private static String token(String scope, Position position) {
    return KnowledgePageToken.encode(
        scope, List.of(position.kind().name(), position.id().toString()));
  }

  /** Decodes a page token into the record to resume after. */
  private static Position position(String token, String scope) {
    List<String> parts = KnowledgePageToken.decode(token, scope);
    if (parts.size() != 2) {
      throw invalidToken();
    }
    try {
      Kind kind = Kind.valueOf(parts.get(0));
      if (kind == Kind.ASSET_LINK) throw invalidToken();
      return new Position(kind, UUID.fromString(parts.get(1)));
    } catch (IllegalArgumentException e) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page token", e);
    }
  }

  private static BaseException invalidToken() {
    return new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page token");
  }

  private static BaseException invalid(String message) {
    return new BaseException(ErrorCode.INVALID_ARGUMENT, message);
  }
}
