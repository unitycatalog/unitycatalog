package io.unitycatalog.server.mcp;

import com.linecorp.armeria.common.AggregatedHttpRequest;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.ResponseHeaders;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Post;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.service.UnityCatalogRestService;
import io.unitycatalog.server.utils.VersionUtils;
import java.net.URI;

/** Stateless HTTP transport for the permission-checked ontology tools. */
public class OntologyMcpService implements UnityCatalogRestService {
  private final McpProtocol protocol;
  private final KnowledgeAccess access;

  OntologyMcpService(KnowledgeAccess access) {
    this.access = access;
    this.protocol = new McpProtocol(access, VersionUtils.VERSION);
  }

  /** Handles one JSON-RPC request or notification. */
  @Post("")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse post(AggregatedHttpRequest request) {
    access.recordCallerRole();
    if (!isAllowedOrigin(request)) return HttpResponse.of(HttpStatus.FORBIDDEN);
    return protocol.handle(request.contentUtf8());
  }

  /** Rejects the unsupported server-sent-event transport. */
  @Get("")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse get() {
    return methodNotAllowed();
  }

  /** Rejects session deletion because this endpoint is stateless. */
  @Delete("")
  @AuthorizeExpression(AuthorizeExpressions.GET_RESOURCE_AUTHORIZATION)
  public HttpResponse delete() {
    return methodNotAllowed();
  }

  private static HttpResponse methodNotAllowed() {
    return HttpResponse.of(
        ResponseHeaders.builder(HttpStatus.METHOD_NOT_ALLOWED)
            .add(HttpHeaderNames.ALLOW, "POST")
            .build());
  }

  /** Allows an absent Origin or a syntactically valid loopback Origin. */
  private static boolean isAllowedOrigin(AggregatedHttpRequest request) {
    String origin = request.headers().get(HttpHeaderNames.ORIGIN);
    if (origin == null) return true;
    try {
      URI uri = URI.create(origin);
      String host = uri.getHost();
      if (uri.getScheme() == null
          || host == null
          || uri.getUserInfo() != null
          || uri.getRawQuery() != null
          || uri.getRawFragment() != null
          || (uri.getRawPath() != null && !uri.getRawPath().isEmpty())) return false;
      if (host.equalsIgnoreCase("localhost") || host.equalsIgnoreCase("[::1]")) return true;
      String[] parts = host.split("\\.", -1);
      if (parts.length != 4 || !parts[0].equals("127")) return false;
      for (int i = 1; i < parts.length; i++) {
        if (!parts[i].matches("0|[1-9][0-9]{0,2}") || Integer.parseInt(parts[i]) > 255) {
          return false;
        }
      }
      return true;
    } catch (IllegalArgumentException e) {
      return false;
    }
  }
}
