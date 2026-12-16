package io.unitycatalog.server.exception;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.RequestHeaders;
import com.linecorp.armeria.common.annotation.Nullable;
import com.linecorp.armeria.server.ServerErrorHandler;
import com.linecorp.armeria.server.ServiceConfig;
import com.linecorp.armeria.server.ServiceRequestContext;
import lombok.SneakyThrows;

/**
 * Renders the status-only 400 responses Armeria produces before a request reaches a service, such
 * as a request target it rejects as malformed, as the Unity Catalog error body. Without this the
 * client gets plain text ("Status: 400"), not the {@code error_code} document every other error
 * from the API carries.
 *
 * <p>A 400 for a request under the Unity Catalog base path is rendered. Armeria passes no headers
 * for a request target it cannot parse, such as an invalid percent-encoding, so no path is known
 * and that 400 is rendered whatever the path. Service exceptions are left to their own handlers,
 * and every other status, including unrouted 404s and 405s, stays with Armeria or the Iceberg
 * handler.
 */
public final class UnroutedUnityCatalogRequestHandler implements ServerErrorHandler {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final String basePath;

  /**
   * @param basePath the path the Unity Catalog API is served under, e.g. {@code
   *     /api/2.1/unity-catalog/}. A trailing slash is added if it is missing.
   */
  public UnroutedUnityCatalogRequestHandler(String basePath) {
    this.basePath = basePath.endsWith("/") ? basePath : basePath + "/";
  }

  @Nullable
  @Override
  public HttpResponse onServiceException(ServiceRequestContext ctx, Throwable cause) {
    // An exception thrown by a service is rendered by that service's own handler.
    return null;
  }

  @SneakyThrows
  @Nullable
  @Override
  public AggregatedHttpResponse renderStatus(
      @Nullable ServiceRequestContext ctx,
      ServiceConfig config,
      @Nullable RequestHeaders headers,
      HttpStatus status,
      @Nullable String description,
      @Nullable Throwable cause) {
    if (status.code() != HttpStatus.BAD_REQUEST.code() || !isRendered(headers)) {
      return null;
    }
    String message =
        description != null && !description.isEmpty() ? description : status.reasonPhrase();
    return AggregatedHttpResponse.of(
        status,
        MediaType.JSON,
        bodyOf(GlobalExceptionHandler.errorBody(ErrorCode.INVALID_ARGUMENT, message)));
  }

  /**
   * Whether the response is one of ours: a request under the base path, or a request target with no
   * path to match on, which Armeria reports with null headers.
   */
  private boolean isRendered(@Nullable RequestHeaders headers) {
    return headers == null || headers.path().startsWith(basePath);
  }

  @SneakyThrows(JsonProcessingException.class)
  private static String bodyOf(Object body) {
    return MAPPER.writeValueAsString(body);
  }
}
