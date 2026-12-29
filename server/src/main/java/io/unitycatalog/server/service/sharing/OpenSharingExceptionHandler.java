package io.unitycatalog.server.service.sharing;

import com.auth0.jwt.exceptions.JWTVerificationException;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.ExceptionHandlerFunction;
import io.opensharing.http.ApiException;
import io.opensharing.http.ApiExceptionHandler;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.BaseExceptionHandler;
import java.util.concurrent.CompletionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Renders every failure on OpenSharing's provider routes as OpenSharing's {@code {errorCode,
 * message}} body. A failure UC raises itself, such as an authentication or authorization rejection,
 * keeps its status.
 */
final class OpenSharingExceptionHandler implements ExceptionHandlerFunction {

  private static final Logger LOGGER = LoggerFactory.getLogger(OpenSharingExceptionHandler.class);

  private final ApiExceptionHandler openSharing = new ApiExceptionHandler();

  @Override
  public HttpResponse handleException(ServiceRequestContext ctx, HttpRequest req, Throwable cause) {
    Throwable failure = cause instanceof CompletionException ? cause.getCause() : cause;
    if (failure instanceof JWTVerificationException) {
      // UC's AuthDecorator throws this for a malformed or unverifiable token.
      failure = ApiException.unauthenticated("Invalid access token.");
    } else if (failure instanceof BaseException uc) {
      failure = openSharingFailure(uc);
    }
    return openSharing.handleException(ctx, req, failure);
  }

  /**
   * UC's failure with its own status and OpenSharing's error code for that status, or UC's code
   * where OpenSharing has none. 5xx messages (except 501) are masked so internal details do not
   * reach the caller; the original cause is logged for 503 since OpenSharing's handler does not
   * log it. Other server errors pass through so OpenSharing's handler logs them.
   */
  private static Throwable openSharingFailure(BaseException uc) {
    int status = uc.getErrorCode().getHttpStatus().code();
    String message = uc.getErrorMessage();
    return switch (status) {
      case 400 -> ApiException.invalidParameter(message);
      case 401 -> ApiException.unauthenticated(message);
      case 403 -> ApiException.permissionDenied(message);
      case 404 -> ApiException.notFound(message);
      case 409 -> ApiException.conflict(message);
      case 501 -> ApiException.notImplemented(message);
      case 503 -> {
        LOGGER.error("OpenSharing request failed", uc);
        yield new ApiException(
            status, uc.getErrorCode().name(), BaseExceptionHandler.INTERNAL_ERROR_MESSAGE);
      }
      default ->
          status < 500 ? new ApiException(status, uc.getErrorCode().name(), message) : uc;
    };
  }
}
