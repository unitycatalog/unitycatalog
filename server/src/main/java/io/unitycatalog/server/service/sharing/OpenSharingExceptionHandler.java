package io.unitycatalog.server.service.sharing;

import com.auth0.jwt.exceptions.JWTVerificationException;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.ExceptionHandlerFunction;
import io.opensharing.http.ApiException;
import io.opensharing.http.ApiExceptionHandler;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.util.concurrent.CompletionException;

/**
 * Renders failures with one of OpenSharing's own handlers: on the provider routes, as OpenSharing's
 * {@code {errorCode, message}} body. A failure UC raises itself, such as an authentication or
 * authorization rejection, keeps its status.
 */
final class OpenSharingExceptionHandler implements ExceptionHandlerFunction {

  private final ExceptionHandlerFunction openSharing;

  /** Renders failures in the format of OpenSharing's provider API. */
  OpenSharingExceptionHandler() {
    this(new ApiExceptionHandler());
  }

  /** Renders failures with {@code openSharing}, the handler of another OpenSharing API. */
  OpenSharingExceptionHandler(ExceptionHandlerFunction openSharing) {
    this.openSharing = openSharing;
  }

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
   * where OpenSharing has none. A server error other than UNAVAILABLE stays as it is, so
   * OpenSharing's handler logs it and keeps its message from the caller.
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
      default ->
          status < 500 || uc.getErrorCode() == ErrorCode.UNAVAILABLE
              ? new ApiException(status, uc.getErrorCode().name(), message)
              : uc;
    };
  }
}
