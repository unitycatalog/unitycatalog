package io.unitycatalog.server.exception;

import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.unboundid.scim2.common.exceptions.ScimException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Exception handler for the main Unity Catalog REST API. Formats errors as JSON with error_code,
 * message, stack_trace, and google.rpc.ErrorInfo details.
 */
public class GlobalExceptionHandler extends BaseExceptionHandler {

  /** Shared instance; these handlers are stateless. */
  public static final GlobalExceptionHandler INSTANCE = new GlobalExceptionHandler();

  private GlobalExceptionHandler() {}

  @Override
  public HttpResponse handleException(ServiceRequestContext ctx, HttpRequest req, Throwable cause) {
    // SCIM has its own error format, handle before normalization
    if (cause instanceof Scim2RuntimeException) {
      ScimException scimException = (ScimException) cause.getCause();
      HttpStatus status = HttpStatus.valueOf(scimException.getScimError().getStatus());
      logIfServerError(ctx, status, cause);
      return HttpResponse.ofJson(status, scimException.getScimError());
    }
    return super.handleException(ctx, req, cause);
  }

  @Override
  protected HttpResponse createErrorResponse(BaseException exception) {
    Map<String, Object> response = errorBody(exception.getErrorCode(), exception.getErrorMessage());
    if (isIncludeStackTrace()) {
      response.put("stack_trace", Arrays.toString(getRelevantStackTrace(exception)));
    }
    return HttpResponse.ofJson(httpStatus(exception), response);
  }

  /** The body of every error response: the error code, the message, and an ErrorInfo detail. */
  static Map<String, Object> errorBody(ErrorCode errorCode, String message) {
    Map<String, Object> response = new HashMap<>();
    response.put("error_code", errorCode.name());
    response.put("message", message);

    Map<String, Object> details = new HashMap<>();
    details.put("@type", "type.googleapis.com/google.rpc.ErrorInfo");
    details.put("reason", errorCode.name());
    response.put("details", List.of(details));
    return response;
  }
}
