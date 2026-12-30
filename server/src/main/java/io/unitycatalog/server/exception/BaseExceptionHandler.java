package io.unitycatalog.server.exception;

import com.auth0.jwt.exceptions.JWTVerificationException;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.ExceptionHandlerFunction;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base exception handler that normalizes all exceptions to {@link BaseException} before delegating
 * to subclass-specific response formatting via {@link #createErrorResponse(BaseException)}. It logs
 * each 5xx once, with its cause, and masks the message of every 5xx response except 501 so the
 * exception's own text never reaches the caller. A subclass that answers with a different status
 * overrides {@link #httpStatus}.
 */
public abstract class BaseExceptionHandler implements ExceptionHandlerFunction {

  private static final Logger LOGGER = LoggerFactory.getLogger(BaseExceptionHandler.class);

  /** The message sent to the caller for any 5xx response except 501. */
  public static final String INTERNAL_ERROR_MESSAGE = "Internal server error";

  @Setter
  @Getter(AccessLevel.PROTECTED)
  private static volatile boolean includeStackTrace = false;

  @Override
  public HttpResponse handleException(ServiceRequestContext ctx, HttpRequest req, Throwable cause) {
    BaseException exception = toBaseException(cause);
    logIfServerError(ctx, httpStatus(exception), cause);
    return createErrorResponse(maskServerError(exception));
  }

  /**
   * Replaces the detail of a 5xx exception (except 501) with {@link #INTERNAL_ERROR_MESSAGE} so
   * no internal message reaches the caller. The full cause stays in the server log, which {@link
   * #logIfServerError} writes before this mask is applied.
   */
  protected BaseException maskServerError(BaseException exception) {
    HttpStatus status = httpStatus(exception);
    if (!status.isServerError()
        || status == HttpStatus.NOT_IMPLEMENTED) {
      return exception;
    }
    BaseException masked =
        new BaseException(exception.getErrorCode(), INTERNAL_ERROR_MESSAGE, exception);
    masked.setStackTrace(getRelevantStackTrace(exception));
    return masked;
  }

  protected abstract HttpResponse createErrorResponse(BaseException exception);

  /** The status {@link #createErrorResponse} answers {@code exception} with. */
  protected HttpStatus httpStatus(BaseException exception) {
    return exception.getErrorCode().getHttpStatus();
  }

  /** Logs a 5xx once, with its cause. */
  protected static void logIfServerError(
      ServiceRequestContext ctx, HttpStatus status, Throwable cause) {
    if (!status.isServerError()) {
      return;
    }
    // Unlike push(), replace() doesn't throw when another request's context is current.
    try (SafeCloseable ignored = ctx.replace()) {
      LOGGER.error("Request failed", cause);
    }
  }

  /**
   * Wraps a non-BaseException into a BaseException with an empty stack trace. The empty trace
   * signals {@link #getRelevantStackTrace} to use the original cause's trace instead.
   */
  protected static BaseException wrapException(ErrorCode errorCode, Throwable cause) {
    String message = cause.getMessage() != null ? cause.getMessage() : cause.getClass().getName();
    return wrapException(errorCode, message, cause);
  }

  protected static BaseException wrapException(
      ErrorCode errorCode, String message, Throwable cause) {
    BaseException ex = new BaseException(errorCode, message, cause);
    // Clear the meaningless stack trace so that getRelevantStackTrace will use stack trace of
    // cause instead.
    ex.setStackTrace(new StackTraceElement[0]);
    return ex;
  }

  /**
   * Returns the most useful stack trace for error responses. For direct BaseExceptions (thrown by
   * application code), returns their own trace. For wrappers created by {@link #wrapException}
   * (empty trace), returns the original cause's trace.
   */
  protected static StackTraceElement[] getRelevantStackTrace(BaseException exception) {
    if (exception.getStackTrace().length == 0 && exception.getCause() != null) {
      return exception.getCause().getStackTrace();
    }
    return exception.getStackTrace();
  }

  /**
   * Normalizes any Throwable to a BaseException. Subclasses can override to handle additional
   * exception types (e.g., Iceberg-specific exceptions) before falling back to {@code super}.
   */
  protected BaseException toBaseException(Throwable cause) {
    if (cause instanceof BaseException be) {
      return be;
    }
    if (StorageExceptions.isStorageFailure(cause)) {
      return StorageExceptions.toGeneralError(cause);
    }
    if (cause instanceof JWTVerificationException) {
      // Use a generic message to avoid leaking JWT verification details to the client
      return wrapException(ErrorCode.UNAUTHENTICATED, "Invalid access token.", cause);
    }
    if (cause instanceof IllegalArgumentException) {
      return wrapException(ErrorCode.INVALID_ARGUMENT, cause);
    }
    return wrapException(ErrorCode.INTERNAL, cause);
  }
}
