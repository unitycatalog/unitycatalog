package io.unitycatalog.server.exception;

import static io.unitycatalog.server.delta.model.DeltaErrorType.ALREADY_EXISTS_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.BAD_REQUEST_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.COMMIT_STATE_UNKNOWN_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.COMMIT_VERSION_CONFLICT_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.INTERNAL_SERVER_ERROR_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.INVALID_PARAMETER_VALUE_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.NOT_AUTHORIZED_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.NOT_FOUND_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.NOT_IMPLEMENTED_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.NO_SUCH_CATALOG_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.NO_SUCH_SCHEMA_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.NO_SUCH_TABLE_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.PERMISSION_DENIED_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.RESOURCE_EXHAUSTED_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.SERVICE_UNAVAILABLE_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.UNSUPPORTED_TABLE_FORMAT_EXCEPTION;
import static io.unitycatalog.server.delta.model.DeltaErrorType.UPDATE_REQUIREMENT_CONFLICT_EXCEPTION;
import static io.unitycatalog.server.exception.BaseExceptionHandler.INTERNAL_ERROR_MESSAGE;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.unboundid.scim2.common.exceptions.ServerErrorException;
import io.unitycatalog.server.delta.model.DeltaErrorType;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.exceptions.ServiceFailureException;
import org.apache.iceberg.exceptions.ServiceUnavailableException;
import org.apache.iceberg.exceptions.UnprocessableEntityException;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ErrorResponseParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import software.amazon.awssdk.core.exception.SdkClientException;

/**
 * Pins the response each API sends for every {@link ErrorCode}, so a change to a status or an error
 * type on any of them shows up here. The switch in {@link #expectedResponses} is exhaustive, so a
 * new error code does not compile until its responses are written down.
 */
public class ErrorCodeTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** The status and error type that the UC REST, Iceberg REST and Delta APIs report for a code. */
  private record Responses(
      int ucStatus,
      int icebergStatus,
      Class<? extends Exception> icebergType,
      int deltaStatus,
      DeltaErrorType deltaType) {}

  private static Responses expectedResponses(ErrorCode errorCode) {
    return switch (errorCode) {
      case INVALID_ARGUMENT, FAILED_PRECONDITION ->
          new Responses(
              400, 400, BadRequestException.class, 400, INVALID_PARAMETER_VALUE_EXCEPTION);
      case UNSUPPORTED_TABLE_FORMAT ->
          new Responses(
              400, 400, BadRequestException.class, 400, UNSUPPORTED_TABLE_FORMAT_EXCEPTION);
      case OUT_OF_RANGE ->
          new Responses(400, 400, BadRequestException.class, 400, BAD_REQUEST_EXCEPTION);
      case NOT_FOUND -> new Responses(404, 404, NotFoundException.class, 404, NOT_FOUND_EXCEPTION);
      case CATALOG_NOT_FOUND ->
          new Responses(404, 404, NoSuchNamespaceException.class, 404, NO_SUCH_CATALOG_EXCEPTION);
      case SCHEMA_NOT_FOUND ->
          new Responses(404, 404, NoSuchNamespaceException.class, 404, NO_SUCH_SCHEMA_EXCEPTION);
      case TABLE_NOT_FOUND ->
          new Responses(404, 404, NoSuchTableException.class, 404, NO_SUCH_TABLE_EXCEPTION);
      case ALREADY_EXISTS ->
          new Responses(409, 409, AlreadyExistsException.class, 409, ALREADY_EXISTS_EXCEPTION);
      // The legacy already-exists codes answer 400 on UC REST for backward compatibility. Iceberg
      // REST reports the two it can raise, schema and table, as a 409 conflict.
      case RESOURCE_ALREADY_EXISTS,
          CATALOG_ALREADY_EXISTS,
          STORAGE_CREDENTIAL_ALREADY_EXISTS,
          EXTERNAL_LOCATION_ALREADY_EXISTS ->
          new Responses(400, 400, AlreadyExistsException.class, 409, ALREADY_EXISTS_EXCEPTION);
      case SCHEMA_ALREADY_EXISTS, TABLE_ALREADY_EXISTS ->
          new Responses(400, 409, AlreadyExistsException.class, 409, ALREADY_EXISTS_EXCEPTION);
      case PERMISSION_DENIED ->
          new Responses(403, 403, ForbiddenException.class, 403, PERMISSION_DENIED_EXCEPTION);
      case UNAUTHENTICATED ->
          new Responses(401, 401, NotAuthorizedException.class, 401, NOT_AUTHORIZED_EXCEPTION);
      case RESOURCE_EXHAUSTED ->
          new Responses(429, 429, RESTException.class, 429, RESOURCE_EXHAUSTED_EXCEPTION);
      case ABORTED ->
          new Responses(409, 409, RESTException.class, 409, COMMIT_VERSION_CONFLICT_EXCEPTION);
      case COMMIT_VERSION_CONFLICT ->
          new Responses(
              409, 409, CommitFailedException.class, 409, COMMIT_VERSION_CONFLICT_EXCEPTION);
      case UPDATE_REQUIREMENT_CONFLICT ->
          new Responses(
              409, 409, CommitFailedException.class, 409, UPDATE_REQUIREMENT_CONFLICT_EXCEPTION);
      case UNIMPLEMENTED ->
          new Responses(
              501, 501, UnsupportedOperationException.class, 501, NOT_IMPLEMENTED_EXCEPTION);
      case INTERNAL, DATA_LOSS ->
          new Responses(
              500, 500, ServiceFailureException.class, 500, INTERNAL_SERVER_ERROR_EXCEPTION);
      case COMMIT_STATE_UNKNOWN ->
          new Responses(
              500, 500, ServiceFailureException.class, 500, COMMIT_STATE_UNKNOWN_EXCEPTION);
      case UNAVAILABLE ->
          new Responses(
              503, 503, ServiceUnavailableException.class, 503, SERVICE_UNAVAILABLE_EXCEPTION);
      // Iceberg REST answers 422 for a request it understood but cannot carry out. The Delta API
      // has no 422, so it reports such a request as a bad one.
      case UNPROCESSABLE_ENTITY ->
          new Responses(
              422, 422, UnprocessableEntityException.class, 400, INVALID_PARAMETER_VALUE_EXCEPTION);
    };
  }

  @ParameterizedTest
  @EnumSource(ErrorCode.class)
  public void everyApiReportsTheErrorCode(ErrorCode errorCode) throws Exception {
    Responses expected = expectedResponses(errorCode);
    BaseException exception = new BaseException(errorCode, "error message");
    boolean masked =
        errorCode.getHttpStatus().isServerError() && errorCode != ErrorCode.UNIMPLEMENTED;
    String expectedMessage = masked ? INTERNAL_ERROR_MESSAGE : "error message";

    AggregatedHttpResponse uc = errorResponse(GlobalExceptionHandler.INSTANCE, exception);
    assertThat(uc.status().code()).isEqualTo(expected.ucStatus());
    assertThat(MAPPER.readTree(uc.contentUtf8()).path("error_code").asText())
        .isEqualTo(errorCode.name());
    assertThat(MAPPER.readTree(uc.contentUtf8()).path("message").asText())
        .isEqualTo(expectedMessage);
    if (masked) {
      assertThat(uc.contentUtf8()).doesNotContain("error message");
    }

    AggregatedHttpResponse iceberg = errorResponse(IcebergRestExceptionHandler.INSTANCE, exception);
    ErrorResponse icebergError = ErrorResponseParser.fromJson(iceberg.contentUtf8());
    assertThat(iceberg.status().code()).isEqualTo(expected.icebergStatus());
    assertThat(icebergError.code()).isEqualTo(expected.icebergStatus());
    assertThat(icebergError.type()).isEqualTo(expected.icebergType().getSimpleName());
    assertThat(icebergError.message()).isEqualTo(expectedMessage);
    if (masked) {
      assertThat(iceberg.contentUtf8()).doesNotContain("error message");
    }

    AggregatedHttpResponse delta = errorResponse(DeltaApiExceptionHandler.INSTANCE, exception);
    JsonNode deltaError = MAPPER.readTree(delta.contentUtf8()).path("error");
    assertThat(delta.status().code()).isEqualTo(expected.deltaStatus());
    assertThat(deltaError.path("code").asInt()).isEqualTo(expected.deltaStatus());
    assertThat(deltaError.path("type").asText()).isEqualTo(expected.deltaType().getValue());
    assertThat(deltaError.path("message").asText()).isEqualTo(expectedMessage);
    if (masked) {
      assertThat(delta.contentUtf8()).doesNotContain("error message");
    }
  }

  @Test
  public void everyApiReportsStorageFailuresAsAGeneralError() throws Exception {
    SdkClientException storage = SdkClientException.create("Connect to storage.example.com failed");
    for (Throwable failure :
        List.of(
            storage,
            new UncheckedIOException(new IOException("read failed", storage)),
            // Would be INVALID_ARGUMENT without the storage failure in its causes.
            new IllegalArgumentException("bad location", storage))) {
      for (BaseExceptionHandler handler :
          List.of(
              GlobalExceptionHandler.INSTANCE,
              IcebergRestExceptionHandler.INSTANCE,
              DeltaApiExceptionHandler.INSTANCE)) {
        AggregatedHttpResponse response = errorResponse(handler, failure);
        assertThat(response.status().code()).isEqualTo(500);
        assertThat(response.contentUtf8())
            .contains(INTERNAL_ERROR_MESSAGE)
            .doesNotContain("storage.example.com");
      }
    }
    // An error the server already chose is reported as it is, whatever its cause.
    BaseException chosen = new BaseException(ErrorCode.NOT_FOUND, "Table not found", storage);
    assertThat(errorResponse(GlobalExceptionHandler.INSTANCE, chosen).status().code())
        .isEqualTo(404);
    assertThat(StorageExceptions.isStorageFailure(new RuntimeException(chosen))).isFalse();
  }

  @Test
  public void scim5xxDetailIsMasked() {
    Scim2RuntimeException scimError =
        new Scim2RuntimeException(new ServerErrorException("db down"));
    AggregatedHttpResponse response = errorResponse(GlobalExceptionHandler.INSTANCE, scimError);
    assertThat(response.status().code()).isEqualTo(500);
    assertThat(response.contentUtf8())
        .contains(INTERNAL_ERROR_MESSAGE)
        .doesNotContain("db down");
  }

  @Test
  public void scimNon5xxErrorKeepsItsDetail() {
    Scim2RuntimeException scimError =
        new Scim2RuntimeException(
            new com.unboundid.scim2.common.exceptions.BadRequestException(
                "Invalid user name"));
    AggregatedHttpResponse response = errorResponse(GlobalExceptionHandler.INSTANCE, scimError);
    assertThat(response.status().code()).isEqualTo(400);
    assertThat(response.contentUtf8()).contains("Invalid user name");
  }

  /** Throws from a named frame so the stack-trace assertion can distinguish it from the mask. */
  private static BaseException throwFromNamedFrame() {
    return new BaseException(ErrorCode.INTERNAL, "secret detail");
  }

  @Test
  public void maskedErrorPreservesOriginalStackTrace() throws Exception {
    GlobalExceptionHandler.INSTANCE.setIncludeStackTrace(true);
    try {
      AggregatedHttpResponse response =
          errorResponse(GlobalExceptionHandler.INSTANCE, throwFromNamedFrame());
      JsonNode json = MAPPER.readTree(response.contentUtf8());
      assertThat(json.path("message").asText()).isEqualTo(INTERNAL_ERROR_MESSAGE);
      assertThat(json.path("stack_trace").asText())
          .contains("throwFromNamedFrame")
          .doesNotContain("maskServerError");
    } finally {
      GlobalExceptionHandler.INSTANCE.setIncludeStackTrace(false);
    }
  }

  @Test
  public void unexpectedExceptionIsMaskedWithAndWithoutStackTrace() throws Exception {
    RuntimeException unexpected = new RuntimeException("jdbc driver internals");

    // UC REST: stack_trace is a string field on the top-level body.
    AggregatedHttpResponse ucOff = errorResponse(GlobalExceptionHandler.INSTANCE, unexpected);
    assertThat(ucOff.status().code()).isEqualTo(500);
    JsonNode ucOffJson = MAPPER.readTree(ucOff.contentUtf8());
    assertThat(ucOffJson.path("message").asText()).isEqualTo(INTERNAL_ERROR_MESSAGE);
    assertThat(ucOffJson.has("stack_trace")).isFalse();
    assertThat(ucOff.contentUtf8()).doesNotContain("jdbc driver internals");

    GlobalExceptionHandler.INSTANCE.setIncludeStackTrace(true);
    try {
      AggregatedHttpResponse ucOn = errorResponse(GlobalExceptionHandler.INSTANCE, unexpected);
      JsonNode ucOnJson = MAPPER.readTree(ucOn.contentUtf8());
      assertThat(ucOnJson.path("message").asText()).isEqualTo(INTERNAL_ERROR_MESSAGE);
      assertThat(ucOnJson.has("stack_trace")).isTrue();
      assertThat(ucOn.contentUtf8()).doesNotContain("jdbc driver internals");
    } finally {
      GlobalExceptionHandler.INSTANCE.setIncludeStackTrace(false);
    }

    // Delta: stack is a list field inside the error object.
    AggregatedHttpResponse deltaOff = errorResponse(DeltaApiExceptionHandler.INSTANCE, unexpected);
    assertThat(deltaOff.status().code()).isEqualTo(500);
    JsonNode deltaOffError = MAPPER.readTree(deltaOff.contentUtf8()).path("error");
    assertThat(deltaOffError.path("message").asText()).isEqualTo(INTERNAL_ERROR_MESSAGE);
    assertThat(deltaOff.contentUtf8()).doesNotContain("jdbc driver internals");

    DeltaApiExceptionHandler.INSTANCE.setIncludeStackTrace(true);
    try {
      AggregatedHttpResponse deltaOn =
          errorResponse(DeltaApiExceptionHandler.INSTANCE, unexpected);
      JsonNode deltaOnError = MAPPER.readTree(deltaOn.contentUtf8()).path("error");
      assertThat(deltaOnError.path("message").asText()).isEqualTo(INTERNAL_ERROR_MESSAGE);
      assertThat(deltaOnError.path("stack").isArray()).isTrue();
      assertThat(deltaOn.contentUtf8()).doesNotContain("jdbc driver internals");
    } finally {
      DeltaApiExceptionHandler.INSTANCE.setIncludeStackTrace(false);
    }
  }

  private static AggregatedHttpResponse errorResponse(
      BaseExceptionHandler handler, Throwable error) {
    HttpRequest request = HttpRequest.of(HttpMethod.GET, "/");
    return handler
        .handleException(ServiceRequestContext.of(request), request, error)
        .aggregate()
        .join();
  }
}
