package io.unitycatalog.server.service.sharing;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.io.IOException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class OpenSharingExceptionHandlerTest {

  private static final ObjectMapper JSON = new ObjectMapper();

  private final OpenSharingExceptionHandler handler = new OpenSharingExceptionHandler();

  @ParameterizedTest
  @CsvSource({
    "INVALID_ARGUMENT, 400, INVALID_PARAMETER_VALUE",
    "UNAUTHENTICATED, 401, UNAUTHENTICATED",
    "PERMISSION_DENIED, 403, PERMISSION_DENIED",
    "NOT_FOUND, 404, RESOURCE_DOES_NOT_EXIST",
    "ABORTED, 409, RESOURCE_CONFLICT",
    "RESOURCE_EXHAUSTED, 429, RESOURCE_EXHAUSTED",
    "UNIMPLEMENTED, 501, NOT_IMPLEMENTED",
    "UNAVAILABLE, 503, UNAVAILABLE",
  })
  public void unityCatalogFailuresKeepTheirStatusAndMessage(
      ErrorCode code, int status, String errorCode) throws IOException {
    AggregatedHttpResponse response = handle(new BaseException(code, "what went wrong"));

    assertThat(response.status().code()).isEqualTo(status);
    JsonNode body = JSON.readTree(response.contentUtf8());
    assertThat(body.path("errorCode").asText()).isEqualTo(errorCode);
    assertThat(body.path("message").asText()).isEqualTo("what went wrong");
  }

  @Test
  public void unityCatalogServerErrorsKeepTheirMessageFromTheCaller() throws IOException {
    AggregatedHttpResponse response =
        handle(new BaseException(ErrorCode.INTERNAL, "jdbc:h2:mem:secret failed"));

    assertThat(response.status().code()).isEqualTo(500);
    JsonNode body = JSON.readTree(response.contentUtf8());
    assertThat(body.path("errorCode").asText()).isEqualTo("INTERNAL_ERROR");
    assertThat(body.path("message").asText()).isEqualTo("internal server error");
  }

  private AggregatedHttpResponse handle(Throwable failure) {
    // OpenSharing's handler reads neither the context nor the request.
    return handler.handleException(null, null, failure).aggregate().join();
  }
}
