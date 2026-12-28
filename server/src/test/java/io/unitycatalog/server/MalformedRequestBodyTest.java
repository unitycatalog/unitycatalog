package io.unitycatalog.server;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.RequestHeaders;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.delta.model.DeltaErrorType;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Verifies that malformed request bodies on the UC, AUTH, SCIM, and DELTA surfaces return a fixed
 * client error message without echoing body tokens (such as credential secrets), Jackson parser
 * details, or mapped Java model class names. Also verifies that a database failure returns the
 * repository's fixed message without the SQL or the submitted value. (Iceberg is covered in {@code
 * IcebergRestCatalogTest}.)
 */
public class MalformedRequestBodyTest extends BaseServerTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String CATALOGS_PATH = "/api/2.1/unity-catalog/catalogs";
  private static final String CREDENTIALS_PATH = "/api/2.1/unity-catalog/credentials";
  private static final String CREDENTIAL_PATCH_PATH = CREDENTIALS_PATH + "/test_cred";
  private static final String AUTH_TOKENS_PATH = "/api/1.0/unity-control/auth/tokens";
  private static final String SCIM_USERS_PATH = "/api/1.0/unity-control/scim2/Users";
  private static final String DELTA_TABLES_PATH =
      "/api/2.1/unity-catalog/delta/v1/catalogs/c/schemas/s/tables";

  private static final String MSG_NO_CONTENT = "Malformed request body: no content";
  private static final String MSG_INVALID_JSON = "Malformed request body: not valid JSON";
  private static final String MSG_WRONG_STRUCTURE =
      "Malformed request body: not the structure this endpoint accepts";

  private WebClient client;

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    // BaseServerTest turns stack traces on; keep the production default (off) to check none leak.
    serverProperties.remove(Property.INCLUDE_STACK_TRACE_IN_ERROR.getKey());
  }

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    client = WebClient.builder(serverConfig.getServerUrl()).build();
  }

  private enum Surface {
    UC,
    AUTH,
    SCIM,
    DELTA
  }

  private record Case(
      Surface surface, HttpMethod method, String path, String body, String expectedMessage) {}

  @Test
  public void returnsSafeMessagesForRequestFailures() throws Exception {
    List<Case> cases =
        List.of(
            // Credential create/patch payloads containing secrets (issue #2352)
            new Case(
                Surface.UC,
                HttpMethod.POST,
                CREDENTIALS_PATH,
                "{\"name\":\"c\",\"purpose\":\"STORAGE\","
                    + "\"s3_compatible_access_key\":{\"secret_access_key\":LEAKME123}}",
                MSG_INVALID_JSON),
            new Case(
                Surface.UC,
                HttpMethod.POST,
                CREDENTIALS_PATH,
                "{\"name\":\"c\",\"purpose\":\"STORAGE\","
                    + "\"gcp_service_account_key\":{\"private_key\":LEAKME123}}",
                MSG_INVALID_JSON),
            new Case(
                Surface.UC,
                HttpMethod.POST,
                CREDENTIALS_PATH,
                "{\"name\":\"c\",\"purpose\":\"STORAGE\","
                    + "\"s3_compatible_access_key\":{\"secret_access_key\":\"abc\"LEAKME123\"}}",
                MSG_INVALID_JSON),
            new Case(
                Surface.UC,
                HttpMethod.POST,
                CREDENTIALS_PATH,
                "{\"name\":\"c\",\"purpose\":\"STORAGE\","
                    + "\"s3_compatible_access_key\":{\"secret_access_key\":\"abc\\qLEAKME123\"}}",
                MSG_INVALID_JSON),
            new Case(
                Surface.UC,
                HttpMethod.POST,
                CREDENTIALS_PATH,
                "{\"name\":\"c\",\"purpose\":\"STORAGE\","
                    + "\"gcp_service_account_key\":{\"private_key\":\"LEAKME123\nLINE2\"}}",
                MSG_INVALID_JSON),
            new Case(
                Surface.UC,
                HttpMethod.PATCH,
                CREDENTIAL_PATCH_PATH,
                "{\"s3_compatible_access_key\":{\"secret_access_key\":LEAKME123}}",
                MSG_INVALID_JSON),
            new Case(
                Surface.UC,
                HttpMethod.PATCH,
                CREDENTIAL_PATCH_PATH,
                "{\"gcp_service_account_key\":{\"private_key\":LEAKME123}}",
                MSG_INVALID_JSON),
            new Case(Surface.UC, HttpMethod.POST, CREDENTIALS_PATH, "", MSG_NO_CONTENT),
            new Case(Surface.UC, HttpMethod.POST, CREDENTIALS_PATH, "{", MSG_INVALID_JSON),
            new Case(
                Surface.UC,
                HttpMethod.POST,
                CREDENTIALS_PATH,
                "{\"name\":{\"nested\":1}}",
                MSG_WRONG_STRUCTURE),
            new Case(
                Surface.UC,
                HttpMethod.POST,
                CREDENTIALS_PATH,
                "{\"name\":\"c\",\"purpose\":\"NOT_A_PURPOSE\"}",
                MSG_WRONG_STRUCTURE),
            // AUTH surface (JSON request to /auth/tokens)
            new Case(
                Surface.AUTH,
                HttpMethod.POST,
                AUTH_TOKENS_PATH,
                "{\"grant_type\":LEAKME123}",
                MSG_INVALID_JSON),
            // SCIM surface
            new Case(Surface.SCIM, HttpMethod.POST, SCIM_USERS_PATH, "", MSG_NO_CONTENT),
            new Case(Surface.SCIM, HttpMethod.POST, SCIM_USERS_PATH, "{", MSG_INVALID_JSON),
            new Case(
                Surface.SCIM,
                HttpMethod.POST,
                SCIM_USERS_PATH,
                "{\"userName\":{\"nested\":1}}",
                MSG_WRONG_STRUCTURE),
            // Repeated keys in one object, top-level and nested (the DELTA mapper is separate)
            new Case(
                Surface.UC,
                HttpMethod.POST,
                CATALOGS_PATH,
                "{\"name\":\"first_cat\",\"name\":\"second_cat\"}",
                MSG_INVALID_JSON),
            new Case(
                Surface.UC,
                HttpMethod.POST,
                CATALOGS_PATH,
                "{\"name\":\"c\",\"properties\":{\"k\":\"v1\",\"k\":\"v2\"}}",
                MSG_INVALID_JSON),
            new Case(
                Surface.AUTH,
                HttpMethod.POST,
                AUTH_TOKENS_PATH,
                "{\"grant_type\":\"urn:ietf:params:oauth:grant-type:token-exchange\","
                    + "\"grant_type\":\"urn:ietf:params:oauth:grant-type:token-exchange\"}",
                MSG_INVALID_JSON),
            new Case(
                Surface.SCIM,
                HttpMethod.POST,
                SCIM_USERS_PATH,
                "{\"userName\":\"a\",\"userName\":\"b\"}",
                MSG_INVALID_JSON),
            // DELTA surface
            new Case(Surface.DELTA, HttpMethod.POST, DELTA_TABLES_PATH, "", MSG_NO_CONTENT),
            new Case(Surface.DELTA, HttpMethod.POST, DELTA_TABLES_PATH, "{", MSG_INVALID_JSON),
            new Case(
                Surface.DELTA,
                HttpMethod.POST,
                DELTA_TABLES_PATH,
                "{\"name\":{\"nested\":1}}",
                MSG_WRONG_STRUCTURE));

    for (Case testCase : cases) {
      RequestHeaders headers =
          RequestHeaders.builder()
              .method(testCase.method())
              .path(testCase.path())
              .contentType(MediaType.JSON)
              .build();
      AggregatedHttpResponse resp =
          client.execute(headers, HttpData.ofUtf8(testCase.body())).aggregate().join();

      String content = resp.contentUtf8();
      assertThat(resp.status().code())
          .as("case=%s %s, body=%s", testCase.method(), testCase.path(), content)
          .isEqualTo(400);
      assertThat(content)
          .as("case=%s %s", testCase.method(), testCase.path())
          .doesNotContainIgnoringCase("LEAKME123")
          .doesNotContainIgnoringCase("jackson")
          .doesNotContainIgnoringCase("fasterxml")
          .doesNotContain("io.unitycatalog");

      JsonNode json = MAPPER.readTree(content);
      switch (testCase.surface()) {
        case UC, AUTH, SCIM -> {
          assertThat(json.get("error_code").asText()).isEqualTo("INVALID_ARGUMENT");
          assertThat(json.get("message").asText())
              .as("case=%s %s %s", testCase.method(), testCase.path(), testCase.body())
              .isEqualTo(testCase.expectedMessage());
        }
        case DELTA -> {
          JsonNode error = json.get("error");
          assertThat(error.get("code").asInt()).isEqualTo(400);
          assertThat(error.get("type").asText())
              .isEqualTo(DeltaErrorType.INVALID_PARAMETER_VALUE_EXCEPTION.getValue());
          assertThat(error.get("message").asText()).isEqualTo(testCase.expectedMessage());
        }
      }
    }

    // The repeated-key catalog row persisted neither value.
    for (String name : List.of("first_cat", "second_cat")) {
      assertThat(client.get(CATALOGS_PATH + "/" + name).aggregate().join().status().code())
          .as("catalog %s", name)
          .isEqualTo(404);
    }

    // The same key in different objects stays valid.
    RequestHeaders validHeaders =
        RequestHeaders.builder()
            .method(HttpMethod.POST)
            .path(CATALOGS_PATH)
            .contentType(MediaType.JSON)
            .build();
    AggregatedHttpResponse valid =
        client
            .execute(
                validHeaders,
                HttpData.ofUtf8("{\"name\":\"valid_cat\",\"properties\":{\"name\":\"v\"}}"))
            .aggregate()
            .join();
    assertThat(valid.status().code()).as("body=%s", valid.contentUtf8()).isEqualTo(200);

    checkDatabaseErrorDoesNotLeakSqlOrSubmittedValue();
  }

  private void checkDatabaseErrorDoesNotLeakSqlOrSubmittedValue() {
    String body =
        "{\"name\":\"too_long_comment\",\"comment\":\"LEAKME123" + "x".repeat(300) + "\"}";
    RequestHeaders headers =
        RequestHeaders.builder()
            .method(HttpMethod.POST)
            .path("/api/2.1/unity-catalog/catalogs")
            .contentType(MediaType.JSON)
            .build();

    AggregatedHttpResponse resp = client.execute(headers, HttpData.ofUtf8(body)).aggregate().join();

    assertThat(resp.status().code()).isEqualTo(500);
    assertThat(resp.contentUtf8())
        .contains("\"error_code\":\"INTERNAL\"")
        .contains("\"message\":\"Failed to add catalog\"")
        .doesNotContainIgnoringCase("insert into")
        .doesNotContainIgnoringCase("SQL statement")
        .doesNotContainIgnoringCase("LEAKME123");
  }
}
