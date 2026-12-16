package io.unitycatalog.server.service.knowledge;

import static io.unitycatalog.server.utils.TestUtils.assertHttpApiException;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import lombok.SneakyThrows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Verifies the metastore-admin boundary on the knowledge REST endpoints. */
public class KnowledgeAdminBoundaryTest extends SdkAccessControlBaseCRUDTest {
  private static final String API = "/api/2.1/unity-catalog/knowledge";
  private static final ObjectMapper JSON = new ObjectMapper();
  private ServerConfig reader;

  @Override
  @BeforeEach
  @SneakyThrows
  public void setUp() {
    super.setUp();
    createTestUser("reader@localhost", "Reader");
    reader = createTestUserServerConfig("reader@localhost");
  }

  @Test
  @SneakyThrows
  void source_endpoints_deny_non_admins() {
    HttpResponse<String> created =
        request(adminConfig, "POST", "/sources", "{\"display_name\":\"Test source\"}");
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    String source = "/" + JSON.readTree(created.body()).path("name").asText();
    assertThat(source).startsWith("/sources/");
    HttpResponse<String> started = request(adminConfig, "POST", source + "/runs", "{}");
    assertThat(started.statusCode()).as(started.body()).isEqualTo(200);
    String runId = JSON.readTree(started.body()).path("run_id").asText();
    assertThat(runId).isNotBlank();

    List<Request> denied =
        List.of(
            new Request("POST", "/sources", "{\"display_name\":\"Other\"}"),
            new Request("GET", "/sources", null),
            new Request("GET", source, null),
            new Request(
                "PATCH", source + "?update_mask=display_name", "{\"display_name\":\"Other\"}"),
            new Request("DELETE", source, null),
            new Request("POST", source + "/runs", "{}"),
            new Request("POST", source + "/merge", "{\"run_id\":\"" + runId + "\",\"items\":[]}"),
            new Request("POST", source + "/runs/" + runId + "/finish", "{}"));
    for (Request r : denied) {
      HttpResponse<String> response = request(reader, r.method(), r.path(), r.body());
      assertThat(response.statusCode())
          .as(r.method() + " " + r.path() + ": " + response.body())
          .isEqualTo(403);
      assertHttpApiException(response, ErrorCode.PERMISSION_DENIED);
    }
    assertThat(request(adminConfig, "GET", source, null).statusCode()).isEqualTo(200);
  }

  @Test
  @SneakyThrows
  void snippets_and_export_deny_non_admins() {
    String missingSnippet = "/snippets/" + UUID.randomUUID();
    for (String path : List.of("/snippets", missingSnippet, "/export?format=TURTLE")) {
      HttpResponse<String> response = request(reader, "GET", path, null);
      assertThat(response.statusCode()).as(path + ": " + response.body()).isEqualTo(403);
      assertHttpApiException(response, ErrorCode.PERMISSION_DENIED);
    }
    assertThat(request(adminConfig, "GET", "/snippets", null).statusCode()).isEqualTo(200);
    assertThat(request(adminConfig, "GET", missingSnippet, null).statusCode()).isEqualTo(404);
    assertThat(request(adminConfig, "GET", "/export?format=TURTLE", null).statusCode())
        .isEqualTo(200);
  }

  @Test
  @SneakyThrows
  void search_rest_route_is_absent() {
    HttpResponse<String> response = request(adminConfig, "POST", "/search", "{\"query\":\"test\"}");
    assertThat(response.statusCode()).as(response.body()).isIn(404, 405);
  }

  @Test
  @SneakyThrows
  void unsupported_method_preserves_routing_status() {
    HttpResponse<String> response = request(adminConfig, "POST", "/snippets", "{}");
    assertThat(response.statusCode()).as(response.body()).isEqualTo(405);
  }

  private record Request(String method, String path, String body) {}

  private static HttpResponse<String> request(
      ServerConfig config, String method, String path, String body) throws Exception {
    return TestUtils.sendRaw(config, method, API + path, Optional.ofNullable(body));
  }
}
