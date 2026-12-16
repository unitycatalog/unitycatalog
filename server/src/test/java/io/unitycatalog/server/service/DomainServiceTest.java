package io.unitycatalog.server.service;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.utils.ServerProperties;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

public class DomainServiceTest extends BaseServerTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private final TestInfo testInfo;
  private final HttpClient client = HttpClient.newHttpClient();

  DomainServiceTest(TestInfo testInfo) {
    this.testInfo = testInfo;
  }

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    String count =
        testInfo.getTestMethod().orElseThrow().getName().equals("concurrent_creates_respect_limit")
            ? "3"
            : "2";
    serverProperties.setProperty(ServerProperties.Property.DOMAINS_MAX_COUNT.getKey(), count);
  }

  private HttpResponse<String> request(String method, String path, String body) throws Exception {
    HttpRequest request =
        HttpRequest.newBuilder(
                URI.create(serverConfig.getServerUrl() + "/api/2.1/unity-catalog" + path))
            .header("Content-Type", "application/json")
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body))
            .build();
    return client.send(request, HttpResponse.BodyHandlers.ofString());
  }

  private HttpResponse<String> create(String id, String body) throws Exception {
    return request("POST", "/domains" + (id == null ? "" : "?domain_id=" + id), body);
  }

  private HttpResponse<String> create(String id, String key, boolean draft) throws Exception {
    return create(id, "{\"tag_key\":\"" + key + "\",\"draft\":" + draft + "}");
  }

  private void error(HttpResponse<String> response, int status, String code) throws Exception {
    assertThat(response.statusCode()).as(response.body()).isEqualTo(status);
    assertThat(MAPPER.readTree(response.body()).path("error_code").asText()).isEqualTo(code);
  }

  @Test
  public void delete_returns_empty_json() throws Exception {

    assertThat(create("discard", "discard", false).statusCode()).isEqualTo(200);
    HttpResponse<String> response = request("DELETE", "/domains/discard", null);
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.headers().firstValue("Content-Type").orElse(""))
        .startsWith("application/json");
    assertThat(MAPPER.readTree(response.body())).isEqualTo(MAPPER.createObjectNode());
  }

  @Test
  public void create_with_client_id() throws Exception {

    HttpResponse<String> created = create("finance", "finance", false);
    assertThat(created.statusCode()).isEqualTo(200);
    JsonNode body = MAPPER.readTree(created.body());
    assertThat(body.path("name").asText()).isEqualTo("domains/finance");
    assertThat(body.path("domain_id").asText()).isEqualTo("finance");
    assertThat(body.path("effective_draft").asBoolean()).isFalse();
    assertThat(request("GET", "/domains/finance", null).statusCode()).isEqualTo(200);
  }

  @Test
  public void create_server_assigned_id() throws Exception {

    HttpResponse<String> response = create(null, "finance", false);
    assertThat(response.statusCode()).isEqualTo(200);
    String id = MAPPER.readTree(response.body()).path("domain_id").asText();
    assertThat(java.util.UUID.fromString(id)).isNotNull();
    assertThat(request("GET", "/domains/" + id, null).statusCode()).isEqualTo(200);
  }

  @Test
  public void id_regex_rejected() throws Exception {

    for (String id : List.of("Bad", "-abc", "abc-", "a".repeat(64))) {
      error(create(id, "finance", false), 400, "INVALID_ARGUMENT");
    }
  }

  @Test
  public void tag_key_with_slash_rejected() throws Exception {

    error(create("finance", "finance/tax", false), 400, "INVALID_ARGUMENT");
  }

  @Test
  public void taken_id_or_tag_key_is_409() throws Exception {

    assertThat(create("finance", "finance", false).statusCode()).isEqualTo(200);
    error(create("finance", "marketing", false), 409, "ALREADY_EXISTS");
    error(create("marketing", "finance", false), 409, "ALREADY_EXISTS");
  }

  @Test
  public void domain_limit_is_failed_precondition() throws Exception {

    assertThat(create("a", "a", false).statusCode()).isEqualTo(200);
    assertThat(create("b", "b", false).statusCode()).isEqualTo(200);
    error(create("c", "c", false), 400, "FAILED_PRECONDITION");
  }

  @Test
  public void concurrent_creates_respect_limit() throws Exception {

    assertThat(create("a", "a", false).statusCode()).isEqualTo(200);
    assertThat(create("b", "b", false).statusCode()).isEqualTo(200);
    var executor = Executors.newFixedThreadPool(8);
    try {
      CountDownLatch start = new CountDownLatch(1);
      List<Future<HttpResponse<String>>> futures = new ArrayList<>();
      for (String key : List.of("c", "d", "e", "f", "g", "h", "i", "j")) {
        futures.add(
            executor.submit(
                () -> {
                  start.await();
                  return create(key, key, false);
                }));
      }
      start.countDown();
      int successes = 0;
      int failures = 0;
      for (Future<HttpResponse<String>> future : futures) {
        HttpResponse<String> response = future.get(60, TimeUnit.SECONDS);
        if (response.statusCode() == 200) successes++;
        else {
          error(response, 400, "FAILED_PRECONDITION");
          failures++;
        }
      }
      assertThat(successes).isEqualTo(1);
      assertThat(failures).isEqualTo(7);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void taken_id_on_draft_domain_is_409_without_detail() throws Exception {

    assertThat(create("finance", "secret", true).statusCode()).isEqualTo(200);
    HttpResponse<String> response = create("finance", "other", false);
    error(response, 409, "ALREADY_EXISTS");
    assertThat(MAPPER.readTree(response.body()).path("message").asText())
        .isEqualTo("domain_id already exists");
  }

  @Test
  public void effective_draft_equals_draft() throws Exception {

    JsonNode body = MAPPER.readTree(create("finance", "finance", true).body());
    assertThat(body.path("effective_draft").asBoolean()).isTrue();
  }

  @Test
  public void update_mask_rejects_tag_key() throws Exception {

    assertThat(create("finance", "finance", false).statusCode()).isEqualTo(200);
    error(
        request("PATCH", "/domains/finance?update_mask=tag_key", "{\"tag_key\":\"other\"}"),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void subtitle_limit_counts_utf8_bytes() throws Exception {

    assertThat(
            create("a", "{\"tag_key\":\"a\",\"subtitle\":\"" + "a".repeat(280) + "\"}")
                .statusCode())
        .isEqualTo(200);
    error(
        create("b", "{\"tag_key\":\"b\",\"subtitle\":\"" + "é".repeat(281) + "\"}"),
        400,
        "INVALID_ARGUMENT");
    assertThat(
            create("b", "{\"tag_key\":\"b\",\"subtitle\":\"" + "é".repeat(141) + "\"}")
                .statusCode())
        .isEqualTo(200);
  }

  @Test
  public void icon_color_must_be_rrggbb() throws Exception {

    error(
        create("finance", "{\"tag_key\":\"finance\",\"icon\":{\"name\":\"a\",\"color\":\"red\"}}"),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void response_omits_draft() throws Exception {

    JsonNode body = MAPPER.readTree(create("finance", "finance", true).body());
    assertThat(body.has("draft")).isFalse();
    assertThat(body.path("effective_draft").asBoolean()).isTrue();
  }

  @Test
  public void owner_ids_in_update_mask_is_400() throws Exception {

    assertThat(create("finance", "finance", false).statusCode()).isEqualTo(200);
    for (String field : List.of("technical_owner_ids", "business_owner_ids")) {
      error(
          request("PATCH", "/domains/finance?update_mask=" + field, "{}"), 400, "INVALID_ARGUMENT");
    }
  }

  @Test
  public void paging_and_invalid_page_parameters() throws Exception {

    assertThat(create("b", "b", false).statusCode()).isEqualTo(200);
    assertThat(create("a", "a", false).statusCode()).isEqualTo(200);
    JsonNode first = MAPPER.readTree(request("GET", "/domains?page_size=1", null).body());
    assertThat(first.path("domains").get(0).path("domain_id").asText()).isEqualTo("a");
    String token = first.path("next_page_token").asText();
    assertThat(token).isNotEmpty();
    JsonNode second =
        MAPPER.readTree(request("GET", "/domains?page_size=1&page_token=" + token, null).body());
    assertThat(second.path("domains").get(0).path("domain_id").asText()).isEqualTo("b");
    assertThat(second.hasNonNull("next_page_token")).isFalse();
    assertThat(request("GET", "/domains?page_size=101", null).statusCode()).isEqualTo(200);
    for (String path :
        List.of("/domains?page_size=0", "/domains?page_size=1001", "/domains?page_token=!!!")) {
      error(request("GET", path, null), 400, "INVALID_ARGUMENT");
    }
  }

  @Test
  public void page_tokens_are_bound_to_their_list() throws Exception {

    assertThat(create("a", "a", false).statusCode()).isEqualTo(200);
    assertThat(create("b", "b", false).statusCode()).isEqualTo(200);
    assertThat(request("POST", "/knowledge/sources", "{\"display_name\":\"one\"}").statusCode())
        .isEqualTo(200);
    assertThat(request("POST", "/knowledge/sources", "{\"display_name\":\"two\"}").statusCode())
        .isEqualTo(200);
    String sourcesToken =
        MAPPER
            .readTree(request("GET", "/knowledge/sources?page_size=1", null).body())
            .path("next_page_token")
            .asText();
    assertThat(sourcesToken).isNotEmpty();
    // A token from another list, and a bare domain_id in the unbound format, are both invalid.
    String unbound = Base64.getUrlEncoder().withoutPadding().encodeToString("a".getBytes(UTF_8));
    for (String token : List.of(sourcesToken, unbound)) {
      error(
          request("GET", "/domains?page_size=1&page_token=" + token, null),
          400,
          "INVALID_ARGUMENT");
    }
  }

  @Test
  public void update_clear_delete_and_timestamps() throws Exception {

    JsonNode created = MAPPER.readTree(create("finance", "finance", false).body());
    assertThat(created.path("create_time").asText()).matches(".*\\.\\d{3}Z");
    String patch =
        "{\"draft\":true,\"subtitle\":\"hello\",\"description\":\"body\","
            + "\"icon\":{\"name\":\"cash\",\"color\":\"#aAbBcC\"}}";
    HttpResponse<String> response =
        request("PATCH", "/domains/finance?update_mask=draft,subtitle,description,icon", patch);
    assertThat(response.statusCode()).isEqualTo(200);
    JsonNode updated = MAPPER.readTree(response.body());
    assertThat(updated.path("effective_draft").asBoolean()).isTrue();
    assertThat(updated.path("icon").path("color").asText()).isEqualTo("#aAbBcC");
    assertThat(updated.path("subtitle").asText()).isEqualTo("hello");
    assertThat(updated.path("description").asText()).isEqualTo("body");
    response = request("PATCH", "/domains/finance?update_mask=subtitle,description,icon", "{}");
    assertThat(response.statusCode()).isEqualTo(200);
    updated = MAPPER.readTree(response.body());
    assertThat(updated.hasNonNull("subtitle")).isFalse();
    assertThat(updated.hasNonNull("description")).isFalse();
    assertThat(updated.hasNonNull("icon")).isFalse();
    assertThat(request("DELETE", "/domains/finance?force=false", null).statusCode()).isEqualTo(200);
    error(request("GET", "/domains/finance", null), 404, "NOT_FOUND");
  }

  @Test
  public void null_request_body_is_client_error() throws Exception {
    error(create("finance", "null"), 400, "INVALID_ARGUMENT");
  }
}
