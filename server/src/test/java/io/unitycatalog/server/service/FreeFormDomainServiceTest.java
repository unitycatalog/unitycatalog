package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.server.base.BaseServerTest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import org.junit.jupiter.api.Test;

class FreeFormDomainServiceTest extends BaseServerTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private final HttpClient client = HttpClient.newHttpClient();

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

  private HttpResponse<String> create(String id, String key) throws Exception {
    return request(
        "POST",
        "/domains?domain_id=" + id,
        MAPPER.createObjectNode().put("tag_key", key).toString());
  }

  @Test
  void createsForUnusedKeyWithoutAssigningTagsAndEnforcesUniqueness() throws Exception {
    HttpResponse<String> created = create("finance", "finance");
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    assertThat(MAPPER.readTree(created.body()).path("tag_key").asText()).isEqualTo("finance");
    JsonNode tags = MAPPER.readTree(request("GET", "/tags?tag_key=finance", null).body());
    assertThat(tags.path("assignments").size()).isZero();
    assertThat(create("duplicate", "finance").statusCode()).isEqualTo(409);
    assertThat(create("different-case", "Finance").statusCode()).isEqualTo(200);
  }

  @Test
  void domainGrantsWorkWithAuthorizationDisabled() throws Exception {
    URI uri = URI.create(serverConfig.getServerUrl());
    var control = new io.unitycatalog.control.ApiClient();
    control.setHost(uri.getHost());
    control.setPort(uri.getPort());
    control.setScheme(uri.getScheme());
    new io.unitycatalog.control.api.UsersApi(control)
        .createUser(
            new io.unitycatalog.control.model.UserResource()
                .displayName("Page manager")
                .emails(
                    List.of(
                        new io.unitycatalog.control.model.Email()
                            .value("manager@localhost")
                            .primary(true))));
    assertThat(create("finance", "finance").statusCode()).isEqualTo(200);
    HttpResponse<String> patched =
        request(
            "PATCH",
            "/permissions/domain/finance",
            "{\"changes\":[{\"principal\":\"manager@localhost\",\"add\":[\"MANAGE\"]}]}");
    assertThat(patched.statusCode()).as(patched.body()).isEqualTo(200);
    HttpResponse<String> listed = request("GET", "/permissions/domain/finance", null);
    assertThat(listed.statusCode()).as(listed.body()).isEqualTo(200);
  }

  @Test
  void domainPaginationAndTextLimitsUseUtf16Units() throws Exception {
    for (int size : List.of(1, 101, 1000)) {
      assertThat(request("GET", "/domains?page_size=" + size, null).statusCode())
          .as("page_size %s", size)
          .isEqualTo(200);
    }
    for (int size : List.of(0, 1001)) {
      assertThat(request("GET", "/domains?page_size=" + size, null).statusCode())
          .as("page_size %s", size)
          .isEqualTo(400);
    }
    ObjectNode body =
        MAPPER
            .createObjectNode()
            .put("tag_key", "valid")
            .put("subtitle", "é".repeat(280))
            .put("description", "é".repeat(4096));
    HttpResponse<String> created = request("POST", "/domains?domain_id=valid", body.toString());
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    for (String field : List.of("subtitle", "description")) {
      int max = field.equals("subtitle") ? 280 : 4096;
      ObjectNode invalid = MAPPER.createObjectNode().put(field, "😀".repeat(max / 2 + 1));
      assertThat(
              request("PATCH", "/domains/valid?update_mask=" + field, invalid.toString())
                  .statusCode())
          .as(field)
          .isEqualTo(400);
    }
  }

  @Test
  void validatesTagKeysAndAcceptsOwnerIdsOnCreate() throws Exception {
    for (String key :
        List.of(
            "",
            "system.key",
            "uc.key",
            "a/b",
            " leading",
            "trailing ",
            "a\u0085b",
            "x".repeat(257),
            "😀".repeat(129))) {
      HttpResponse<String> response = create("invalid", key);
      assertThat(response.statusCode()).as("key %s: %s", key, response.body()).isEqualTo(400);
    }
    ObjectNode body = MAPPER.createObjectNode().put("tag_key", "😀".repeat(128));
    body.putArray("technical_owner_ids").add(1);
    body.putArray("business_owner_ids").add(2);
    HttpResponse<String> created = request("POST", "/domains?domain_id=valid", body.toString());
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    JsonNode json = MAPPER.readTree(created.body());
    assertThat(json.has("technical_owner_ids")).isFalse();
    assertThat(json.has("business_owner_ids")).isFalse();
    for (String field : List.of("technical_owner_ids", "business_owner_ids", "tag_key")) {
      assertThat(request("PATCH", "/domains/valid?update_mask=" + field, "{}").statusCode())
          .isEqualTo(400);
    }
  }

  @Test
  void parentDomainIdIsRejectedOnCreateAndList() throws Exception {
    assertThat(create("parent", "parent").statusCode()).isEqualTo(200);
    ObjectNode body =
        MAPPER.createObjectNode().put("tag_key", "child").put("parent_domain_id", "domains/parent");
    for (HttpResponse<String> response :
        List.of(
            request("POST", "/domains?domain_id=child", body.toString()),
            request("GET", "/domains?parent_domain_id=parent", null),
            request("GET", "/domains?parent_domain_id=", null))) {
      assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
      JsonNode error = MAPPER.readTree(response.body());
      assertThat(error.path("error_code").asText()).isEqualTo("INVALID_ARGUMENT");
      assertThat(error.path("message").asText()).isEqualTo("subdomains aren't supported");
    }
    assertThat(request("GET", "/domains/child", null).statusCode()).isEqualTo(404);
    HttpResponse<String> created = create("child", "child");
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    assertThat(MAPPER.readTree(created.body()).has("parent_domain_id")).isFalse();
    HttpResponse<String> listed = request("GET", "/domains", null);
    assertThat(listed.statusCode()).as(listed.body()).isEqualTo(200);
    List<String> ids = new java.util.ArrayList<>();
    MAPPER
        .readTree(listed.body())
        .path("domains")
        .forEach(d -> ids.add(d.path("domain_id").asText()));
    assertThat(ids).containsExactly("child", "parent");
  }
}
