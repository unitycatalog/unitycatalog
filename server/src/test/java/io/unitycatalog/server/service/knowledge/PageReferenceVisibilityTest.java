package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

/** Exercises reference visibility after its target becomes unreadable. */
class PageReferenceVisibilityTest extends SdkAccessControlBaseCRUDTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final HttpClient http = HttpClient.newHttpClient();

  private HttpResponse<String> request(String token, String method, String path, String body)
      throws Exception {
    var request =
        HttpRequest.newBuilder(
                URI.create(serverConfig.getServerUrl() + "/api/2.1/unity-catalog" + path))
            .header("Authorization", "Bearer " + token)
            .header("Content-Type", "application/json")
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body))
            .build();
    return http.send(request, HttpResponse.BodyHandlers.ofString());
  }

  @Test
  void typed_reference_and_link_hide_after_target_is_unpublished() throws Exception {
    createTestUser(REGULAR_1);
    String admin = adminConfig.getAuthToken();
    String writer = createTestJwtToken(REGULAR_1);
    var domain = request(admin, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}");
    assertThat(domain.statusCode()).as(domain.body()).isEqualTo(200);
    var target =
        request(
            admin,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Class\","
                + "\"description\":\"Class\",\"page_type\":\"CLASS\",\"state\":\"PUBLISHED\"}");
    assertThat(target.statusCode()).as(target.body()).isEqualTo(200);
    String targetName = JSON.readTree(target.body()).path("name").asText();
    var property =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Property")
            .put("page_type", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", targetName);
    var created = request(writer, "POST", "/knowledge/pages", property.toString());
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    String sourceName = JSON.readTree(created.body()).path("name").asText();
    String sourcePath = "/knowledge/" + sourceName;
    var before = request(writer, "GET", sourcePath, null);
    assertThat(before.statusCode()).as(before.body()).isEqualTo(200);
    assertThat(JSON.readTree(before.body()).path("applies_to").asText()).isEqualTo(targetName);
    String scope =
        JSON.readTree(request(admin, "GET", "/metastore_summary", null).body())
            .path("metastore_id")
            .asText();
    var link =
        JSON.createObjectNode()
            .put("asset_type", "ASSET_TYPE_ACCOUNT_PAGE")
            .put("asset_scope_id", scope)
            .put("asset_id", targetName);
    String links = sourcePath + "/asset-link-categories/SOURCE/asset-links";
    var linked = request(writer, "POST", links, link.toString());
    assertThat(linked.statusCode()).as(linked.body()).isEqualTo(200);
    String linkName = JSON.readTree(linked.body()).path("name").asText();
    String linkPath = "/knowledge/" + linkName;
    assertThat(request(writer, "GET", linkPath, null).statusCode()).isEqualTo(200);

    var unpublished =
        request(
            admin,
            "PATCH",
            "/knowledge/" + targetName + "?update_mask=state",
            "{\"state\":\"DRAFT\"}");
    assertThat(unpublished.statusCode()).as(unpublished.body()).isEqualTo(200);
    var source = request(writer, "GET", sourcePath, null);
    assertThat(source.statusCode()).as(source.body()).isEqualTo(200);
    assertThat(JSON.readTree(source.body()).hasNonNull("applies_to")).isFalse();
    var list = request(writer, "GET", "/knowledge/pages", null);
    assertThat(list.statusCode()).as(list.body()).isEqualTo(200);
    JsonNode listed = null;
    for (JsonNode page : JSON.readTree(list.body()).path("pages")) {
      if (sourceName.equals(page.path("name").asText())) listed = page;
    }
    assertThat(listed).isNotNull();
    assertThat(listed.hasNonNull("applies_to")).isFalse();
    var visibleLinks = request(writer, "GET", links, null);
    assertThat(visibleLinks.statusCode()).as(visibleLinks.body()).isEqualTo(200);
    assertThat(JSON.readTree(visibleLinks.body()).path("asset_links")).isEmpty();
    assertThat(request(writer, "GET", linkPath, null).statusCode()).isEqualTo(404);
    var adminRead = request(admin, "GET", sourcePath, null);
    assertThat(adminRead.statusCode()).as(adminRead.body()).isEqualTo(200);
    assertThat(JSON.readTree(adminRead.body()).path("applies_to").asText()).isEqualTo(targetName);
    assertThat(JSON.readTree(request(admin, "GET", links, null).body()).path("asset_links"))
        .hasSize(1);
  }
}
