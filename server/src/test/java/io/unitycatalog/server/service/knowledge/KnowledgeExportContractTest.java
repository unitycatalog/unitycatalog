package io.unitycatalog.server.service.knowledge;

import static io.unitycatalog.server.utils.TestUtils.assertHttpApiException;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.client.api.KnowledgeSourcesApi;
import io.unitycatalog.client.model.KnowledgeSource;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.utils.TestUtils;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/** Exercises the admin-only page export through the REST boundary. */
class KnowledgeExportContractTest extends SdkAccessControlBaseCRUDTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String API = "/api/2.1/unity-catalog";

  @Test
  @SneakyThrows
  void turtle_exports_only_domains_pages_and_links_with_supported_filters() {
    createTestUser("export-reader@localhost", "Reader");
    ServerConfig reader = createTestUserServerConfig("export-reader@localhost");
    KnowledgeSourcesApi sources = new KnowledgeSourcesApi(TestUtils.createApiClient(adminConfig));
    KnowledgeSource source =
        sources.createKnowledgeSource(new KnowledgeSource().displayName("Private source"), null);
    String sourceId = source.getName().substring("sources/".length());
    String runId = sources.startSyncRun(sourceId).getRunId();
    ObjectNode merge = JSON.createObjectNode().put("run_id", runId);
    merge
        .putArray("items")
        .addObject()
        .put("external_id", "private")
        .putObject("snippet")
        .put("display_name", "Private snippet text");
    JsonNode merged =
        ok(
            request(
                adminConfig,
                "POST",
                "/knowledge/sources/" + sourceId + "/merge",
                merge.toString()));
    assertThat(merged.path("results").get(0).path("outcome").asText()).isEqualTo("CREATED");
    String snippetName = merged.path("results").get(0).path("name").asText();

    ok(request(adminConfig, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}"));
    ok(request(adminConfig, "POST", "/domains?domain_id=marketing", "{\"tag_key\":\"marketing\"}"));
    String financeClass = page("domains/finance", "Finance concept", "CLASS");
    String financeDefault = page("domains/finance", "Finance note", "DEFAULT");
    String marketingClass = page("domains/marketing", "Marketing concept", "CLASS");
    String metastore =
        ok(request(adminConfig, "GET", "/metastore_summary", null)).path("metastore_id").asText();
    ObjectNode link =
        JSON.createObjectNode()
            .put("asset_type", "ASSET_TYPE_EXTERNAL_URL")
            .put("asset_scope_id", metastore)
            .put("asset_id", "https://example.org/source");
    ok(
        request(
            adminConfig,
            "POST",
            "/knowledge/" + financeClass + "/asset-link-categories/SOURCE/asset-links",
            link.toString()));

    HttpResponse<String> all = request(adminConfig, "GET", "/knowledge/export", null);
    assertThat(all.statusCode()).as(all.body()).isEqualTo(200);
    assertThat(all.headers().firstValue("Content-Type"))
        .hasValueSatisfying(value -> assertThat(value).startsWith("text/turtle"));
    assertThat(all.body())
        .contains(
            "domains/finance",
            "domains/marketing",
            financeClass,
            financeDefault,
            marketingClass,
            "https://example.org/source",
            "uc:assetScopeId \"" + metastore + "\"")
        .doesNotContain(
            source.getName(),
            snippetName,
            "Private snippet text",
            "uc:Snippet",
            "uc:KnowledgeSource");

    String domainFilter = "domain = \"domains/finance\"";
    HttpResponse<String> finance = export(adminConfig, domainFilter);
    assertThat(finance.statusCode()).as(finance.body()).isEqualTo(200);
    assertThat(finance.body())
        .contains("domains/finance", financeClass, financeDefault)
        .doesNotContain("domains/marketing", marketingClass);
    HttpResponse<String> classes = export(adminConfig, domainFilter + " AND page_type = \"CLASS\"");
    assertThat(classes.statusCode()).as(classes.body()).isEqualTo(200);
    assertThat(classes.body())
        .contains(financeClass)
        .doesNotContain(financeDefault, marketingClass);
    assertHttpApiException(
        request(adminConfig, "GET", "/knowledge/export?format=JSONL", null),
        ErrorCode.INVALID_ARGUMENT);
    assertHttpApiException(
        request(reader, "GET", "/knowledge/export?format=TURTLE", null),
        ErrorCode.PERMISSION_DENIED);
    assertHttpApiException(
        request(reader, "GET", "/knowledge/export?format=JSONL", null),
        ErrorCode.PERMISSION_DENIED);
    assertThat(request(reader, "POST", "/knowledge/search", "{\"query\":\"finance\"}").statusCode())
        .isIn(404, 405);
  }

  private String page(String domain, String name, String type) throws Exception {
    ObjectNode body =
        JSON.createObjectNode()
            .put("domain", domain)
            .put("display_name", name)
            .put("page_type", type)
            .put("state", "PUBLISHED");
    if (type.equals("CLASS")) body.put("description", "A concept");
    return ok(request(adminConfig, "POST", "/knowledge/pages", body.toString()))
        .path("name")
        .asText();
  }

  private HttpResponse<String> export(ServerConfig config, String filter) throws Exception {
    return request(
        config,
        "GET",
        "/knowledge/export?format=TURTLE&filter="
            + URLEncoder.encode(filter, StandardCharsets.UTF_8),
        null);
  }

  private static HttpResponse<String> request(
      ServerConfig config, String method, String path, String body) throws Exception {
    return TestUtils.sendRaw(config, method, API + path, Optional.ofNullable(body));
  }

  private static JsonNode ok(HttpResponse<String> response) throws Exception {
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return JSON.readTree(response.body());
  }
}
