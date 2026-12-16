package io.unitycatalog.server.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.client.api.TablesApi;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.io.StringWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.util.UUID;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.WriterAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;

public class OntologyMcpAuthorizationTest extends SdkAccessControlBaseCRUDTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String API = "/api/2.1/unity-catalog";
  private final HttpClient http = HttpClient.newHttpClient();

  private HttpResponse<String> post(String token, String path, String body) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create(serverConfig.getServerUrl() + API + path))
            .header("Content-Type", "application/json");
    if (token != null) request.header("Authorization", "Bearer " + token);
    return http.send(
        request.POST(HttpRequest.BodyPublishers.ofString(body)).build(),
        HttpResponse.BodyHandlers.ofString());
  }

  private JsonNode call(String token, String name, JsonNode args) throws Exception {
    var request =
        JSON.createObjectNode().put("jsonrpc", "2.0").put("id", 1).put("method", "tools/call");
    request.putObject("params").put("name", name).set("arguments", args);
    var response = post(token, "/mcp/ontology", request.toString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return JSON.readTree(response.body()).path("result");
  }

  private static String errorText(JsonNode result) {
    return result.path("content").get(0).path("text").asText();
  }

  private static JsonNode resultNamed(JsonNode results, String title) {
    for (JsonNode result : results) {
      if (result.path("title").asText().equals(title)) return result;
    }
    return fail("Missing search result: " + title);
  }

  @Test
  public void callerCanCreateOwnDraftButCannotReadOthersOrHiddenTables() throws Exception {
    createTestUser(REGULAR_1);
    createTestUser(REGULAR_2);
    String regular = createTestJwtToken(REGULAR_1);
    String second = createTestJwtToken(REGULAR_2);
    String admin = adminConfig.getAuthToken();
    assertThat(post(admin, "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}").statusCode())
        .isEqualTo(200);
    var api = TestUtils.createApiClient(adminConfig);
    new SdkCatalogOperations(api).createCatalog(new CreateCatalog().name("privatecat"));
    new SdkCatalogOperations(api).createCatalog(new CreateCatalog().name("privateonly"));
    new SdkSchemaOperations(api)
        .createSchema(new CreateSchema().catalogName("privatecat").name("sales"));
    new SdkSchemaOperations(api)
        .createSchema(new CreateSchema().catalogName("privatecat").name("hidden"));
    createExternalTable(
        new TablesApi(api),
        "privatecat",
        "sales",
        "orders",
        Files.createTempDirectory(testDirectoryRoot, "orders").toString());
    createExternalTable(
        new TablesApi(api),
        "privatecat",
        "sales",
        "customers",
        Files.createTempDirectory(testDirectoryRoot, "customers").toString());
    createExternalTable(
        new TablesApi(api),
        "privatecat",
        "sales",
        "products",
        Files.createTempDirectory(testDirectoryRoot, "products").toString());
    grantPermissions(REGULAR_1, SecurableType.CATALOG, "privatecat", Privileges.USE_CATALOG);
    grantPermissions(REGULAR_1, SecurableType.SCHEMA, "privatecat.sales", Privileges.USE_SCHEMA);
    grantPermissions(
        REGULAR_1, SecurableType.TABLE, "privatecat.sales.customers", Privileges.SELECT);
    grantPermissions(
        REGULAR_1, SecurableType.TABLE, "privatecat.sales.products", Privileges.SELECT);
    var sourceResponse = post(admin, "/knowledge/sources", "{\"display_name\":\"Manual\"}");
    assertThat(sourceResponse.statusCode()).isEqualTo(200);
    String source = JSON.readTree(sourceResponse.body()).path("name").asText().substring(8);
    String base = "/knowledge/sources/" + source;
    var started = post(admin, base + "/runs", "{}");
    assertThat(started.statusCode()).isEqualTo(200);
    String run = JSON.readTree(started.body()).path("run_id").asText();
    var merge = JSON.createObjectNode().put("run_id", run);
    var items = merge.putArray("items");
    for (String[] values :
        new String[][] {
          {"hidden", "Hidden beacon", "privatecat.sales.orders"},
          {"visible", "Visible beacon", "privatecat.sales.customers"}
        }) {
      var snippet =
          items
              .addObject()
              .put("external_id", values[0])
              .putObject("snippet")
              .put("display_name", values[1])
              .put("body", "beacon full body");
      snippet
          .putArray("asset_links")
          .addObject()
          .put("category", "RELATED_ASSETS")
          .put("asset_type", "ASSET_TYPE_UC_TABLE")
          .put("asset_id", values[2]);
    }
    items
        .addObject()
        .put("external_id", "unlinked")
        .putObject("snippet")
        .put("display_name", "Unlinked beacon")
        .put("body", "beacon without table links")
        .putArray("asset_links");
    var merged = post(admin, base + "/merge", merge.toString());
    assertThat(merged.statusCode()).as(merged.body()).isEqualTo(200);
    assertThat(JSON.readTree(merged.body()).path("results").toString()).doesNotContain("FAILED");
    var finished = post(admin, base + "/runs/" + run + "/finish", "{}");
    assertThat(finished.statusCode()).as(finished.body()).isEqualTo(200);
    var unreadable =
        call(
            regular,
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "table")
                .put("asset_id", "privatecat.sales.orders"));
    assertThat(unreadable.path("isError").asBoolean()).isTrue();
    assertThat(errorText(unreadable))
        .isEqualTo("Not found or not readable: table privatecat.sales.orders");
    var nonexistent =
        call(
            regular,
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "table")
                .put("asset_id", "privatecat.sales.missing"));
    assertThat(nonexistent.path("isError").asBoolean()).isTrue();
    assertThat(errorText(unreadable).replace("privatecat.sales.orders", "<id>"))
        .isEqualTo(errorText(nonexistent).replace("privatecat.sales.missing", "<id>"));
    for (String[] values :
        new String[][] {
          {"schema", "privatecat.hidden", "privatecat.absent"},
          {"catalog", "privateonly", "missingonly"}
        }) {
      var hidden =
          call(
              regular,
              "ontology_get_asset_info",
              JSON.createObjectNode().put("asset_type", values[0]).put("asset_id", values[1]));
      var missingAsset =
          call(
              regular,
              "ontology_get_asset_info",
              JSON.createObjectNode().put("asset_type", values[0]).put("asset_id", values[2]));
      assertThat(hidden.path("isError").asBoolean()).as(values[0]).isTrue();
      assertThat(missingAsset.path("isError").asBoolean()).as(values[0]).isTrue();
      assertThat(errorText(hidden).replace(values[1], "<id>"))
          .isEqualTo(errorText(missingAsset).replace(values[2], "<id>"));
    }
    var catalogInfo =
        call(
            regular,
            "ontology_get_asset_info",
            JSON.createObjectNode().put("asset_type", "catalog").put("asset_id", "privatecat"));
    assertThat(catalogInfo.path("structuredContent").path("children").toString())
        .contains("sales")
        .doesNotContain("hidden");
    var schemaInfo =
        call(
            regular,
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "schema")
                .put("asset_id", "privatecat.sales")
                .put("page_size", 1));
    assertThat(schemaInfo.path("structuredContent").path("children").toString())
        .contains("customers")
        .doesNotContain("orders");
    assertThat(schemaInfo.path("structuredContent").path("next_page_offset").asInt()).isEqualTo(1);
    var nextSchema =
        call(
            regular,
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "schema")
                .put("asset_id", "privatecat.sales")
                .put("page_size", 1)
                .put("page_offset", 1));
    assertThat(nextSchema.path("structuredContent").path("children").toString())
        .contains("products")
        .doesNotContain("orders");
    assertThat(nextSchema.path("structuredContent").has("next_page_offset")).isFalse();
    var draft =
        JSON.createObjectNode()
            .put("title", "Own beacon")
            .put("content", "beacon")
            .put("domain", "finance")
            .put("request_id", UUID.randomUUID().toString());
    draft
        .putArray("linked_assets")
        .addObject()
        .put("asset_type", "table")
        .put("asset_id", "privatecat.sales.orders");
    draft
        .withArray("linked_assets")
        .addObject()
        .put("asset_type", "table")
        .put("asset_id", "privatecat.sales.customers");
    var mine = call(regular, "ontology_create_page", draft);
    assertThat(mine.path("isError").asBoolean()).as(mine.toString()).isFalse();
    var created = mine.path("structuredContent");
    assertThat(created.path("state").asText()).isEqualTo("DRAFT");
    assertThat(created.path("asset_link_errors").size()).isEqualTo(1);
    var page =
        call(
            regular,
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "knowledge_page")
                .put("asset_id", created.path("name").asText()));
    assertThat(page.path("structuredContent").path("owner_ids").get(0).asText())
        .isEqualTo(REGULAR_1);
    assertThat(page.path("structuredContent").path("asset_links").toString())
        .contains("privatecat.sales.customers")
        .doesNotContain("privatecat.sales.orders");
    var reused = call(second, "ontology_create_page", draft);
    assertThat(reused.path("isError").asBoolean()).isTrue();
    assertThat(errorText(reused)).contains("request_id");
    assertThat(
            post(admin, "/domains?domain_id=private", "{\"tag_key\":\"private\",\"draft\":true}")
                .statusCode())
        .isEqualTo(200);
    var domains = call(regular, "ontology_list_domains", JSON.createObjectNode());
    assertThat(domains.path("structuredContent").path("domains").toString())
        .contains("finance")
        .doesNotContain("private");
    var hiddenDomain =
        call(
            regular,
            "ontology_create_page",
            JSON.createObjectNode()
                .put("title", "Hidden")
                .put("content", "Body")
                .put("domain", "private"));
    var missingDomain =
        call(
            regular,
            "ontology_create_page",
            JSON.createObjectNode()
                .put("title", "Hidden")
                .put("content", "Body")
                .put("domain", "absent"));
    assertThat(hiddenDomain.path("isError").asBoolean()).isTrue();
    assertThat(missingDomain.path("isError").asBoolean()).isTrue();
    assertThat(errorText(hiddenDomain).replace("private", "<id>"))
        .isEqualTo(errorText(missingDomain).replace("absent", "<id>"));
    var other =
        call(
            admin,
            "ontology_create_page",
            JSON.createObjectNode()
                .put("title", "Other beacon")
                .put("content", "beacon")
                .put("domain", "finance"));
    assertThat(other.path("isError").asBoolean()).isFalse();
    String otherId = other.path("structuredContent").path("name").asText();
    String randomId = "pages/" + UUID.randomUUID();
    var hiddenPage =
        call(
            regular,
            "ontology_get_asset_info",
            JSON.createObjectNode().put("asset_type", "knowledge_page").put("asset_id", otherId));
    var missingPage =
        call(
            regular,
            "ontology_get_asset_info",
            JSON.createObjectNode().put("asset_type", "knowledge_page").put("asset_id", randomId));
    assertThat(hiddenPage.path("isError").asBoolean()).isTrue();
    assertThat(errorText(hiddenPage))
        .isEqualTo("Not found or not readable: knowledge_page " + otherId);
    assertThat(missingPage.path("isError").asBoolean()).isTrue();
    assertThat(errorText(hiddenPage).replace(otherId, "<id>"))
        .isEqualTo(errorText(missingPage).replace(randomId, "<id>"));
    var found =
        call(regular, "ontology_search", JSON.createObjectNode().put("search_query", "beacon"));
    var results = found.path("structuredContent").path("results");
    assertThat(results.toString())
        .contains("Own beacon", "Visible beacon", "Unlinked beacon")
        .doesNotContain("Other beacon", "Hidden beacon");
    JsonNode ownHit = resultNamed(results, "Own beacon");
    assertThat(ownHit.path("id")).isEqualTo(created.path("name"));
    assertThat(ownHit.path("state").asText()).isEqualTo("DRAFT");
    assertThat(ownHit.has("body")).isFalse();
    JsonNode visible = resultNamed(results, "Visible beacon");
    assertThat(visible.path("body").asText()).isEqualTo("beacon full body");
    assertThat(visible.path("source").asText()).isEqualTo("Manual");
    assertThat(visible.path("links").get(0).path("asset_id").asText())
        .isEqualTo("privatecat.sales.customers");
    JsonNode unlinked = resultNamed(results, "Unlinked beacon");
    assertThat(unlinked.path("body").asText()).isEqualTo("beacon without table links");
    assertThat(unlinked.path("links").isEmpty()).isTrue();
    var secondResults =
        call(second, "ontology_search", JSON.createObjectNode().put("search_query", "beacon"))
            .path("structuredContent")
            .path("results");
    assertThat(secondResults.toString())
        .contains("Unlinked beacon")
        .doesNotContain("Own beacon", "Other beacon", "Visible beacon", "Hidden beacon");
    var log = new StringWriter();
    var appender =
        WriterAppender.newBuilder()
            .setName("mcp-caller-test")
            .setLayout(PatternLayout.newBuilder().setPattern("%msg%n").build())
            .setTarget(log)
            .build();
    var logger = (Logger) LogManager.getLogger("io.unitycatalog.server.mcp.feedback");
    var previous = logger.getLevel();
    appender.start();
    try {
      Configurator.setLevel(logger.getName(), Level.INFO);
      logger.addAppender(appender);
      var feedback =
          JSON.createObjectNode()
              .put("user_question", "question")
              .put("search_query", "beacon")
              .put("outcome", "answered");
      feedback.putArray("citations");
      feedback.putArray("feedback");
      assertThat(
              call(regular, "ontology_submit_feedback", feedback)
                  .path("structuredContent")
                  .path("accepted")
                  .asBoolean())
          .isTrue();
      assertThat(JSON.readTree(log.toString()).path("caller").asText()).isEqualTo(REGULAR_1);
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previous);
      appender.stop();
    }
    assertThat(post(null, "/mcp/ontology", "{}").statusCode()).isEqualTo(401);
  }

  @Test
  public void domainCuratorReadsAnotherUsersDraftButPlainUserCannot() throws Exception {
    createTestUser(REGULAR_1);
    createTestUser(REGULAR_2);
    String curator = createTestJwtToken(REGULAR_1);
    String plain = createTestJwtToken(REGULAR_2);
    String admin = adminConfig.getAuthToken();
    assertThat(post(admin, "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}").statusCode())
        .isEqualTo(200);
    var input =
        JSON.createObjectNode()
            .put("title", "Curator beacon")
            .put("content", "Draft body")
            .put("domain", "finance");
    input
        .putArray("linked_assets")
        .addObject()
        .put("asset_type", "url")
        .put("asset_id", "https://example.invalid/reference")
        .put("category", "SOURCE");
    var created = call(admin, "ontology_create_page", input);
    assertThat(created.path("isError").asBoolean()).as(created.toString()).isFalse();
    assertThat(created.path("structuredContent").path("asset_link_errors")).isEmpty();
    String name = created.path("structuredContent").path("name").asText();
    var pageArgs =
        JSON.createObjectNode().put("asset_type", "knowledge_page").put("asset_id", name);
    var searchArgs = JSON.createObjectNode().put("search_query", "beacon");
    assertThat(call(curator, "ontology_get_asset_info", pageArgs).path("isError").asBoolean())
        .isTrue();
    var beforeGrant = call(curator, "ontology_search", searchArgs);
    assertThat(beforeGrant.path("isError").asBoolean()).isFalse();
    assertThat(beforeGrant.path("structuredContent").path("results").isArray()).isTrue();
    assertThat(beforeGrant.path("structuredContent").path("results").toString())
        .doesNotContain(name);
    grantPermissions(REGULAR_1, SecurableType.DOMAIN, "finance", Privileges.MODIFY);
    var visible = call(curator, "ontology_get_asset_info", pageArgs);
    assertThat(visible.path("isError").asBoolean()).as(visible.toString()).isFalse();
    assertThat(visible.path("structuredContent").path("state").asText()).isEqualTo("DRAFT");
    assertThat(visible.path("structuredContent").path("owner_ids").size()).isEqualTo(1);
    assertThat(visible.path("structuredContent").path("owner_ids").get(0).asText())
        .isNotEqualTo(REGULAR_1)
        .isNotEqualTo(REGULAR_2);
    assertThat(visible.path("structuredContent").path("body").asText()).isEqualTo("Draft body");
    assertThat(visible.path("structuredContent").path("asset_links").toString())
        .contains("https://example.invalid/reference");
    var results =
        call(curator, "ontology_search", searchArgs).path("structuredContent").path("results");
    assertThat(resultNamed(results, "Curator beacon").path("id").asText()).isEqualTo(name);
    assertThat(call(plain, "ontology_get_asset_info", pageArgs).path("isError").asBoolean())
        .isTrue();
    var plainSearch = call(plain, "ontology_search", searchArgs);
    assertThat(plainSearch.path("isError").asBoolean()).isFalse();
    assertThat(plainSearch.path("structuredContent").path("results").isArray()).isTrue();
    assertThat(plainSearch.path("structuredContent").path("results").toString())
        .doesNotContain(name);
  }

  @Test
  public void retryCannotAddLinksAfterDraftIsPublished() throws Exception {
    createTestUser(REGULAR_1);
    String regular = createTestJwtToken(REGULAR_1);
    String admin = adminConfig.getAuthToken();
    assertThat(post(admin, "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}").statusCode())
        .isEqualTo(200);
    var input =
        JSON.createObjectNode()
            .put("title", "Draft")
            .put("content", "Body")
            .put("domain", "finance")
            .put("request_id", UUID.randomUUID().toString());
    var created = call(regular, "ontology_create_page", input).path("structuredContent");
    String id = created.path("name").asText().substring("pages/".length());
    var patch =
        HttpRequest.newBuilder(
                URI.create(
                    serverConfig.getServerUrl()
                        + API
                        + "/knowledge/pages/"
                        + id
                        + "?update_mask=state"))
            .header("Authorization", "Bearer " + admin)
            .header("Content-Type", "application/json")
            .method("PATCH", HttpRequest.BodyPublishers.ofString("{\"state\":\"PUBLISHED\"}"))
            .build();
    var published = http.send(patch, HttpResponse.BodyHandlers.ofString());
    assertThat(published.statusCode()).as(published.body()).isEqualTo(200);
    input
        .putArray("linked_assets")
        .addObject()
        .put("asset_type", "url")
        .put("asset_id", "https://example.invalid/doc")
        .put("category", "SOURCE");
    var retried = call(regular, "ontology_create_page", input);
    assertThat(retried.path("isError").asBoolean()).isTrue();
    assertThat(errorText(retried))
        .isEqualTo("request_id refers to a page that is no longer your draft");
    var page =
        call(
            admin,
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "knowledge_page")
                .put("asset_id", "pages/" + id));
    assertThat(page.path("structuredContent").path("asset_links")).isEmpty();
  }
}
