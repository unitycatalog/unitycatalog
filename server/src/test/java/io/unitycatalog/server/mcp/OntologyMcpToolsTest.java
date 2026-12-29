package io.unitycatalog.server.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.utils.TestUtils;
import java.io.StringWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.text.Normalizer;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.WriterAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;

public class OntologyMcpToolsTest extends BaseServerTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String API = "/api/2.1/unity-catalog";
  private final HttpClient client = HttpClient.newHttpClient();

  private JsonNode post(String path, String body) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create(serverConfig.getServerUrl() + API + path))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
    var response = client.send(request, HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return JSON.readTree(response.body());
  }

  private JsonNode callResult(String name, JsonNode arguments) throws Exception {
    var envelope =
        JSON.createObjectNode().put("jsonrpc", "2.0").put("id", 1).put("method", "tools/call");
    envelope.putObject("params").put("name", name).set("arguments", arguments);
    return post("/mcp/ontology", envelope.toString()).path("result");
  }

  private JsonNode call(String name, JsonNode arguments) throws Exception {
    var result = callResult(name, arguments);
    assertThat(result.path("isError").asBoolean()).as(result.toString()).isFalse();
    var structured = result.path("structuredContent");
    assertThat(structured.isObject()).as(result.toString()).isTrue();
    assertThat(JSON.readTree(result.path("content").get(0).path("text").asText()))
        .isEqualTo(structured);
    return structured;
  }

  @Test
  public void createPageAndDomainListing() throws Exception {
    post("/domains?domain_id=finance", "{\"tag_key\":\"finance\"}");
    var arguments =
        JSON.createObjectNode()
            .put("title", "Revenue rules")
            .put("content", "Revenue is net of refunds.")
            .put("domain", "finance")
            .put("request_id", UUID.randomUUID().toString());
    var created = call("ontology_create_page", arguments);
    assertThat(created.path("state").asText()).isEqualTo("DRAFT");
    assertThat(created.path("domain").asText()).isEqualTo("domains/finance");
    assertThat(created.path("asset_link_errors").isArray()).isTrue();
    assertThat(call("ontology_create_page", arguments).path("name"))
        .isEqualTo(created.path("name"));
    var info =
        call(
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "knowledge_page")
                .put("asset_id", created.path("name").asText()));
    assertThat(info.path("body").asText()).isEqualTo("Revenue is net of refunds.");
    post("/domains?domain_id=sales", "{\"tag_key\":\"sales\"}");
    var domains = call("ontology_list_domains", JSON.createObjectNode().put("page_size", 1));
    assertThat(domains.path("domains").get(0).path("name").asText()).isEqualTo("domains/finance");
    assertThat(domains.path("next_page_token").asText()).isNotEmpty();
    var next =
        call(
            "ontology_list_domains",
            JSON.createObjectNode()
                .put("page_size", 1)
                .put("page_token", domains.path("next_page_token").asText()));
    assertThat(next.path("domains").get(0).path("name").asText()).isEqualTo("domains/sales");
  }

  @Test
  public void feedbackIsAccepted() throws Exception {
    var input =
        JSON.createObjectNode()
            .put("user_question", "Why?")
            .put("search_query", "revenue")
            .put("outcome", "answered");
    input.putArray("citations");
    input.putArray("feedback");
    assertThat(call("ontology_submit_feedback", input).path("accepted").asBoolean()).isTrue();
  }

  @Test
  public void assetInfoAndBestEffortLinks() throws Exception {
    var api = TestUtils.createApiClient(serverConfig);
    new SdkCatalogOperations(api).createCatalog(new CreateCatalog().name("assetcat"));
    new SdkSchemaOperations(api)
        .createSchema(new CreateSchema().catalogName("assetcat").name("sales"));
    new SdkSchemaOperations(api)
        .createSchema(new CreateSchema().catalogName("assetcat").name("zother"));
    var columns =
        List.of(
            new ColumnInfo()
                .name("amount")
                .typeText("DOUBLE")
                .typeName(ColumnTypeName.DOUBLE)
                .typeJson(
                    "{\"name\":\"amount\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}}")
                .position(0)
                .nullable(true));
    var tables = new SdkTableOperations(api);
    for (String name : new String[] {"orders", "refunds"}) {
      tables.createTable(
          new CreateTable()
              .name(name)
              .catalogName("assetcat")
              .schemaName("sales")
              .columns(columns)
              .tableType(TableType.EXTERNAL)
              .dataSourceFormat(DataSourceFormat.DELTA)
              .storageLocation(Files.createTempDirectory(testDirectoryRoot, name).toString()));
    }
    post("/domains?domain_id=finance", "{\"tag_key\":\"finance\"}");
    var tag =
        HttpRequest.newBuilder(
                URI.create(serverConfig.getServerUrl() + API + "/catalogs/assetcat/tags/finance"))
            .header("Content-Type", "application/json")
            .PUT(HttpRequest.BodyPublishers.ofString("{}"))
            .build();
    assertThat(client.send(tag, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
    var info =
        call(
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "table")
                .put("asset_id", "assetcat.sales.orders"));
    assertThat(info.path("full_name").asText()).isEqualTo("assetcat.sales.orders");
    assertThat(info.path("columns").get(0).path("name").asText()).isEqualTo("amount");
    assertThat(info.path("domains").toString()).contains("domains/finance");
    assertThat(info.path("tags").isArray()).isTrue();
    var catalog =
        call(
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "catalog")
                .put("asset_id", "assetcat")
                .put("page_size", 1));
    assertThat(catalog.path("domains").toString()).contains("domains/finance");
    assertThat(catalog.path("tags").toString()).contains("finance");
    assertThat(catalog.path("children").size()).isEqualTo(1);
    assertThat(catalog.path("next_page_offset").asInt()).isEqualTo(1);
    var schema =
        call(
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "schema")
                .put("asset_id", "assetcat.sales")
                .put("page_size", 1));
    assertThat(schema.path("domains").toString()).contains("domains/finance");
    assertThat(schema.path("tags").isArray()).isTrue();
    assertThat(schema.path("tags").isEmpty()).isTrue();
    assertThat(schema.path("children").size()).isEqualTo(1);
    assertThat(schema.path("next_page_offset").asInt()).isEqualTo(1);
    var nextSchema =
        call(
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "schema")
                .put("asset_id", "assetcat.sales")
                .put("page_size", 1)
                .put("page_offset", 1));
    assertThat(nextSchema.path("children").get(0).path("name").asText()).isEqualTo("refunds");
    assertThat(nextSchema.has("next_page_offset")).isFalse();
    var target =
        post(
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Revenue"
                + " concept\",\"description\":\"Revenue concept details\","
                + "\"synonyms\":[\"turnover\"],\"page_type\":\"CLASS\",\"state\":\"PUBLISHED\"}");
    var typed =
        call(
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "knowledge_page")
                .put("asset_id", target.path("name").asText()));
    assertThat(typed.path("page_type").asText()).isEqualTo("CLASS");
    assertThat(typed.path("description").asText()).isEqualTo("Revenue concept details");
    var create =
        JSON.createObjectNode()
            .put("title", "Orders")
            .put("content", "Body")
            .put("domain", "finance");
    var links = create.putArray("linked_assets");
    links.addObject().put("asset_type", "table").put("asset_id", "assetcat.sales.orders");
    links.addObject().put("asset_type", "table").put("asset_id", "assetcat.sales.missing");
    links.addObject().put("asset_type", "page").put("asset_id", target.path("name").asText());
    links
        .addObject()
        .put("asset_type", "page")
        .put("asset_id", target.path("name").asText().substring("pages/".length()));
    var page = call("ontology_create_page", create);
    assertThat(page.path("asset_link_errors").size()).isEqualTo(1);
    assertThat(page.path("asset_link_errors").get(0).path("index").asInt()).isEqualTo(1);
    var detail =
        call(
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "knowledge_page")
                .put("asset_id", page.path("name").asText()));
    var source = post("/knowledge/sources", "{\"display_name\":\"Revenue manual\"}");
    String sourceId = source.path("name").asText().substring("sources/".length());
    String base = "/knowledge/sources/" + sourceId;
    String run = post(base + "/runs", "{}").path("run_id").asText();
    var merge = JSON.createObjectNode().put("run_id", run);
    var snippet =
        merge
            .putArray("items")
            .addObject()
            .put("external_id", "guide")
            .putObject("snippet")
            .put("display_name", "Revenue guide")
            .put("body", "The complete revenue definition.");
    snippet.putArray("synonyms").add("sales");
    snippet
        .putArray("asset_links")
        .addObject()
        .put("category", "RELATED_ASSETS")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", "assetcat.sales.orders");
    assertThat(post(base + "/merge", merge.toString()).path("results").toString())
        .doesNotContain("FAILED");
    post(base + "/runs/" + run + "/finish", "{}");
    var results =
        call("ontology_search", JSON.createObjectNode().put("search_query", "revenue"))
            .path("results");
    assertThat(results.size()).isEqualTo(2);
    assertThat(results.get(0).path("kind").asText()).isEqualTo("snippet");
    assertThat(results.get(0).path("id").asText()).startsWith("snippets/");
    assertThat(UUID.fromString(results.get(0).path("id").asText().substring("snippets/".length())))
        .isNotNull();
    assertThat(results.get(0).path("body").asText()).isEqualTo("The complete revenue definition.");
    assertThat(results.get(0).path("source").asText()).isEqualTo("Revenue manual");
    assertThat(results.get(0).path("links").get(0).path("asset_id").asText())
        .isEqualTo("assetcat.sales.orders");
    assertThat(results.get(0).path("domains").toString()).contains("domains/finance");
    assertThat(results.get(1).path("kind").asText()).isEqualTo("page");
    assertThat(results.get(1).path("id")).isEqualTo(target.path("name"));
    assertThat(results.get(1).path("description").asText()).isEqualTo("Revenue concept details");
    assertThat(results.get(1).path("synonyms").toString()).contains("turnover");
    assertThat(results.get(1).path("state").asText()).isEqualTo("PUBLISHED");
    assertThat(results.get(1).path("page_type").asText()).isEqualTo("CLASS");
    assertThat(results.get(1).has("body")).isFalse();
    assertThat(detail.path("asset_links").size()).isEqualTo(2);
    assertThat(detail.path("asset_links").toString())
        .contains(target.path("name").asText().substring("pages/".length()));
    assertThat(detail.path("asset_links").toString())
        .contains("ASSET_TYPE_ACCOUNT_PAGE")
        .doesNotContain("\"ASSET_TYPE_PAGE\"");
  }

  @Test
  public void feedbackIsOneStructuredLogLine() throws Exception {
    var output = new StringWriter();
    var appender =
        WriterAppender.newBuilder()
            .setName("mcp-feedback-test")
            .setLayout(PatternLayout.newBuilder().setPattern("%msg%n").build())
            .setTarget(output)
            .build();
    var logger = (Logger) LogManager.getLogger("io.unitycatalog.server.mcp.feedback");
    var level = logger.getLevel();
    appender.start();
    try {
      Configurator.setLevel(logger.getName(), Level.INFO);
      logger.addAppender(appender);
      var input =
          JSON.createObjectNode()
              .put("user_question", "Question\n\r\u2028\u2029")
              .put("search_query", "revenue")
              .put("outcome", "answered");
      input.putArray("citations");
      input
          .putArray("feedback")
          .addObject()
          .put("id", "pages/x")
          .put("kind", "page")
          .put("rating", "positive")
          .put("reason", "Reason\n\r\u2028\u2029");
      assertThat(call("ontology_submit_feedback", input).path("accepted").asBoolean()).isTrue();
      assertThat(output.toString().lines().count()).isEqualTo(1);
      var line = JSON.readTree(output.toString());
      assertThat(line.path("user_question").asText()).isEqualTo("Question\n\r\u2028\u2029");
      assertThat(line.path("feedback").get(0).path("reason").asText())
          .isEqualTo("Reason\n\r\u2028\u2029");
      assertThat(output.toString()).contains("\\n", "\\r", "\\u2028", "\\u2029");
      assertThat(line.path("search_query").asText()).isEqualTo("revenue");
      assertThat(line.has("caller")).isTrue();
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), level);
      appender.stop();
    }
  }

  @Test
  public void exactTitleWinsEqualScoreDespiteNewerPrefix() throws Exception {
    post("/domains?domain_id=rank", "{\"tag_key\":\"rank\"}");
    String prefix = "{\"domain\":\"domains/rank\",\"state\":\"PUBLISHED\",\"display_name\":\"";
    var exact = post("/knowledge/pages", prefix + "Revenue\"}");
    Thread.sleep(5);
    var newer = post("/knowledge/pages", prefix + "Revenue archive\"}");
    assertThat(OffsetDateTime.parse(newer.path("create_time").asText()))
        .isAfter(OffsetDateTime.parse(exact.path("create_time").asText()));
    for (String query : List.of("revenue", "ｒｅｖｅｎｕｅ")) {
      var results =
          call("ontology_search", JSON.createObjectNode().put("search_query", query))
              .path("results");
      assertThat(results.size()).isEqualTo(2);
      assertThat(results.get(0).path("title").asText()).isEqualTo("Revenue");
      assertThat(results.get(1).path("title").asText()).isEqualTo("Revenue archive");
    }
  }

  @Test
  public void exactTitleWinsWhenItsUnicodeFormDiffersFromTheQuery() throws Exception {
    post("/domains?domain_id=finance", "{\"tag_key\":\"finance\"}");
    // macOS file names can spell Hangul with conjoining letters (NFD); keyboards type NFC.
    String decomposed = Normalizer.normalize("이탈률", Normalizer.Form.NFD);
    for (String title : List.of(decomposed, "이탈률 보고서")) {
      post(
          "/knowledge/pages",
          JSON.createObjectNode()
              .put("domain", "domains/finance")
              .put("state", "PUBLISHED")
              .put("display_name", title)
              .toString());
    }
    var results =
        call("ontology_search", JSON.createObjectNode().put("search_query", "이탈률")).path("results");
    assertThat(results.size()).isEqualTo(2);
    assertThat(results.get(0).path("title").asText()).isEqualTo(decomposed);
  }

  @Test
  public void creationErrorsExposeSafeSpecificMessages() throws Exception {
    post("/domains?domain_id=finance", "{\"tag_key\":\"finance\"}");
    var badTitle =
        callResult(
            "ontology_create_page",
            JSON.createObjectNode()
                .put("title", "Invalid\u0001title")
                .put("content", "Body")
                .put("domain", "finance"));
    assertThat(badTitle.path("isError").asBoolean()).isTrue();
    assertThat(badTitle.path("content").get(0).path("text").asText()).contains("control");
    var bell =
        callResult(
            "ontology_create_page",
            JSON.createObjectNode()
                .put("title", "Invalid\u0007title")
                .put("content", "Body")
                .put("domain", "finance"));
    assertThat(bell.path("isError").asBoolean()).isTrue();
    assertThat(bell.path("content").get(0).path("text").asText())
        .isEqualTo("display_name must not contain control characters");
    for (String[] input :
        new String[][] {
          {"title", "x".repeat(201), "display_name"},
          {"description", "x".repeat(4097), "description"},
          {"content", "x".repeat(1048577), "body"}
        }) {
      var args =
          JSON.createObjectNode()
              .put("title", "Title")
              .put("content", "Body")
              .put("domain", "finance")
              .put(input[0], input[1]);
      var rejected = callResult("ontology_create_page", args);
      assertThat(rejected.path("isError").asBoolean()).as(input[0] + ": " + rejected).isTrue();
      assertThat(rejected.path("content").get(0).path("text").asText()).contains(input[2]);
    }
    var missing =
        callResult(
            "ontology_create_page",
            JSON.createObjectNode()
                .put("title", "Title")
                .put("content", "Body")
                .put("domain", "missing"));
    assertThat(missing.path("isError").asBoolean()).isTrue();
    assertThat(missing.path("content").get(0).path("text").asText())
        .isEqualTo("Not found or not readable: domain missing");
    var longTitle =
        callResult(
            "ontology_create_page",
            JSON.createObjectNode()
                .put("title", "😀".repeat(101))
                .put("content", "Body")
                .put("domain", "finance"));
    assertThat(longTitle.path("isError").asBoolean()).isTrue();
    assertThat(longTitle.path("content").get(0).path("text").asText()).contains("display_name");
    var malformed =
        callResult(
            "ontology_get_asset_info",
            JSON.createObjectNode()
                .put("asset_type", "knowledge_page")
                .put("asset_id", "1-1-1-1-1"));
    assertThat(malformed.path("isError").asBoolean()).isTrue();
    assertThat(malformed.path("content").get(0).path("text").asText())
        .isEqualTo("Not found or not readable: knowledge_page 1-1-1-1-1");
  }

  @Test
  public void indexedDraftRanksBetweenPublishedPages() throws Exception {
    post("/domains?domain_id=rankdraft", "{\"tag_key\":\"rankdraft\"}");
    String prefix = "{\"domain\":\"domains/rankdraft\",\"state\":\"PUBLISHED\",";
    post("/knowledge/pages", prefix + "\"display_name\":\"Revenue report\"}");
    post("/knowledge/pages", prefix + "\"display_name\":\"Archive\",\"body\":\"revenue\"}");
    var draft =
        call(
            "ontology_create_page",
            JSON.createObjectNode()
                .put("domain", "rankdraft")
                .put("title", "Middle summary")
                .put("content", "Other text")
                .put("description", "revenue"));
    var search = call("ontology_search", JSON.createObjectNode().put("search_query", "revenue"));
    var results = search.path("results");
    assertThat(search.has("hint")).isFalse();
    assertThat(results.size()).isEqualTo(3);
    assertThat(results.get(0).path("title").asText()).isEqualTo("Revenue report");
    assertThat(results.get(1).path("id")).isEqualTo(draft.path("name"));
    assertThat(results.get(1).path("state").asText()).isEqualTo("DRAFT");
    assertThat(results.get(1).has("body")).isFalse();
    assertThat(results.get(2).path("title").asText()).isEqualTo("Archive");
    var noMatches =
        call(
            "ontology_search",
            JSON.createObjectNode().put("search_query", "revenue nonexistentterm"));
    assertThat(noMatches.path("results")).isEmpty();
    assertThat(noMatches.path("hint").asText()).contains("Every term", "fewer", "broader");
  }
}
