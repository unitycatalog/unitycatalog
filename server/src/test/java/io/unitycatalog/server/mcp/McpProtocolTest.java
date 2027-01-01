package io.unitycatalog.server.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linecorp.armeria.common.AggregatedHttpRequest;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.RequestHeaders;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.WriterAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;

class McpProtocolTest {
  private final FakeKnowledgeAccess fake = new FakeKnowledgeAccess();
  private final McpProtocol protocol = new McpProtocol(fake, "test");

  private AggregatedHttpResponse send(String method, String params) {
    return protocol
        .handle(
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\""
                + method
                + "\",\"params\":"
                + params
                + "}")
        .aggregate()
        .join();
  }

  private JsonNode callEnvelope(String name, String args) throws Exception {
    var response = send("tools/call", "{\"name\":\"" + name + "\",\"arguments\":" + args + "}");
    return JsonRpc.MAPPER.readTree(response.contentUtf8());
  }

  private JsonNode call(String name, String args) throws Exception {
    return callEnvelope(name, args).path("result").path("structuredContent");
  }

  @Test
  void initializationAndErrors() throws Exception {
    for (String version : List.of("2025-03-26", "2025-06-18", "other")) {
      var response = send("initialize", "{\"protocolVersion\":\"" + version + "\"}");
      var result = JsonRpc.MAPPER.readTree(response.contentUtf8()).path("result");
      assertThat(result.path("protocolVersion").asText())
          .isEqualTo(version.equals("other") ? "2025-06-18" : version);
      assertThat(result.path("serverInfo").path("name").asText())
          .isEqualTo("unitycatalog-ontology");
      assertThat(result.path("serverInfo").path("version").asText()).isNotEmpty();
      assertThat(result.path("capabilities").path("tools").isObject()).isTrue();
      assertThat(result.path("capabilities").path("tools").size()).isZero();
    }
    assertThat(protocol.handle("{").aggregate().join().status().code()).isEqualTo(400);
    assertThat(protocol.handle("[]").aggregate().join().status().code()).isEqualTo(400);
    assertThat(
            protocol
                .handle("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}")
                .aggregate()
                .join()
                .contentUtf8())
        .isEmpty();
    var bad = send("tools/call", "{\"name\":\"ontology_search\",\"arguments\":{}}");
    assertThat(JsonRpc.MAPPER.readTree(bad.contentUtf8()).path("error").path("code").asInt())
        .isEqualTo(-32602);
    assertThat(fake.searchCalls).isZero();
  }

  @Test
  void resultsAreShapedFromLocalRecords() throws Exception {
    var search = call("ontology_search", "{\"search_query\":\"revenue\"}");
    assertThat(search.path("results").size()).isEqualTo(2);
    assertThat(search.path("results").get(0).path("body").asText()).isEqualTo("full text");
    assertThat(search.path("results").get(0).path("source").asText()).isEqualTo("Manual");
    assertThat(search.path("results").get(1).has("body")).isFalse();
    assertThat(search.path("results").get(1).path("rank").asInt()).isEqualTo(2);
    var page =
        call("ontology_get_asset_info", "{\"asset_type\":\"knowledge_page\",\"asset_id\":\"p\"}");
    assertThat(page.path("body").asText()).isEqualTo("page body");
    assertThat(page.path("datatype").asText()).isEqualTo("STRING");
    var table =
        call("ontology_get_asset_info", "{\"asset_type\":\"table\",\"asset_id\":\"c.s.t\"}");
    assertThat(table.path("columns").get(0).path("type").asText()).isEqualTo("STRING");
    var created =
        call("ontology_create_page", "{\"title\":\"A\",\"content\":\"B\",\"domain\":\"D\"}");
    assertThat(created.path("asset_link_errors").size()).isEqualTo(1);
    assertThat(call("ontology_list_domains", "{}").path("domains").get(0).path("tag_key").asText())
        .isEqualTo("finance");
    assertThat(
            call(
                    "ontology_submit_feedback",
                    "{\"user_question\":\"q\",\"search_query\":\"s\","
                        + "\"citations\":[],\"feedback\":[],\"outcome\":\"done\"}")
                .path("accepted")
                .asBoolean())
        .isTrue();
    assertThat(fake.feedback).isNotNull();
  }

  @Test
  void preservesAdapterOrderAndShapesDraftPage() throws Exception {
    fake.hits =
        List.of(
            new KnowledgeAccess.PageHit(
                "pages/2",
                "Second",
                List.of("domains/f"),
                "Summary",
                List.of(),
                "DRAFT",
                "DEFAULT"),
            new KnowledgeAccess.PageHit(
                "pages/1",
                "First",
                List.of("domains/f"),
                "Summary",
                List.of(),
                "PUBLISHED",
                "DEFAULT"));
    var results = call("ontology_search", "{\"search_query\":\"revenue\"}").path("results");
    assertThat(results.get(0).path("id").asText()).isEqualTo("pages/2");
    assertThat(results.get(0).path("state").asText()).isEqualTo("DRAFT");
    assertThat(results.get(0).has("body")).isFalse();
    assertThat(results.get(1).path("id").asText()).isEqualTo("pages/1");
  }

  private static final class FakeKnowledgeAccess implements KnowledgeAccess {
    private int searchCalls;
    private int calls;
    private RuntimeException failure;
    private FailureKind failureKind = FailureKind.INTERNAL;
    private Integer nextOffset;
    private List<SearchHit> hits;
    private boolean partial;

    @Override
    public Failure classifyFailure(RuntimeException error) {
      calls++;
      return new Failure(failureKind, null);
    }

    @Override
    public void recordCallerRole() {
      calls++;
    }

    private Feedback feedback;

    @Override
    public SearchPage search(String query, int maxResults) {
      searchCalls++;
      calls++;
      if (failure != null) throw failure;
      if (hits != null) return new SearchPage(hits, partial);
      var link = new LinkRef("SOURCE", "ASSET_TYPE_EXTERNAL_URL", "https://example.invalid", null);
      return new SearchPage(
          List.of(
              new SnippetHit(
                  "snippets/s",
                  "Revenue",
                  List.of("domains/f"),
                  "full text",
                  List.of(),
                  "Manual",
                  List.of(link)),
              new PageHit(
                  "pages/p",
                  "Revenue page",
                  List.of("domains/f"),
                  "Summary",
                  List.of(),
                  "DRAFT",
                  "PROPERTY")),
          false);
    }

    @Override
    public PageDetail page(String id) {
      calls++;
      return new PageDetail(
          "pages/p",
          "domains/f",
          "Revenue",
          "page body",
          "Summary",
          List.of(),
          "DRAFT",
          "PROPERTY",
          List.of("owner"),
          Map.of("datatype", "STRING"),
          List.of());
    }

    @Override
    public AssetDetail asset(String type, String id, int offset, int size) {
      calls++;
      return new AssetDetail(
          id,
          "EXTERNAL",
          "Table",
          List.of(new Column("x", "STRING", null)),
          List.of(new Tag("finance", "yes")),
          List.of("domains/f"),
          null,
          nextOffset);
    }

    @Override
    public CreateResult createPage(CreatePage input) {
      calls++;
      return new CreateResult(
          "pages/p",
          input.title(),
          "DRAFT",
          "domains/f",
          List.of(new LinkError(0, "missing", "not found")));
    }

    @Override
    public void feedback(Feedback input) {
      calls++;
      feedback = input;
    }

    @Override
    public DomainPage listDomains(String token, int size) {
      calls++;
      return new DomainPage(List.of(new DomainSummary("domains/f", "finance", null, null)), null);
    }
  }

  @Test
  void validatesAllToolArgumentsWithoutCallingAccess() throws Exception {
    String[][] invalid = {
      {"ontology_search", "{}"},
      {"ontology_search", "{\"search_query\":\"" + "x".repeat(1001) + "\"}"},
      {"ontology_search", "{\"search_query\":\"x\",\"max_results\":0}"},
      {"ontology_search", "{\"search_query\":\"x\",\"max_results\":11}"},
      {"ontology_get_asset_info", "{\"asset_type\":\"table\"}"},
      {"ontology_get_asset_info", "{\"asset_type\":\"other\",\"asset_id\":\"x\"}"},
      {
        "ontology_get_asset_info", "{\"asset_type\":\"table\",\"asset_id\":\"x\",\"page_size\":101}"
      },
      {"ontology_create_page", "{\"title\":\"x\",\"content\":\"y\"}"},
      {
        "ontology_create_page",
        "{\"title\":\"x\",\"content\":\"y\",\"domain\":\"d\",\"linked_assets\":[{}]}"
      },
      {"ontology_list_domains", "{\"page_size\":0}"},
      {
        "ontology_submit_feedback",
        "{\"user_question\":\"q\",\"search_query\":\"s\",\"citations\":[],\"feedback\":[],\"outcome\":\"\"}"
      },
      {
        "ontology_submit_feedback",
        "{\"user_question\":\"q\",\"search_query\":\"s\",\"citations\":[{\"id\":\"i\",\"kind\":\"page\",\"rank\":0}],\"feedback\":[],\"outcome\":\"ok\"}"
      },
      {
        "ontology_submit_feedback",
        "{\"user_question\":\"q\",\"search_query\":\"s\",\"citations\":[],\"feedback\":[{\"id\":\"i\",\"kind\":\"page\",\"rating\":\"bad\",\"reason\":\"r\"}],\"outcome\":\"ok\"}"
      },
      {"not_a_tool", "{}"},
      {"ontology_search", "[]"}
    };
    for (String[] value : invalid) {
      var response =
          send("tools/call", "{\"name\":\"" + value[0] + "\",\"arguments\":" + value[1] + "}");
      assertThat(response.status().code()).isEqualTo(200);
      assertThat(JsonRpc.MAPPER.readTree(response.contentUtf8()).path("error").path("code").asInt())
          .as(value[0] + " " + value[1])
          .isEqualTo(-32602);
    }
    assertThat(fake.calls).isZero();
  }

  @Test
  void malformedJsonAndInvalidRequestsPreserveUsableIds() throws Exception {
    for (String body : List.of("", "{} {}", "{")) {
      var response = protocol.handle(body).aggregate().join();
      assertThat(response.status().code()).isEqualTo(400);
      assertThat(JsonRpc.MAPPER.readTree(response.contentUtf8()).path("error").path("code").asInt())
          .isEqualTo(-32700);
    }
    var missing = protocol.handle("{\"jsonrpc\":\"2.0\",\"id\":5}").aggregate().join();
    var error = JsonRpc.MAPPER.readTree(missing.contentUtf8());
    assertThat(error.path("error").path("code").asInt()).isEqualTo(-32600);
    assertThat(error.path("id").asInt()).isEqualTo(5);
  }

  @Test
  void createSchemaRejectsMalformedRequestIdAndTooManySynonyms() throws Exception {
    var args =
        JsonRpc.MAPPER
            .createObjectNode()
            .put("title", "Title")
            .put("content", "Body")
            .put("domain", "finance")
            .put("request_id", "bad");
    var response =
        send("tools/call", "{\"name\":\"ontology_create_page\",\"arguments\":" + args + "}");
    assertThat(JsonRpc.MAPPER.readTree(response.contentUtf8()).path("error").path("code").asInt())
        .isEqualTo(-32602);
    args.remove("request_id");
    var synonyms = args.putArray("synonyms");
    for (int i = 0; i < 51; i++) synonyms.add("alias-" + i);
    response = send("tools/call", "{\"name\":\"ontology_create_page\",\"arguments\":" + args + "}");
    assertThat(JsonRpc.MAPPER.readTree(response.contentUtf8()).path("error").path("code").asInt())
        .isEqualTo(-32602);
  }

  @Test
  void toolsListHasFiveSchemasAndCallerGuidance() throws Exception {
    var response = send("tools/list", "{}");
    var tools = JsonRpc.MAPPER.readTree(response.contentUtf8()).path("result").path("tools");
    var byName = new HashMap<String, JsonNode>();
    var descriptions = new HashSet<String>();
    for (JsonNode tool : tools) {
      byName.put(tool.path("name").asText(), tool);
      assertThat(tool.path("inputSchema").path("type").asText()).isEqualTo("object");
      String description = tool.path("description").asText();
      assertThat(description).containsIgnoringCase("returns");
      descriptions.add(description);
    }
    assertThat(byName.keySet())
        .containsExactlyInAnyOrder(
            "ontology_search",
            "ontology_get_asset_info",
            "ontology_create_page",
            "ontology_submit_feedback",
            "ontology_list_domains");
    assertThat(descriptions).hasSize(5);
    assertThat(byName.get("ontology_search").path("description").asText())
        .contains(
            "snippet",
            "page",
            "permission-checked",
            "draft",
            "cite",
            "published",
            "ontology_get_asset_info",
            "ontology_submit_feedback",
            "every term",
            "1 to 3",
            "keywords",
            "key nouns",
            "sentence",
            "fewer",
            "if partial is true, even with no results, use more specific ones",
            "server limit",
            "max_results alone does not set partial");
    assertThat(byName.get("ontology_get_asset_info").path("description").asText())
        .contains(
            "permission-checked",
            "page",
            "table",
            "columns",
            "children",
            "draft",
            "cite",
            "published",
            "ontology_submit_feedback")
        .doesNotContain("ontology_get_asset_info");
    assertThat(byName.get("ontology_create_page").path("description").asText())
        .contains(
            "draft",
            "runs as the caller",
            "never publishes",
            "name",
            "display_name",
            "state",
            "domain",
            "asset_link_errors");
    assertThat(byName.get("ontology_submit_feedback").path("description").asText())
        .contains("feedback", "accepted");
    assertThat(byName.get("ontology_list_domains").path("description").asText())
        .contains(
            "permission-checked",
            "domains",
            "name",
            "tag_key",
            "subtitle",
            "description",
            "next_page_token");
    var search = byName.get("ontology_search").path("inputSchema").path("properties");
    var asset = byName.get("ontology_get_asset_info").path("inputSchema").path("properties");
    var create = byName.get("ontology_create_page").path("inputSchema").path("properties");
    var feedback = byName.get("ontology_submit_feedback").path("inputSchema").path("properties");
    var domains = byName.get("ontology_list_domains").path("inputSchema").path("properties");
    assertThat(search.path("max_results").path("default").asInt(-1)).isEqualTo(5);
    assertThat(asset.path("page_size").path("default").asInt(-1)).isEqualTo(50);
    assertThat(asset.path("page_offset").path("default").asInt(-1)).isZero();
    assertThat(domains.path("page_size").path("default").asInt(-1)).isEqualTo(50);
    assertThat(create.path("linked_assets").path("maxItems").asInt(-1)).isEqualTo(20);
    assertThat(feedback.path("citations").path("maxItems").asInt(-1)).isEqualTo(50);
    assertThat(feedback.path("feedback").path("maxItems").asInt(-1)).isEqualTo(50);
  }

  @Test
  void emptySearchProvidesTheSameRetryHintInBothContentForms() throws Exception {
    fake.hits = List.of();
    var result =
        callEnvelope("ontology_search", "{\"search_query\":\"too many words\"}").path("result");
    var structured = result.path("structuredContent");
    assertThat(structured.path("results")).isEmpty();
    assertThat(structured.path("partial")).isEqualTo(BooleanNode.FALSE);
    assertThat(structured.path("hint").asText())
        .contains("Every term", "fewer", "broader", "1 to 3")
        .doesNotContain("more specific");
    assertThat(JsonRpc.MAPPER.readTree(result.path("content").get(0).path("text").asText()))
        .isEqualTo(structured);
    fake.hits = null;
    assertThat(call("ontology_search", "{\"search_query\":\"revenue\"}").has("hint")).isFalse();
  }

  @Test
  void emptyPartialSearchSuggestsMoreSpecificKeywords() throws Exception {
    fake.hits = List.of();
    fake.partial = true;
    var result = call("ontology_search", "{\"search_query\":\"revenue\"}");
    assertThat(result.path("partial").asBoolean()).isTrue();
    assertThat(result.path("hint").asText())
        .contains("server limit", "Every term", "more specific", "1 to 3")
        .doesNotContain("fewer", "broader");
  }

  @Test
  void invalidParametersDescribeFieldAndLimit() throws Exception {
    String[][] cases = {
      {"{}", "search_query", "1000"},
      {"{\"search_query\":\"x\",\"max_results\":\"many\"}", "max_results", "1 to 10"},
      {"{\"search_query\":\"x\",\"max_results\":11}", "max_results", "1 to 10"},
      {"{\"search_query\":\"" + "x".repeat(1001) + "\"}", "search_query", "1000"}
    };
    for (String[] test : cases) {
      var error = callEnvelope("ontology_search", test[0]).path("error");
      assertThat(error.path("code").asInt()).isEqualTo(-32602);
      assertThat(error.path("message").asText())
          .startsWith("Invalid params:")
          .contains(test[1], test[2]);
      assertThat(error.path("data").asText()).contains(test[1], test[2]);
    }
    assertThat(fake.calls).isZero();
  }

  @Test
  void invalidNestedAndUnknownFieldsAreNamedWithoutUnboundedEcho() throws Exception {
    var invalidAsset =
        callEnvelope("ontology_get_asset_info", "{\"asset_type\":\"snippet\",\"asset_id\":\"x\"}")
            .path("error");
    assertThat(invalidAsset.path("code").asInt()).isEqualTo(-32602);
    assertThat(invalidAsset.path("message").asText())
        .contains("asset_type", "catalog", "schema", "table", "knowledge_page");
    var invalidRating =
        callEnvelope(
                "ontology_submit_feedback",
                "{\"user_question\":\"q\",\"search_query\":\"s\",\"citations\":[],"
                    + "\"feedback\":[{\"id\":\"p\",\"kind\":\"page\","
                    + "\"rating\":\"meh\",\"reason\":\"r\"}],\"outcome\":\"ok\"}")
            .path("error");
    assertThat(invalidRating.path("code").asInt()).isEqualTo(-32602);
    assertThat(invalidRating.path("message").asText())
        .contains("feedback[0].rating", "positive", "negative");
    var args =
        JsonRpc.MAPPER.createObjectNode().put("search_query", "x").put("x".repeat(5000), true);
    var unknown = callEnvelope("ontology_search", args.toString()).path("error");
    assertThat(unknown.path("code").asInt()).isEqualTo(-32602);
    assertThat(unknown.path("message").asText()).contains("x".repeat(32)).hasSizeLessThan(256);
    assertThat(unknown.path("data").asText()).hasSizeLessThan(256);
    String key = "x".repeat(127) + "😀" + "y".repeat(200);
    args.removeAll().put("search_query", "x").put(key, true);
    var unicodeKey = callEnvelope("ontology_search", args.toString()).path("error");
    assertThat(unicodeKey.path("message").asText()).contains("x".repeat(127) + "...");
    assertThat(fake.calls).isZero();
  }

  @Test
  void linkedAssetsEnforceTheirInputBound() throws Exception {
    var page =
        JsonRpc.MAPPER
            .createObjectNode()
            .put("title", "Title")
            .put("content", "Body")
            .put("domain", "finance");
    var links = page.putArray("linked_assets");
    for (int i = 0; i < 20; i++) {
      links.addObject().put("asset_type", "url").put("asset_id", "https://example.invalid/" + i);
    }
    var acceptedPage = callEnvelope("ontology_create_page", page.toString());
    assertThat(acceptedPage.has("result")).isTrue();
    int calls = fake.calls;
    links.addObject().put("asset_type", "url").put("asset_id", "https://example.invalid/21");
    var rejectedPage = callEnvelope("ontology_create_page", page.toString()).path("error");
    assertThat(rejectedPage.path("code").asInt()).isEqualTo(-32602);
    assertThat(rejectedPage.path("message").asText()).contains("linked_assets", "20");
    assertThat(fake.calls).isEqualTo(calls);
  }

  @Test
  void citationsEnforceTheirInputBound() throws Exception {
    var feedback =
        JsonRpc.MAPPER
            .createObjectNode()
            .put("user_question", "q")
            .put("search_query", "s")
            .put("outcome", "done");
    var citations = feedback.putArray("citations");
    feedback.putArray("feedback");
    for (int i = 0; i < 50; i++) {
      citations.addObject().put("id", "p" + i).put("kind", "page").put("rank", 1);
    }
    var acceptedCitations = callEnvelope("ontology_submit_feedback", feedback.toString());
    assertThat(
            acceptedCitations.path("result").path("structuredContent").path("accepted").asBoolean())
        .isTrue();
    assertThat(fake.feedback.citations()).hasSize(50);
    int calls = fake.calls;
    citations.addObject().put("id", "extra").put("kind", "page").put("rank", 1);
    var rejectedCitations =
        callEnvelope("ontology_submit_feedback", feedback.toString()).path("error");
    assertThat(rejectedCitations.path("code").asInt()).isEqualTo(-32602);
    assertThat(rejectedCitations.path("message").asText()).contains("citations", "50");
    assertThat(fake.calls).isEqualTo(calls);
  }

  @Test
  void feedbackEntriesEnforceTheirInputBound() throws Exception {
    var feedback =
        JsonRpc.MAPPER
            .createObjectNode()
            .put("user_question", "q")
            .put("search_query", "s")
            .put("outcome", "done");
    feedback.putArray("citations");
    var ratings = feedback.putArray("feedback");
    for (int i = 0; i < 50; i++) {
      ratings
          .addObject()
          .put("id", "p" + i)
          .put("kind", "page")
          .put("rating", "positive")
          .put("reason", "useful");
    }
    var acceptedRatings = callEnvelope("ontology_submit_feedback", feedback.toString());
    assertThat(
            acceptedRatings.path("result").path("structuredContent").path("accepted").asBoolean())
        .isTrue();
    assertThat(fake.feedback.feedback()).hasSize(50);
    int calls = fake.calls;
    ratings
        .addObject()
        .put("id", "extra")
        .put("kind", "page")
        .put("rating", "positive")
        .put("reason", "useful");
    var rejectedRatings =
        callEnvelope("ontology_submit_feedback", feedback.toString()).path("error");
    assertThat(rejectedRatings.path("code").asInt()).isEqualTo(-32602);
    assertThat(rejectedRatings.path("message").asText()).contains("feedback", "50");
    assertThat(fake.calls).isEqualTo(calls);
  }

  @Test
  void nonLoopbackOriginIsRejected() {
    var request =
        RequestHeaders.builder(HttpMethod.POST, "/")
            .scheme("http")
            .authority("example.invalid")
            .add(HttpHeaderNames.ORIGIN, "https://example.invalid")
            .build();
    var service = new OntologyMcpService(fake);
    var response = service.post(AggregatedHttpRequest.of(request)).aggregate().join();
    assertThat(response.status().code()).isEqualTo(403);
  }

  @Test
  void missingOrNullArgumentsBecomeEmptyObject() throws Exception {
    for (String params :
        List.of(
            "{\"name\":\"ontology_list_domains\"}",
            "{\"name\":\"ontology_list_domains\",\"arguments\":null}")) {
      JsonNode result = JsonRpc.MAPPER.readTree(send("tools/call", params).contentUtf8());
      assertThat(result.path("result").path("structuredContent").path("domains").size())
          .isEqualTo(1);
    }
  }

  @Test
  void integralNumbersAndIdsFollowJsonSchema() throws Exception {
    for (String value : List.of("10", "10.0")) {
      JsonNode result =
          JsonRpc.MAPPER.readTree(
              send(
                      "tools/call",
                      "{\"name\":\"ontology_list_domains\",\"arguments\":{\"page_size\":"
                          + value
                          + "}}")
                  .contentUtf8());
      assertThat(result.has("result")).as(value).isTrue();
    }
    for (String value : List.of("5.5", "\"10\"", "true", "null", "1e20")) {
      JsonNode result =
          JsonRpc.MAPPER.readTree(
              send(
                      "tools/call",
                      "{\"name\":\"ontology_list_domains\",\"arguments\":{\"page_size\":"
                          + value
                          + "}}")
                  .contentUtf8());
      assertThat(result.path("error").path("code").asInt()).as(value).isEqualTo(-32602);
    }
    for (String id : List.of("5.5", "{}", "[]", "true")) {
      JsonNode result =
          JsonRpc.MAPPER.readTree(
              protocol
                  .handle("{\"jsonrpc\":\"2.0\",\"id\":" + id + ",\"method\":\"ping\"}")
                  .aggregate()
                  .join()
                  .contentUtf8());
      assertThat(result.path("error").path("code").asInt()).as(id).isEqualTo(-32600);
    }
    for (String id : List.of("\"token\"", "10", "10.0", "9007199254740993.0", "1e20")) {
      JsonNode result =
          JsonRpc.MAPPER.readTree(
              protocol
                  .handle("{\"jsonrpc\":\"2.0\",\"id\":" + id + ",\"method\":\"ping\"}")
                  .aggregate()
                  .join()
                  .contentUtf8());
      if (id.startsWith("\"")) {
        assertThat(result.path("id").asText()).isEqualTo("token");
      } else {
        assertThat(result.path("id").decimalValue()).isEqualByComparingTo(new BigDecimal(id));
      }
      assertThat(result.has("result")).isTrue();
    }
  }

  @Test
  void textLengthsCountUnicodeCodePoints() throws Exception {
    var args = JsonRpc.MAPPER.createObjectNode().put("search_query", "😀".repeat(1000));
    JsonNode result =
        JsonRpc.MAPPER.readTree(
            send("tools/call", "{\"name\":\"ontology_search\",\"arguments\":" + args + "}")
                .contentUtf8());
    assertThat(result.has("result")).isTrue();
    args.put("search_query", "😀".repeat(1001));
    result =
        JsonRpc.MAPPER.readTree(
            send("tools/call", "{\"name\":\"ontology_search\",\"arguments\":" + args + "}")
                .contentUtf8());
    assertThat(result.path("error").path("code").asInt()).isEqualTo(-32602);
  }

  @Test
  void pageOffsetIsBounded() throws Exception {
    for (int offset : new int[] {10000, 10001}) {
      JsonNode result =
          JsonRpc.MAPPER.readTree(
              send(
                      "tools/call",
                      "{\"name\":\"ontology_get_asset_info\",\"arguments\":{\"asset_type\":\"table\","
                          + "\"asset_id\":\"c.s.t\",\"page_offset\":"
                          + offset
                          + "}}")
                  .contentUtf8());
      if (offset == 10000) assertThat(result.has("result")).isTrue();
      else assertThat(result.path("error").path("code").asInt()).isEqualTo(-32602);
    }
  }

  @Test
  void loopbackOriginsDoNotDependOnHostOrPort() {
    for (String origin :
        List.of(
            "http://localhost:5173",
            "http://[::1]:8080",
            "http://127.2.3.4",
            "ftp://localhost:1234",
            "http://127.255.255.255")) {
      var headers =
          RequestHeaders.builder(HttpMethod.POST, "/")
              .scheme("http")
              .authority("other.invalid")
              .add(HttpHeaderNames.ORIGIN, origin)
              .build();
      var request =
          AggregatedHttpRequest.of(
              headers, HttpData.ofUtf8("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"));
      assertThat(new OntologyMcpService(fake).post(request).aggregate().join().status().code())
          .as(origin)
          .isEqualTo(200);
    }
    for (String origin :
        List.of(
            "http://evil.example", "null", "http://localhost.evil.example", "http://127.0.0.256")) {
      var headers =
          RequestHeaders.builder(HttpMethod.POST, "/")
              .scheme("http")
              .authority("other.invalid")
              .add(HttpHeaderNames.ORIGIN, origin)
              .build();
      assertThat(
              new OntologyMcpService(fake)
                  .post(AggregatedHttpRequest.of(headers))
                  .aggregate()
                  .join()
                  .status()
                  .code())
          .as(origin)
          .isEqualTo(403);
    }
  }

  @Test
  void feedbackTextLimitsUseCodePoints() throws Exception {
    var args =
        JsonRpc.MAPPER
            .createObjectNode()
            .put("user_question", "😀".repeat(2000))
            .put("search_query", "😀".repeat(1000))
            .put("outcome", "😀".repeat(200));
    args.putArray("citations");
    args.putArray("feedback")
        .addObject()
        .put("id", "pages/x")
        .put("kind", "page")
        .put("rating", "positive")
        .put("reason", "😀".repeat(2000));
    String params = "{\"name\":\"ontology_submit_feedback\",\"arguments\":" + args + "}";
    JsonNode result = JsonRpc.MAPPER.readTree(send("tools/call", params).contentUtf8());
    assertThat(result.path("result").path("structuredContent").path("accepted").asBoolean())
        .isTrue();
    args.put("outcome", "😀".repeat(201));
    result =
        JsonRpc.MAPPER.readTree(
            send("tools/call", "{\"name\":\"ontology_submit_feedback\",\"arguments\":" + args + "}")
                .contentUtf8());
    assertThat(result.path("error").path("code").asInt()).isEqualTo(-32602);
    args.put("outcome", "ok");
    args.put("user_question", "😀".repeat(2001));
    result =
        JsonRpc.MAPPER.readTree(
            send("tools/call", "{\"name\":\"ontology_submit_feedback\",\"arguments\":" + args + "}")
                .contentUtf8());
    assertThat(result.path("error").path("code").asInt()).isEqualTo(-32602);
    args.put("user_question", "ok");
    ((ObjectNode) args.path("feedback").get(0)).put("reason", "😀".repeat(2001));
    result =
        JsonRpc.MAPPER.readTree(
            send("tools/call", "{\"name\":\"ontology_submit_feedback\",\"arguments\":" + args + "}")
                .contentUtf8());
    assertThat(result.path("error").path("code").asInt()).isEqualTo(-32602);
  }

  @Test
  void unexpectedToolFailureIsLoggedButNotExposed() throws Exception {
    var output = new StringWriter();
    var appender =
        WriterAppender.newBuilder()
            .setName("mcp-failure-test")
            .setLayout(PatternLayout.newBuilder().setPattern("%level %msg%n%throwable").build())
            .setTarget(output)
            .build();
    var logger = (Logger) LogManager.getLogger(McpProtocol.class);
    var level = logger.getLevel();
    appender.start();
    try {
      Configurator.setLevel(logger.getName(), Level.WARN);
      logger.addAppender(appender);
      fake.failure = new IllegalStateException("private internal detail");
      var response =
          send(
              "tools/call",
              "{\"name\":\"ontology_search\"," + "\"arguments\":{\"search_query\":\"query\"}}");
      var result = JsonRpc.MAPPER.readTree(response.contentUtf8()).path("result");
      assertThat(result.path("isError").asBoolean()).isTrue();
      assertThat(result.toString()).doesNotContain("private internal detail");
      assertThat(output.toString())
          .contains("WARN", "IllegalStateException", "private internal detail");
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), level);
      appender.stop();
    }
  }

  @Test
  void numericIdsArePlainBoundedIntegers() throws Exception {
    for (String id : List.of("10.0", "1E+1", "9007199254740993.0", "1e20", "1e999")) {
      var response =
          protocol
              .handle("{\"jsonrpc\":\"2.0\",\"id\":" + id + ",\"method\":\"ping\"}")
              .aggregate()
              .join();
      JsonNode body = JsonRpc.MAPPER.readTree(response.contentUtf8());
      assertThat(body.path("id").isIntegralNumber()).as(id).isTrue();
      assertThat(body.path("id").bigIntegerValue())
          .isEqualTo(new BigDecimal(id).toBigIntegerExact());
    }
    var zero =
        protocol
            .handle("{\"jsonrpc\":\"2.0\",\"id\":0e1000000000,\"method\":\"ping\"}")
            .aggregate()
            .join();
    assertThat(JsonRpc.MAPPER.readTree(zero.contentUtf8()).path("id").isIntegralNumber()).isTrue();
    assertThat(JsonRpc.MAPPER.readTree(zero.contentUtf8()).path("id").asInt()).isZero();
    for (String id : List.of("1e1000", "1e1000000000")) {
      var huge =
          protocol
              .handle("{\"jsonrpc\":\"2.0\",\"id\":" + id + ",\"method\":\"ping\"}")
              .aggregate()
              .join();
      assertThat(huge.status().code()).isEqualTo(400);
      assertThat(JsonRpc.MAPPER.readTree(huge.contentUtf8()).path("error").path("code").asInt())
          .isEqualTo(-32600);
    }
  }

  @Test
  void continuationNeverExceedsOffsetCap() throws Exception {
    fake.nextOffset = 10000;
    var args = "{\"asset_type\":\"schema\",\"asset_id\":\"c.s\"}";
    var within = call("ontology_get_asset_info", args);
    assertThat(within.path("next_page_offset").asInt()).isEqualTo(10000);
    assertThat(within.has("truncated")).isFalse();
    fake.nextOffset = 10001;
    var beyond = call("ontology_get_asset_info", args);
    assertThat(beyond.has("next_page_offset")).isFalse();
    assertThat(beyond.path("truncated").asBoolean()).isTrue();
  }

  @Test
  void createPageSchemaDescribesRepositoryUnitsWithoutMaxLength() throws Exception {
    var tools =
        JsonRpc.MAPPER
            .readTree(send("tools/list", "{}").contentUtf8())
            .path("result")
            .path("tools");
    JsonNode search = null, create = null;
    for (JsonNode tool : tools) {
      if (tool.path("name").asText().equals("ontology_search")) search = tool;
      if (tool.path("name").asText().equals("ontology_create_page")) create = tool;
    }
    assertThat(search).isNotNull();
    assertThat(create).isNotNull();
    var question = search.path("inputSchema").path("properties").path("user_question");
    assertThat(question.path("description").asText()).contains("optional", "ranking");
    assertThat(search.path("inputSchema").path("required").toString())
        .doesNotContain("user_question");
    var props = create.path("inputSchema").path("properties");
    for (String field : List.of("title", "description", "content")) {
      assertThat(props.path(field).has("maxLength")).as(field).isFalse();
    }
    assertThat(props.path("title").path("description").asText()).contains("200", "UTF-16");
    assertThat(props.path("description").path("description").asText()).contains("4096", "UTF-16");
    assertThat(props.path("content").path("description").asText()).contains("1 MiB", "UTF-8");
    assertThat(call("ontology_search", "{\"search_query\":\"revenue\"}"))
        .isEqualTo(
            call(
                "ontology_search",
                "{\"search_query\":\"revenue\"," + "\"user_question\":\"different context\"}"));
  }

  @Test
  void noAssetNotFoundDoesNotNameTool() throws Exception {
    fake.failure = new IllegalStateException("test");
    fake.failureKind = KnowledgeAccess.FailureKind.NOT_FOUND;
    var response =
        send(
            "tools/call",
            "{\"name\":\"ontology_search\"," + "\"arguments\":{\"search_query\":\"x\"}}");
    var result = JsonRpc.MAPPER.readTree(response.contentUtf8()).path("result");
    assertThat(result.path("isError").asBoolean()).isTrue();
    assertThat(result.path("content").get(0).path("text").asText())
        .isEqualTo("Not found or not readable");
  }
}
