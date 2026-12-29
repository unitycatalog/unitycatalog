package io.unitycatalog.server.mcp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.ResponseHeaders;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** JSON-RPC protocol and model-independent tool result shaping. */
final class McpProtocol {
  private static final Logger LOGGER = LoggerFactory.getLogger(McpProtocol.class);
  private static final int MAX_NUMERIC_ID_DIGITS = 1000;
  private final OntologyTools tools = new OntologyTools();
  private final KnowledgeAccess access;
  private final String version;

  McpProtocol(KnowledgeAccess access, String version) {
    this.access = access;
    this.version = version;
  }

  HttpResponse handle(String body) {
    if (body.isBlank()) return JsonRpc.error(HttpStatus.BAD_REQUEST, null, -32700, "Parse error");
    JsonNode input;
    try {
      input =
          JsonRpc.MAPPER
              .reader()
              .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
              .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
              .readTree(body);
    } catch (JsonProcessingException e) {
      return JsonRpc.error(HttpStatus.BAD_REQUEST, null, -32700, "Parse error");
    }
    RequestId requestId = requestId(input);
    if (input == null
        || !input.isObject()
        || !input.path("jsonrpc").isTextual()
        || !"2.0".equals(input.path("jsonrpc").asText())
        || !input.path("method").isTextual()
        || !requestId.valid()) {
      return JsonRpc.error(HttpStatus.BAD_REQUEST, requestId.value(), -32600, "Invalid request");
    }
    if (!requestId.present()) return HttpResponse.of(ResponseHeaders.of(HttpStatus.ACCEPTED));
    JsonNode id = requestId.value();
    return switch (input.path("method").asText()) {
      case "initialize" -> JsonRpc.result(id, initialize(input.path("params")));
      case "ping" -> JsonRpc.result(id, object());
      case "tools/list" -> {
        ObjectNode result = object();
        result.set("tools", tools.list());
        yield JsonRpc.result(id, result);
      }
      case "tools/call" -> call(id, input.path("params"));
      default -> JsonRpc.error(HttpStatus.OK, id, -32601, "Method not found");
    };
  }

  private record RequestId(boolean present, boolean valid, JsonNode value) {}

  /** Classifies an ID once, bounding decimal expansion before building a plain integer node. */
  private static RequestId requestId(JsonNode input) {
    if (input == null || !input.isObject() || !input.has("id")) {
      return new RequestId(false, true, null);
    }
    JsonNode id = input.get("id");
    return switch (id.getNodeType()) {
      case NULL, STRING -> new RequestId(true, true, id);
      case NUMBER -> numericId(id);
      default -> new RequestId(true, false, null);
    };
  }

  private static RequestId numericId(JsonNode id) {
    BigDecimal value = id.decimalValue();
    long digits = value.signum() == 0 ? 1 : (long) value.precision() - value.scale();
    if (digits > MAX_NUMERIC_ID_DIGITS || value.stripTrailingZeros().scale() > 0) {
      return new RequestId(true, false, null);
    }
    BigInteger plain = value.signum() == 0 ? BigInteger.ZERO : value.toBigIntegerExact();
    return new RequestId(true, true, JsonRpc.MAPPER.getNodeFactory().numberNode(plain));
  }

  private HttpResponse call(JsonNode id, JsonNode params) {
    JsonNode name = params.path("name");
    JsonNode args = params.path("arguments");
    if (args.isMissingNode() || args.isNull()) args = object();
    String error =
        !params.isObject()
            ? "params must be an object"
            : !name.isTextual()
                ? "name must be a string identifying a tool"
                : tools.validationError(name.asText(), args);
    if (error != null) {
      return JsonRpc.error(HttpStatus.OK, id, -32602, "Invalid params: " + error, error);
    }
    ObjectNode result = object();
    try {
      ObjectNode content = execute(name.asText(), args);
      result.set("structuredContent", content);
      result.putArray("content").addObject().put("type", "text").put("text", content.toString());
    } catch (RuntimeException e) {
      KnowledgeAccess.Failure failure = access.classifyFailure(e);
      String message =
          switch (failure.kind()) {
            case NOT_FOUND -> notFoundMessage(name.asText(), args);
            case CLIENT -> failure.message();
            case INTERNAL -> {
              LOGGER.warn("Ontology tool {} failed", name.asText(), e);
              yield "The requested operation could not be completed.";
            }
          };
      result.put("isError", true);
      result.putArray("content").addObject().put("type", "text").put("text", message);
    }

    return JsonRpc.result(id, result);
  }

  private static String notFoundMessage(String name, JsonNode args) {
    String resource =
        switch (name) {
          case "ontology_get_asset_info" ->
              args.path("asset_type").asText() + " " + args.path("asset_id").asText();
          case "ontology_create_page" -> "domain " + args.path("domain").asText();
          default -> null;
        };
    return resource == null
        ? "Not found or not readable"
        : "Not found or not readable: " + resource;
  }

  private ObjectNode execute(String name, JsonNode args) {
    return switch (name) {
      case "ontology_search" -> search(args);
      case "ontology_get_asset_info" -> detail(args);
      case "ontology_create_page" -> create(args);
      case "ontology_submit_feedback" -> feedback(args);
      case "ontology_list_domains" -> domains(args);
      default -> throw new IllegalArgumentException("Unknown tool");
    };
  }

  private ObjectNode search(JsonNode args) {
    var page = access.search(args.path("search_query").asText(), args.path("max_results").asInt(5));
    ObjectNode result = object();
    ArrayNode rows = result.putArray("results");
    int rank = 0;
    for (var hit : page.results()) {
      ObjectNode row = rows.addObject();
      rank++;
      if (hit instanceof KnowledgeAccess.SnippetHit snippet) {
        row.put("kind", "snippet")
            .put("id", snippet.id())
            .put("title", snippet.title())
            .put("rank", rank);
        row.set("domains", tree(snippet.domains()));
        put(row, "body", snippet.body());
        row.set("synonyms", tree(snippet.synonyms()));
        put(row, "source", snippet.source());
        row.set("links", links(snippet.links(), false));
      } else if (hit instanceof KnowledgeAccess.PageHit pageHit) {
        row.put("kind", "page")
            .put("id", pageHit.id())
            .put("title", pageHit.title())
            .put("rank", rank);
        row.set("domains", tree(pageHit.domains()));
        put(row, "description", pageHit.description());
        row.set("synonyms", tree(pageHit.synonyms()));
        put(row, "state", pageHit.state());
        put(row, "page_type", pageHit.pageType());
      }
    }
    result.put("partial", page.partial());
    if (rows.isEmpty()) {
      result.put(
          "hint",
          page.partial()
              ? "No results, but the search reached a server limit and may have missed matches."
                  + " Every term must match; retry with more specific keywords (1 to 3)."
              : "No results. Every term must match; retry with fewer or broader keywords"
                  + " (1 to 3).");
    }
    return result;
  }

  private ObjectNode detail(JsonNode args) {
    String type = args.path("asset_type").asText(), id = args.path("asset_id").asText();
    if ("knowledge_page".equals(type)) {
      var page = access.page(id);
      ObjectNode result = object();
      put(result, "name", page.name());
      put(result, "domain", page.domain());
      put(result, "display_name", page.displayName());
      put(result, "description", page.description());
      put(result, "body", page.body());
      put(result, "state", page.state());
      put(result, "page_type", page.pageType());
      result.set("synonyms", tree(page.synonyms()));
      result.set("owner_ids", tree(page.ownerIds()));
      page.typedFields().forEach((field, value) -> result.set(field, tree(value)));
      result.set("asset_links", links(page.assetLinks(), true));
      return result;
    }
    var asset =
        access.asset(type, id, args.path("page_offset").asInt(0), args.path("page_size").asInt(50));
    ObjectNode result = object();
    put(result, "full_name", asset.fullName());
    put(result, "table_type", asset.tableType());
    put(result, "comment", asset.comment());
    if (asset.columns() != null) {
      ArrayNode columns = result.putArray("columns");
      for (var column : asset.columns()) {
        ObjectNode row = columns.addObject();
        put(row, "name", column.name());
        put(row, "type", column.type());
        put(row, "comment", column.comment());
      }
    }
    ArrayNode tags = result.putArray("tags");
    for (var tag : asset.tags()) {
      ObjectNode row = tags.addObject();
      put(row, "tag_key", tag.key());
      put(row, "tag_value", tag.value());
    }
    result.set("domains", tree(asset.domains()));
    if (asset.children() != null) {
      ArrayNode children = result.putArray("children");
      for (var child : asset.children()) {
        ObjectNode row = children.addObject();
        put(row, "name", child.name());
        put(row, "full_name", child.fullName());
        put(row, "type", child.type());
        put(row, "comment", child.comment());
      }
    }
    if (asset.nextPageOffset() != null) {
      if (asset.nextPageOffset() <= OntologyTools.MAX_PAGE_OFFSET) {
        result.put("next_page_offset", asset.nextPageOffset());
      } else {
        result.put("truncated", true);
      }
    }
    return result;
  }

  private ObjectNode create(JsonNode args) {
    List<KnowledgeAccess.CreateLink> links = new ArrayList<>();
    for (JsonNode link : args.path("linked_assets")) {
      links.add(
          new KnowledgeAccess.CreateLink(
              link.path("asset_type").asText(),
              link.path("asset_id").asText(),
              link.path("category").asText("RELATED_ASSETS")));
    }
    List<String> synonyms = new ArrayList<>();
    args.path("synonyms").forEach(value -> synonyms.add(value.asText()));
    var created =
        access.createPage(
            new KnowledgeAccess.CreatePage(
                args.path("title").asText(),
                args.path("content").asText(),
                args.path("domain").asText(),
                text(args, "description"),
                synonyms,
                links,
                text(args, "request_id")));
    ObjectNode result = object();
    put(result, "name", created.name());
    put(result, "display_name", created.displayName());
    put(result, "state", created.state());
    put(result, "domain", created.domain());
    ArrayNode errors = result.putArray("asset_link_errors");
    for (var error : created.assetLinkErrors()) {
      ObjectNode row = errors.addObject().put("index", error.index());
      put(row, "asset_id", error.assetId());
      put(row, "message", error.message());
    }
    return result;
  }

  private ObjectNode feedback(JsonNode args) {
    List<KnowledgeAccess.Citation> citations = new ArrayList<>();
    for (JsonNode row : args.path("citations")) {
      citations.add(
          new KnowledgeAccess.Citation(
              row.path("id").asText(),
              row.path("kind").asText(),
              row.path("rank").asInt(),
              row.has("usefulness_score") ? row.path("usefulness_score").asDouble() : null,
              text(row, "category")));
    }
    List<KnowledgeAccess.Rating> ratings = new ArrayList<>();
    for (JsonNode row : args.path("feedback")) {
      ratings.add(
          new KnowledgeAccess.Rating(
              row.path("id").asText(),
              row.path("kind").asText(),
              row.path("rating").asText(),
              row.path("reason").asText()));
    }
    access.feedback(
        new KnowledgeAccess.Feedback(
            args.path("user_question").asText(),
            args.path("search_query").asText(),
            citations,
            ratings,
            args.path("outcome").asText()));
    return object().put("accepted", true);
  }

  private ObjectNode domains(JsonNode args) {
    var page = access.listDomains(text(args, "page_token"), args.path("page_size").asInt(50));
    ObjectNode result = object();
    ArrayNode rows = result.putArray("domains");
    for (var domain : page.domains()) {
      ObjectNode row = rows.addObject();
      put(row, "name", domain.name());
      put(row, "tag_key", domain.tagKey());
      put(row, "subtitle", domain.subtitle());
      put(row, "description", domain.description());
    }
    put(result, "next_page_token", page.nextPageToken());
    return result;
  }

  private static ArrayNode links(List<KnowledgeAccess.LinkRef> refs, boolean includeScope) {
    ArrayNode result = JsonRpc.MAPPER.createArrayNode();
    for (var link : refs) {
      ObjectNode row = result.addObject();
      put(row, "category", link.category());
      put(row, "asset_type", link.assetType());
      put(row, "asset_id", link.assetId());
      if (includeScope) put(row, "asset_scope_id", link.assetScopeId());
    }
    return result;
  }

  private ObjectNode initialize(JsonNode params) {
    String requested = params.path("protocolVersion").asText();
    ObjectNode result = object();
    result.put(
        "protocolVersion",
        Set.of("2025-03-26", "2025-06-18").contains(requested) ? requested : "2025-06-18");
    result.putObject("capabilities").putObject("tools");
    result.putObject("serverInfo").put("name", "unitycatalog-ontology").put("version", version);
    result.put("instructions", "Use the tools to search and read knowledge as the current user.");
    return result;
  }

  private static ObjectNode object() {
    return JsonRpc.MAPPER.createObjectNode();
  }

  private static JsonNode tree(Object value) {
    return JsonRpc.MAPPER.valueToTree(value);
  }

  private static String text(JsonNode node, String field) {
    return node.has(field) ? node.path(field).asText() : null;
  }

  private static void put(ObjectNode node, String key, String value) {
    if (value != null) node.put(key, value);
  }
}
