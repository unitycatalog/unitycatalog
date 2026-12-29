package io.unitycatalog.server.mcp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.LinkedHashMap;
import java.util.Map;

/** Published tool schemas and their corresponding argument validation. */
final class OntologyTools {
  static final int MAX_PAGE_OFFSET = 10000;
  private static final int MAX_LINKED_ASSETS = 20;
  private static final int MAX_FEEDBACK_ITEMS = 50;
  private final Map<String, ObjectNode> schemas = new LinkedHashMap<>();

  OntologyTools() {
    var search = object();
    property(
        search,
        "search_query",
        string(0, 1000).put("description", "Search keywords; every term must match."));
    property(
        search,
        "user_question",
        string(0, 2000)
            .put("description", "An optional question for context; it does not affect ranking."));
    property(search, "max_results", integer(1, 10).put("default", 5));
    required(search, "search_query");
    schemas.put("ontology_search", search);

    var asset = object();
    property(
        asset,
        "asset_type",
        enumeration("catalog", "schema", "table", "knowledge_page")
            .put("description", "The type of resource to read."));
    property(asset, "asset_id", string(1, 2048).put("description", "The resource name or ID."));
    property(asset, "page_offset", integer(0, MAX_PAGE_OFFSET).put("default", 0));
    property(
        asset,
        "page_size",
        integer(1, 100)
            .put("default", 50)
            .put("description", "Maximum number of catalog or schema children."));
    required(asset, "asset_type", "asset_id");
    schemas.put("ontology_get_asset_info", asset);

    var link = object();
    property(link, "asset_type", enumeration("table", "url", "page"));
    property(link, "asset_id", string(1, 2048));
    property(link, "category", enumeration("RELATED_ASSETS", "SOURCE"));
    required(link, "asset_type", "asset_id");
    var create = object();
    property(create, "title", repositoryString("Title: 1 to 200 UTF-16 code units."));
    property(create, "content", repositoryString("Content: at most 1 MiB of UTF-8."));
    property(create, "domain", string(1, 255));
    property(
        create, "description", repositoryString("Description: at most 4096 UTF-16 code units."));
    property(create, "synonyms", array(string(1, 200)).put("maxItems", 50));
    property(create, "linked_assets", array(link).put("maxItems", MAX_LINKED_ASSETS));
    property(
        create,
        "request_id",
        string(36, 36)
            .put(
                "pattern",
                "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-4[0-9a-fA-F]{3}-"
                    + "[89aAbB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$"));
    required(create, "title", "content", "domain");
    schemas.put("ontology_create_page", create);

    var citation = object();
    property(citation, "id", string(1, 2048));
    property(citation, "kind", enumeration("snippet", "page"));
    property(citation, "rank", integer(1, Integer.MAX_VALUE));
    property(citation, "usefulness_score", number(0, 1));
    property(citation, "category", enumeration("SQL_PATTERN", "BUSINESS_CONCEPT", "SEARCH_GUIDE"));
    required(citation, "id", "kind", "rank");
    var entry = object();
    property(entry, "id", string(1, 2048));
    property(entry, "kind", enumeration("snippet", "page"));
    property(entry, "rating", enumeration("positive", "negative"));
    property(entry, "reason", string(0, 2000));
    required(entry, "id", "kind", "rating", "reason");
    var feedback = object();
    property(feedback, "user_question", string(0, 2000));
    property(feedback, "search_query", string(0, 1000));
    property(feedback, "citations", array(citation).put("maxItems", MAX_FEEDBACK_ITEMS));
    property(feedback, "feedback", array(entry).put("maxItems", MAX_FEEDBACK_ITEMS));
    property(feedback, "outcome", string(1, 200));
    required(feedback, "user_question", "search_query", "citations", "feedback", "outcome");
    schemas.put("ontology_submit_feedback", feedback);

    var domains = object();
    property(domains, "page_token", string(1, 2048));
    property(
        domains,
        "page_size",
        integer(1, 100)
            .put("default", 50)
            .put("description", "Maximum number of domains to return."));
    schemas.put("ontology_list_domains", domains);
  }

  ArrayNode list() {
    ArrayNode tools = JsonRpc.MAPPER.createArrayNode();
    schemas.forEach(
        (name, schema) -> {
          ObjectNode tool = tools.addObject();
          tool.put("name", name);
          tool.put("description", description(name));
          tool.set("inputSchema", schema);
        });
    return tools;
  }

  /** Returns a validation detail, or null for valid arguments. */
  String validationError(String name, JsonNode value) {
    ObjectNode schema = schemas.get(name);
    return schema == null
        ? "name must identify a known tool"
        : invalidValue(schema, value, "arguments");
  }

  private static String description(String name) {
    return switch (name) {
      case "ontology_search" ->
          "Returns ranked snippets with body, source and links where available, and page summaries,"
              + " kind, id, title, rank and domains, plus a partial flag; every term must match."
              + " Send 1 to 3 keywords (the key nouns, not a sentence). If nothing matches, retry"
              + " with fewer or broader keywords; if partial is true, even with no results, use"
              + " more specific ones: a server limit may have cut off matches. max_results alone"
              + " does not set partial. Results are permission-checked. Page summaries"
              + " may be drafts: read them with ontology_get_asset_info before relying on them and"
              + " cite sources. Prefer published pages when sources disagree. Call"
              + " ontology_submit_feedback once after using results.";
      case "ontology_get_asset_info" ->
          "Returns a permission-checked page with full body and links, a table with columns, "
              + "or a catalog or schema with paged children, tags and domains. Pages may be "
              + "drafts; cite sources and prefer published pages when sources disagree. Child "
              + "page offsets are capped at 10000; truncated is true when a continuation would "
              + "exceed the cap. Call ontology_submit_feedback once after using results.";
      case "ontology_create_page" ->
          "Returns name, display_name, state, domain and asset_link_errors for a caller-owned "
              + "draft with optional links; it runs as the caller and never publishes the page.";
      case "ontology_submit_feedback" ->
          "Records feedback on search results and returns {accepted: true} when it is logged.";
      default ->
          "Returns the domains the caller can see, permission-checked, with name, tag_key, "
              + "subtitle and description, plus next_page_token when more results remain.";
    };
  }

  private static String invalidValue(JsonNode schema, JsonNode value, String path) {
    if (value == null) return path + " must be " + expected(schema);
    String type = schema.path("type").asText();
    boolean typeMatches =
        switch (type) {
          case "object" -> value.isObject();
          case "array" -> value.isArray();
          case "string" -> value.isTextual();
          case "integer" -> isIntegral(value) && value.canConvertToInt();
          case "number" -> value.isNumber() && Double.isFinite(value.asDouble());
          default -> false;
        };
    if (!typeMatches) return path + " must be " + expected(schema);
    if (value.isObject()) {
      for (JsonNode key : schema.path("required")) {
        String field = key.asText();
        if (!value.has(field)) {
          return childPath(path, field)
              + " is required and must be "
              + expected(schema.path("properties").path(field));
        }
      }
      var fields = value.fields();
      while (fields.hasNext()) {
        var field = fields.next();
        JsonNode property = schema.path("properties").get(field.getKey());
        if (property == null) {
          return childPath(path, displayField(field.getKey())) + " is not an allowed field";
        }
        String fieldPath = childPath(path, field.getKey());
        String error = invalidValue(property, field.getValue(), fieldPath);
        if (error != null) return error;
      }
    } else if (value.isArray()) {
      if (schema.has("maxItems") && value.size() > schema.path("maxItems").asInt()) {
        return path + " must contain at most " + schema.path("maxItems").asInt() + " items";
      }
      for (int i = 0; i < value.size(); i++) {
        String error = invalidValue(schema.path("items"), value.get(i), path + "[" + i + "]");
        if (error != null) return error;
      }
    } else if (value.isTextual()) {
      int length = value.asText().codePointCount(0, value.asText().length());
      int min = schema.path("minLength").asInt(0);
      int max = schema.path("maxLength").asInt(Integer.MAX_VALUE);
      if (length < min) return path + " must be at least " + min + " characters";
      if (length > max) return path + " must be at most " + max + " characters";
      if (schema.has("pattern") && !value.asText().matches(schema.path("pattern").asText())) {
        return path + " must match the required format (" + expected(schema) + ")";
      }
      if (schema.has("enum")) {
        boolean found = false;
        for (JsonNode item : schema.path("enum")) {
          if (item.equals(value)) found = true;
        }
        if (!found) return path + " must be " + expected(schema);
      }
    } else if (value.isNumber()) {
      if (value.asDouble() < schema.path("minimum").asDouble(Double.NEGATIVE_INFINITY)
          || value.asDouble() > schema.path("maximum").asDouble(Double.POSITIVE_INFINITY)) {
        return path + " must be " + expected(schema);
      }
    }
    return null;
  }

  private static String childPath(String path, String field) {
    return "arguments".equals(path) ? field : path + "." + field;
  }

  /** Bounds caller-supplied unknown keys in error messages without splitting a surrogate pair. */
  private static String displayField(String field) {
    int limit = 128;
    if (field.length() <= limit) return field;
    if (Character.isHighSurrogate(field.charAt(limit - 1))
        && Character.isLowSurrogate(field.charAt(limit))) {
      limit--;
    }
    return field.substring(0, limit) + "...";
  }

  private static String expected(JsonNode schema) {
    return switch (schema.path("type").asText()) {
      case "object" -> "an object";
      case "array" ->
          schema.has("maxItems")
              ? "an array of at most " + schema.path("maxItems").asInt() + " items"
              : "an array";
      case "integer" ->
          "an integer from "
              + schema.path("minimum").asText()
              + " to "
              + schema.path("maximum").asText();
      case "number" ->
          "a number from "
              + schema.path("minimum").asText()
              + " to "
              + schema.path("maximum").asText();
      case "string" -> expectedString(schema);
      default -> "a valid value";
    };
  }

  private static String expectedString(JsonNode schema) {
    if (schema.has("enum")) {
      StringBuilder choices = new StringBuilder("one of ");
      for (JsonNode choice : schema.path("enum")) {
        if (choices.length() > "one of ".length()) choices.append(", ");
        choices.append(choice.asText());
      }
      return choices.toString();
    }
    if (schema.has("maxLength")) {
      int min = schema.path("minLength").asInt(0);
      int max = schema.path("maxLength").asInt();
      if (min == max) return "a string of " + max + " characters";
      if (min == 0) return "a string of at most " + max + " characters";
      return "a string from " + min + " to " + max + " characters";
    }
    return schema.has("description")
        ? "a string (" + schema.path("description").asText() + ")"
        : "a string";
  }

  static boolean isIntegral(JsonNode value) {
    return value != null
        && value.isNumber()
        && value.decimalValue().stripTrailingZeros().scale() <= 0;
  }

  private static ObjectNode object() {
    ObjectNode result = JsonRpc.MAPPER.createObjectNode().put("type", "object");
    result.putObject("properties");
    result.put("additionalProperties", false);
    return result;
  }

  private static ObjectNode repositoryString(String description) {
    return JsonRpc.MAPPER.createObjectNode().put("type", "string").put("description", description);
  }

  private static ObjectNode string(int min, int max) {
    return JsonRpc.MAPPER
        .createObjectNode()
        .put("type", "string")
        .put("minLength", min)
        .put("maxLength", max);
  }

  private static ObjectNode enumeration(String... values) {
    ObjectNode result = string(1, 100);
    ArrayNode options = result.putArray("enum");
    for (String value : values) options.add(value);
    return result;
  }

  private static ObjectNode integer(int min, int max) {
    return JsonRpc.MAPPER
        .createObjectNode()
        .put("type", "integer")
        .put("minimum", min)
        .put("maximum", max);
  }

  private static ObjectNode number(double min, double max) {
    return JsonRpc.MAPPER
        .createObjectNode()
        .put("type", "number")
        .put("minimum", min)
        .put("maximum", max);
  }

  private static ObjectNode array(ObjectNode items) {
    ObjectNode result = JsonRpc.MAPPER.createObjectNode().put("type", "array");
    result.set("items", items);
    return result;
  }

  private static void property(ObjectNode object, String name, ObjectNode value) {
    ((ObjectNode) object.path("properties")).set(name, value);
  }

  private static void required(ObjectNode object, String... names) {
    ArrayNode required = object.putArray("required");
    for (String name : names) required.add(name);
  }
}
