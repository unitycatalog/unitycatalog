package io.unitycatalog.server.service.knowledge;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.knowledge.AssetResolver.ResolvedAsset;
import io.unitycatalog.server.persist.knowledge.KnowledgeExportRepository.AssetKey;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Serializes already-authorized export records into a self-contained Turtle page. */
final class KnowledgeTurtle {
  private static final Logger LOGGER = LoggerFactory.getLogger(KnowledgeTurtle.class);
  private static final ObjectMapper JSON = new ObjectMapper();
  private final String base;
  private final Map<AssetKey, ResolvedAsset> assets;
  private final StringBuilder declarations = new StringBuilder();
  private final Set<String> declared = new HashSet<>();

  KnowledgeTurtle(String base, Map<AssetKey, ResolvedAsset> assets) {
    try {
      if (!(base.endsWith(":") || base.endsWith("/") || base.endsWith("#"))
          || !StandardCharsets.UTF_8.newEncoder().canEncode(base)
          || !URI.create(base).isAbsolute()) throw new IllegalArgumentException();
    } catch (IllegalArgumentException | NullPointerException e) {
      throw new BaseException(ErrorCode.INTERNAL, "Invalid server.knowledge.iri-base");
    }
    this.base = base;
    this.assets = assets;
  }

  String render(List<String> lines, String next) {
    StringBuilder out = new StringBuilder();
    out.append("@prefix skos: <http://www.w3.org/2004/02/skos/core#> .\n")
        .append("@prefix dcterms: <http://purl.org/dc/terms/> .\n")
        .append("@prefix dcat: <http://www.w3.org/ns/dcat#> .\n")
        .append("@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .\n")
        .append("@prefix owl: <http://www.w3.org/2002/07/owl#> .\n")
        .append("@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n")
        .append("@prefix uc: <https://unitycatalog.io/ns/knowledge#> .\n\n");
    for (String line : lines) {
      try {
        JsonNode root = JSON.readTree(line);
        if (root.has("domain")) {
          domain(out, root.get("domain"));
        } else if (root.has("page")) {
          page(out, root.get("page"));
        } else if (root.has("asset_link")) {
          pageLink(out, root.get("asset_link"));
        }
      } catch (JsonProcessingException e) {
        throw new IllegalStateException("Cannot serialize export record", e);
      }
    }
    out.append(declarations);
    out.append("[] a uc:ExportPage");
    if (next != null) out.append(" ; uc:nextPageToken ").append(literal(next));
    return out.append(" .\n").toString();
  }

  private void domain(StringBuilder out, JsonNode value) {
    Node node = new Node(resource(value.path("name").asText()), "skos:ConceptScheme, uc:Domain");
    text(node, value, "tag_key", "skos:prefLabel");
    text(node, value, "tag_key", "uc:tagKey");
    text(node, value, "description", "dcterms:description");
    text(node, value, "subtitle", "uc:subtitle");
    if (value.hasNonNull("effective_draft")) {
      node.prop("uc:draft", value.get("effective_draft").asBoolean() ? "true" : "false");
    }
    JsonNode icon = value.path("icon");
    if (icon.isObject()) {
      Blank blank = new Blank();
      blank.text("uc:name", icon.path("name"));
      blank.text("uc:color", icon.path("color"));
      node.prop("uc:icon", blank.value());
    }
    times(node, value);
    out.append(node.finish());
  }

  private void page(StringBuilder out, JsonNode value) {
    Node node = new Node(resource(value.path("name").asText()), "skos:Concept, uc:Page");
    ref(node, value, "domain", "skos:inScheme");
    text(node, value, "display_name", "skos:prefLabel");
    texts(node, value.path("synonyms"), "skos:altLabel");
    text(node, value, "description", "skos:definition");
    text(node, value, "body", "skos:scopeNote");
    texts(node, value.path("owner_ids"), "uc:ownerId");
    enumeration(node, value, "state", "uc:state");
    typedPage(node, value);
    times(node, value);
    out.append(node.finish());
  }

  private void typedPage(Node node, JsonNode value) {
    String type = value.path("page_type").asText("DEFAULT");
    switch (type) {
      case "DEFAULT" -> node.prop("uc:pageType", "uc:DefaultPage");
      case "CLASS" -> {
        node.prop("uc:pageType", "uc:ClassPage");
        node.prop("a", "owl:Class");
      }
      case "PROPERTY" -> {
        node.prop("uc:pageType", "uc:PropertyPage");
        node.prop("a", "owl:DatatypeProperty");
        ref(node, value, "applies_to", "rdfs:domain");
        if (value.hasNonNull("datatype")) {
          String range = datatype(value.get("datatype").asText());
          if (range != null) node.prop("rdfs:range", range);
        }
        pageMapping(node, value);
      }
      case "RELATIONSHIP" -> {
        node.prop("uc:pageType", "uc:RelationshipPage");
        node.prop("a", "owl:ObjectProperty");
        ref(node, value, "origin", "rdfs:domain");
        ref(node, value, "destination", "rdfs:range");
        if (value.hasNonNull("cardinality")) cardinality(node, value.get("cardinality").asText());
        text(node, value, "axioms", "uc:axioms");
      }
      default -> LOGGER.warn("Unknown page type in Turtle export; retaining base page terms");
    }
    if (Set.of("CLASS", "PROPERTY", "RELATIONSHIP").contains(type)) {
      text(node, value, "display_name", "rdfs:label");
      text(node, value, "description", "rdfs:comment");
    }
  }

  private void pageMapping(Node node, JsonNode value) {
    JsonNode mapping = value.path("data_mapping");
    if (!mapping.isObject()) return;
    String mapped = target(mapping);
    if (mapped == null) {
      LOGGER.warn(
          "Skipping export page mapping {} with unresolved asset type {}",
          value.path("name").asText(),
          mapping.path("asset_type").asText());
      return;
    }
    node.prop("uc:mapsTo", mapped);
    if (!value.hasNonNull("column")) return;
    if (!"ASSET_TYPE_UC_TABLE".equals(mapping.path("asset_type").asText())) {
      throw new IllegalStateException("Invalid page column mapping");
    }
    node.prop(
        "uc:mapsToColumn",
        mapped.substring(0, mapped.length() - 1)
            + "/columns/"
            + segment(value.get("column").asText())
            + ">");
  }

  private static String datatype(String value) {
    return switch (value) {
      case "STRING" -> "xsd:string";
      case "INT" -> "xsd:integer";
      case "DECIMAL" -> "xsd:decimal";
      case "FLOAT" -> "xsd:float";
      case "BOOLEAN" -> "xsd:boolean";
      case "DATE" -> "xsd:date";
      case "DATETIME" -> "xsd:dateTime";
      case "URI" -> "xsd:anyURI";
      default -> {
        LOGGER.warn("Unknown datatype in Turtle export; omitting range");
        yield null;
      }
    };
  }

  private static void cardinality(Node node, String value) {
    switch (value) {
      case "MANY_TO_ONE" -> node.prop("a", "owl:FunctionalProperty");
      case "ONE_TO_MANY" -> node.prop("a", "owl:InverseFunctionalProperty");
      case "ONE_TO_ONE" -> {
        node.prop("a", "owl:FunctionalProperty");
        node.prop("a", "owl:InverseFunctionalProperty");
      }
      case "MANY_TO_MANY" -> {}
      default -> {
        LOGGER.warn("Unknown cardinality in Turtle export; omitting cardinality");
        return;
      }
    }
    node.prop("uc:cardinality", individual(value));
  }

  private void pageLink(StringBuilder out, JsonNode link) {
    String name = link.path("name").asText();
    int category = name.indexOf("/asset-link-categories/");
    if (category < 0) throw new IllegalStateException("Invalid page link name");
    String target = target(link);
    if (target == null) {
      LOGGER.warn(
          "Skipping export link {} with unresolved asset type {}",
          name,
          link.path("asset_type").asText());
      return;
    }
    String categoryName =
        name.substring(category + "/asset-link-categories/".length()).split("/", 2)[0];
    String subject = resource(name.substring(0, category));
    String predicate =
        switch (categoryName) {
          case "SOURCE" -> "dcterms:source";
          case "DATA_MAPPING" -> "uc:mapsTo";
          case "CHILD_OF" -> "rdfs:subClassOf";
          case "EQUIVALENT_TO" -> "owl:equivalentClass";
          case "REPLACES" -> "dcterms:replaces";
          case "CHILD_RELATIONSHIP_OF" -> "rdfs:subPropertyOf";
          case "EQUIVALENT_RELATIONSHIP" -> "owl:equivalentProperty";
          default -> "rdfs:seeAlso";
        };
    out.append(subject).append(' ').append(predicate).append(' ').append(target).append(" .\n");
    Blank blank = linkMetadata(link, target, categoryName);
    out.append(subject).append(" uc:assetLink ").append(blank.value()).append(" .\n");
  }

  private static Blank linkMetadata(JsonNode link, String target, String category) {
    Blank blank = new Blank();
    blank.prop("uc:asset", target);
    blank.prop("uc:category", individual(category));
    blank.prop("uc:assetType", individual(link.path("asset_type").asText()));
    blank.text("uc:assetScopeId", link.path("asset_scope_id"));
    return blank;
  }

  private String target(JsonNode link) {
    String type = link.path("asset_type").asText();
    String name = link.path("asset_id").asText();
    if ("ASSET_TYPE_EXTERNAL_URL".equals(type)) return "<" + URI.create(name) + ">";
    if ("ASSET_TYPE_ACCOUNT_PAGE".equals(type)) return resource("pages/" + name);
    return asset(type, name);
  }

  private String asset(String type, String name) {
    if (!"ASSET_TYPE_UC_TABLE".equals(type)) return null;
    ResolvedAsset asset = assets.get(new AssetKey(type, name));
    if (asset == null) return null;
    String iri = resource("tables/" + asset.id());
    if (declared.add(iri)) {
      Node node = new Node(iri, "uc:Table, dcat:Dataset");
      node.prop("rdfs:label", literal(asset.fullName()));
      node.prop("uc:fullName", literal(asset.fullName()));
      declarations.append(node.finish());
    }
    return iri;
  }

  private String resource(String name) {
    int slash = name.indexOf('/');
    if (slash < 0) throw new IllegalStateException("Invalid export resource name");
    return "<" + base + name.substring(0, slash + 1) + segment(name.substring(slash + 1)) + ">";
  }

  private static String segment(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20").replace("*", "%2A");
  }

  private static String literal(String text) {
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (Character.isHighSurrogate(c)) {
        if (i + 1 >= text.length() || !Character.isLowSurrogate(text.charAt(i + 1))) {
          throw new IllegalStateException("Invalid Unicode in exported content");
        }
        i++;
      } else if (Character.isLowSurrogate(c)) {
        throw new IllegalStateException("Invalid Unicode in exported content");
      }
    }
    try {
      return JSON.writeValueAsString(text);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String individual(String value) {
    String qualified =
        switch (value) {
          case "SOURCE" -> "SourceLink";
          case "DRAFT" -> "DraftState";
          case "ASSET_TYPE_UC_TABLE" -> "UcTable";
          case "ASSET_TYPE_ACCOUNT_PAGE" -> "AccountPage";
          case "ASSET_TYPE_EXTERNAL_URL" -> "ExternalUrl";
          default -> null;
        };
    if (qualified != null) return "uc:" + qualified;
    StringBuilder name = new StringBuilder("uc:");
    for (String part : value.split("_")) {
      String lower = part.toLowerCase(Locale.ROOT);
      if (!lower.isEmpty()) {
        name.append(Character.toUpperCase(lower.charAt(0))).append(lower.substring(1));
      }
    }
    return name.toString();
  }

  private void ref(Node node, JsonNode value, String field, String predicate) {
    if (!value.hasNonNull(field)) return;
    String name = value.get(field).asText();
    int separator = name.indexOf('/');
    if (name.isBlank() || (separator >= 0 && name.substring(separator + 1).isBlank())) return;
    node.prop(predicate, resource(name));
  }

  private static void text(Node node, JsonNode value, String field, String predicate) {
    if (value.hasNonNull(field)) node.prop(predicate, literal(value.get(field).asText()));
  }

  private static void texts(Node node, JsonNode values, String predicate) {
    for (JsonNode value : values) node.prop(predicate, literal(value.asText()));
  }

  private static void enumeration(Node node, JsonNode value, String field, String predicate) {
    if (value.hasNonNull(field)) node.prop(predicate, individual(value.get(field).asText()));
  }

  private static void time(Node node, JsonNode value, String field, String predicate) {
    if (value.hasNonNull(field)) {
      node.prop(predicate, literal(value.get(field).asText()) + "^^xsd:dateTime");
    }
  }

  private static void times(Node node, JsonNode value) {
    time(node, value, "create_time", "dcterms:created");
    time(node, value, "update_time", "dcterms:modified");
  }

  private static final class Node {
    private final StringBuilder value;

    Node(String subject, String type) {
      value = new StringBuilder(subject).append(" a ").append(type);
    }

    void prop(String predicate, String object) {
      value.append(" ;\n  ").append(predicate).append(' ').append(object);
    }

    String finish() {
      return value.append(" .\n").toString();
    }
  }

  private static final class Blank {
    private final StringBuilder value = new StringBuilder("[");

    void prop(String predicate, String object) {
      if (value.length() > 1) value.append(" ;");
      value.append(' ').append(predicate).append(' ').append(object);
    }

    void text(String predicate, JsonNode value) {
      if (!value.isMissingNode() && !value.isNull()) prop(predicate, literal(value.asText()));
    }

    String value() {
      return value.append(" ]").toString();
    }
  }
}
