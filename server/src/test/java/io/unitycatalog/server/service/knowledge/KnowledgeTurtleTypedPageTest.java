package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.server.persist.knowledge.AssetResolver.ResolvedAsset;
import io.unitycatalog.server.persist.knowledge.KnowledgeExportRepository.AssetKey;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import lombok.SneakyThrows;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.WriterAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;

/** Tests the RDF representation of already-authorized typed page records. */
public class KnowledgeTurtleTypedPageTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final UUID TABLE_ID = UUID.fromString("00000000-0000-4000-8000-000000000101");
  private static final String TABLE = "catalog.schema.orders";
  private static final Map<AssetKey, ResolvedAsset> ASSETS =
      Map.of(
          new AssetKey("ASSET_TYPE_UC_TABLE", TABLE),
          new ResolvedAsset(TABLE_ID, "ASSET_TYPE_UC_TABLE", TABLE, null, null));

  private static ObjectNode page(String type) {
    return JSON.createObjectNode()
        .put("name", "pages/subject")
        .put("domain", "domains/finance")
        .put("page_type", type)
        .put("display_name", "A label")
        .put("description", "A description")
        .put("body", "Page body");
  }

  @SneakyThrows
  private static String render(String key, ObjectNode value) {
    return new KnowledgeTurtle("urn:test:", ASSETS)
        .render(List.of(JSON.createObjectNode().set(key, value).toString()), null);
  }

  @Test
  public void class_and_default_pages_keep_rfc_fields_and_express_type() {
    String cls = render("page", page("CLASS"));
    assertThat(cls)
        .contains("@prefix owl: <http://www.w3.org/2002/07/owl#>")
        .contains("a skos:Concept, uc:Page", "a owl:Class")
        .contains("skos:prefLabel \"A label\"", "skos:definition \"A description\"")
        .contains("skos:scopeNote \"Page body\"", "rdfs:label \"A label\"")
        .contains("rdfs:comment \"A description\"");
    String regular = render("page", page("DEFAULT"));
    assertThat(regular).contains("uc:pageType uc:DefaultPage").doesNotContain("a owl:Class");
  }

  @Test
  public void every_page_type_has_a_qualified_individual() {
    Map<String, String> values =
        Map.of(
            "DEFAULT",
            "DefaultPage",
            "CLASS",
            "ClassPage",
            "PROPERTY",
            "PropertyPage",
            "RELATIONSHIP",
            "RelationshipPage");
    for (var entry : values.entrySet()) {
      String output = render("page", page(entry.getKey()));
      assertThat(output).as(entry.getKey()).contains("uc:pageType uc:" + entry.getValue());
      assertThat(Pattern.compile("\\buc:Default(?![A-Za-z0-9_])").matcher(output).find()).isFalse();
    }
  }

  @Test
  public void unknown_page_type_preserves_only_base_page_terms() {
    String output = render("page", page("FUTURE_TYPE"));
    assertThat(output)
        .contains(
            "a skos:Concept, uc:Page",
            "skos:prefLabel \"A label\"",
            "skos:definition \"A description\"",
            "skos:scopeNote \"Page body\"")
        .doesNotContain(
            "a owl:Class",
            "a owl:DatatypeProperty",
            "a owl:ObjectProperty",
            "uc:pageType",
            "rdfs:domain",
            "rdfs:range");
  }

  @Test
  public void unknown_datatype_retains_the_property_without_range() {
    String output =
        render(
            "page",
            page("PROPERTY").put("datatype", "FUTURE_TYPE").put("applies_to", "pages/concept"));
    assertThat(output)
        .contains(
            "a owl:DatatypeProperty",
            "rdfs:domain <urn:test:pages/concept>",
            "rdfs:label \"A label\"",
            "rdfs:comment \"A description\"")
        .doesNotContain("rdfs:range", "FUTURE_TYPE");
  }

  @Test
  public void unknown_cardinality_retains_the_relationship_without_characteristics() {
    String output =
        render(
            "page",
            page("RELATIONSHIP")
                .put("origin", "pages/from")
                .put("destination", "pages/to")
                .put("cardinality", "FUTURE_VALUE"));
    assertThat(output)
        .contains(
            "a owl:ObjectProperty",
            "rdfs:domain <urn:test:pages/from>",
            "rdfs:range <urn:test:pages/to>")
        .doesNotContain(
            "uc:cardinality",
            "owl:FunctionalProperty",
            "owl:InverseFunctionalProperty",
            "FUTURE_VALUE");
  }

  @Test
  public void unknown_typed_enums_log_warnings_without_raw_values() {
    StringWriter warnings = new StringWriter();
    WriterAppender appender =
        WriterAppender.newBuilder()
            .setName("unknownTypedValues")
            .setLayout(PatternLayout.newBuilder().setPattern("%level %msg%n").build())
            .setTarget(warnings)
            .build();
    Logger logger = (Logger) LogManager.getLogger(KnowledgeTurtle.class);
    Level previous = logger.getLevel();
    appender.start();
    try {
      Configurator.setLevel(logger.getName(), Level.WARN);
      logger.addAppender(appender);
      render("page", page("FUTURE_TYPE"));
      render("page", page("PROPERTY").put("datatype", "FUTURE_TYPE"));
      render("page", page("RELATIONSHIP").put("cardinality", "FUTURE_VALUE"));
      assertThat(warnings.toString())
          .contains("WARN", "page type", "datatype", "cardinality")
          .doesNotContain("FUTURE_TYPE", "FUTURE_VALUE");
      assertThat(warnings.toString().lines().toList()).hasSize(3);
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previous);
      appender.stop();
    }
  }

  @Test
  public void every_property_datatype_has_the_expected_range_and_domain() {
    Map<String, String> types =
        Map.of(
            "STRING",
            "string",
            "INT",
            "integer",
            "DECIMAL",
            "decimal",
            "FLOAT",
            "float",
            "BOOLEAN",
            "boolean",
            "DATE",
            "date",
            "DATETIME",
            "dateTime",
            "URI",
            "anyURI");
    for (var type : types.entrySet()) {
      ObjectNode property =
          page("PROPERTY").put("datatype", type.getKey()).put("applies_to", "pages/concept");
      assertThat(render("page", property))
          .as(type.getKey())
          .contains(
              "a owl:DatatypeProperty",
              "rdfs:domain <urn:test:pages/concept>",
              "rdfs:range xsd:" + type.getValue(),
              "rdfs:label \"A label\"",
              "rdfs:comment \"A description\"");
    }
  }

  @Test
  public void absent_or_blank_typed_references_emit_no_placeholder() {
    for (String missing : List.of("absent", "blank", "empty-name")) {
      ObjectNode property = page("PROPERTY").put("datatype", "STRING");
      if (!missing.equals("absent")) {
        property.put("applies_to", missing.equals("blank") ? "" : "pages/");
      }
      assertThat(render("page", property))
          .as(missing)
          .contains(
              "a owl:DatatypeProperty",
              "rdfs:label \"A label\"",
              "rdfs:comment \"A description\"",
              "rdfs:range xsd:string")
          .doesNotContain("rdfs:domain", "<urn:test:pages/>", "<urn:test:>");
      for (boolean originMissing : List.of(true, false)) {
        ObjectNode relation = page("RELATIONSHIP");
        String absentField = originMissing ? "origin" : "destination";
        String visibleField = originMissing ? "destination" : "origin";
        relation.put(visibleField, "pages/visible");
        if (!missing.equals("absent")) {
          relation.put(absentField, missing.equals("blank") ? "" : "pages/");
        }
        String turtle = render("page", relation);
        assertThat(turtle)
            .contains(
                "a owl:ObjectProperty",
                "rdfs:label \"A label\"",
                "rdfs:comment \"A description\"",
                "<urn:test:pages/visible>")
            .doesNotContain("<urn:test:pages/>", "<urn:test:>");
        assertThat(turtle).doesNotContain(originMissing ? "rdfs:domain" : "rdfs:range");
        assertThat(turtle).contains(originMissing ? "rdfs:range" : "rdfs:domain");
      }
    }
  }

  @Test
  public void relationship_cardinalities_and_escaped_axioms_are_preserved() {
    Map<String, List<String>> characteristics =
        Map.of(
            "MANY_TO_ONE",
            List.of("owl:FunctionalProperty"),
            "ONE_TO_ONE",
            List.of("owl:FunctionalProperty", "owl:InverseFunctionalProperty"),
            "ONE_TO_MANY",
            List.of("owl:InverseFunctionalProperty"),
            "MANY_TO_MANY",
            List.of());
    for (var entry : characteristics.entrySet()) {
      ObjectNode relation =
          page("RELATIONSHIP")
              .put("origin", "pages/from")
              .put("destination", "pages/to")
              .put("cardinality", entry.getKey())
              .put("axioms", "A \"quote\", a \\ slash\nand next line");
      String turtle = render("page", relation);
      assertThat(turtle)
          .contains(
              "a owl:ObjectProperty",
              "rdfs:domain <urn:test:pages/from>",
              "rdfs:range <urn:test:pages/to>",
              "uc:axioms \"A \\\"quote\\\", a \\\\ slash\\nand next line\"");
      String local =
          switch (entry.getKey()) {
            case "MANY_TO_ONE" -> "ManyToOne";
            case "ONE_TO_ONE" -> "OneToOne";
            case "ONE_TO_MANY" -> "OneToMany";
            default -> "ManyToMany";
          };
      assertThat(turtle).contains("uc:cardinality uc:" + local);
      for (String value : List.of("owl:FunctionalProperty", "owl:InverseFunctionalProperty")) {
        if (entry.getValue().contains(value)) assertThat(turtle).contains(value);
        else assertThat(turtle).doesNotContain(value);
      }
    }
    String absent =
        render(
            "page",
            page("RELATIONSHIP").put("origin", "pages/from").put("destination", "pages/to"));
    assertThat(absent)
        .doesNotContain(
            "uc:cardinality", "owl:FunctionalProperty", "owl:InverseFunctionalProperty");
  }

  @Test
  public void page_relations_keep_link_metadata_and_use_semantic_predicates() {
    Map<String, String> predicates =
        Map.of(
            "CHILD_OF",
            "rdfs:subClassOf",
            "EQUIVALENT_TO",
            "owl:equivalentClass",
            "REPLACES",
            "dcterms:replaces",
            "CHILD_RELATIONSHIP_OF",
            "rdfs:subPropertyOf",
            "EQUIVALENT_RELATIONSHIP",
            "owl:equivalentProperty");
    for (var entry : predicates.entrySet()) {
      ObjectNode link =
          JSON.createObjectNode()
              .put(
                  "name",
                  "pages/subject/asset-link-categories/" + entry.getKey() + "/asset-links/1")
              .put("asset_type", "ASSET_TYPE_ACCOUNT_PAGE")
              .put("asset_scope_id", "scope")
              .put("asset_id", "target");
      String turtle = render("asset_link", link);
      assertThat(turtle)
          .as(entry.getKey())
          .contains("<urn:test:pages/subject> " + entry.getValue() + " <urn:test:pages/target> .")
          .contains(
              "uc:assetLink [", "uc:asset <urn:test:pages/target>", "uc:assetType uc:AccountPage")
          .doesNotContain("<urn:test:pages/subject> rdfs:seeAlso <urn:test:pages/target> .");
    }
  }

  @Test
  public void data_mappings_preserve_table_and_optional_column() {
    ObjectNode link =
        JSON.createObjectNode()
            .put("name", "pages/subject/asset-link-categories/DATA_MAPPING/asset-links/1")
            .put("asset_type", "ASSET_TYPE_UC_TABLE")
            .put("asset_scope_id", "scope")
            .put("asset_id", TABLE);
    String target = "<urn:test:tables/" + TABLE_ID + ">";
    assertThat(render("asset_link", link))
        .contains("uc:mapsTo " + target, "uc:assetLink [")
        .doesNotContain("<urn:test:pages/subject> rdfs:seeAlso " + target + " .");
    ObjectNode property =
        page("PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", "pages/concept")
            .put("column", "A B");
    property
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", TABLE);
    assertThat(render("page", property))
        .contains(
            "uc:mapsTo " + target,
            "uc:mapsToColumn <urn:test:tables/" + TABLE_ID + "/columns/A%20B>");
    property.remove("column");
    assertThat(render("page", property))
        .contains("uc:mapsTo " + target)
        .doesNotContain("uc:mapsToColumn");
  }

  @Test
  public void missing_property_mapping_is_omitted_without_losing_the_page() {
    for (String type : List.of("ASSET_TYPE_UC_TABLE")) {
      ObjectNode property =
          page("PROPERTY").put("datatype", "STRING").put("applies_to", "pages/concept");
      if (type.equals("ASSET_TYPE_UC_TABLE")) property.put("column", "amount");
      property.putObject("data_mapping").put("asset_type", type).put("asset_id", "kp.s.missing");
      String line = JSON.createObjectNode().set("page", property).toString();
      String output = new KnowledgeTurtle("urn:test:", Map.of()).render(List.of(line), null);
      assertThat(output)
          .contains("a owl:DatatypeProperty", "rdfs:range xsd:string", "rdfs:label \"A label\"")
          .doesNotContain("uc:mapsTo", "uc:mapsToColumn", "kp.s.missing", " null");
    }
  }

  @Test
  @SneakyThrows
  public void emitted_typed_uc_terms_are_in_the_vocabulary() {
    ObjectNode property =
        page("PROPERTY")
            .put("datatype", "URI")
            .put("applies_to", "pages/concept")
            .put("column", "amount");
    property
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", TABLE);
    String text =
        render("page", page("DEFAULT"))
            + render("page", page("CLASS"))
            + render("page", property)
            + render(
                "page",
                page("RELATIONSHIP")
                    .put("origin", "pages/a")
                    .put("destination", "pages/b")
                    .put("cardinality", "MANY_TO_ONE")
                    .put("axioms", "axiom"));
    for (String category :
        List.of(
            "DATA_MAPPING",
            "CHILD_OF",
            "EQUIVALENT_TO",
            "REPLACES",
            "CHILD_RELATIONSHIP_OF",
            "EQUIVALENT_RELATIONSHIP")) {
      boolean mapping = category.equals("DATA_MAPPING");
      ObjectNode link =
          JSON.createObjectNode()
              .put("name", "pages/subject/asset-link-categories/" + category + "/asset-links/1")
              .put("asset_type", mapping ? "ASSET_TYPE_UC_TABLE" : "ASSET_TYPE_ACCOUNT_PAGE")
              .put("asset_scope_id", "scope")
              .put("asset_id", mapping ? TABLE : "target");
      text += render("asset_link", link);
    }
    Path root = Path.of("").toAbsolutePath();
    while (root != null && !Files.isRegularFile(root.resolve("api/knowledge-vocabulary.ttl"))) {
      root = root.getParent();
    }
    assertThat(root).isNotNull();
    String vocabulary = Files.readString(root.resolve("api/knowledge-vocabulary.ttl"));
    var names = Pattern.compile("\\buc:([A-Za-z][A-Za-z0-9]*)").matcher(text);
    Set<String> emitted = new HashSet<>();
    while (names.find()) emitted.add(names.group(1));
    var subjects = Pattern.compile("(?m)^uc:([A-Za-z][A-Za-z0-9]*)\\s+a\\s+").matcher(vocabulary);
    Set<String> defined = new HashSet<>();
    while (subjects.find()) defined.add(subjects.group(1));
    assertThat(emitted)
        .contains(
            "pageType",
            "DefaultPage",
            "ClassPage",
            "PropertyPage",
            "RelationshipPage",
            "mapsTo",
            "mapsToColumn",
            "axioms")
        .doesNotContain("Default")
        .isSubsetOf(defined);
  }
}
