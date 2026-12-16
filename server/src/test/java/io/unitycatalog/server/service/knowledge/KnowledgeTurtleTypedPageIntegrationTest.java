package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** Exercises typed pages, asset identity and domain filtering through the export endpoint. */
public class KnowledgeTurtleTypedPageIntegrationTest extends PageTestBase {
  @Test
  public void typed_pages_and_mappings_export_in_one_domain() throws Exception {
    String tableId = createOrdersTable();
    String secondTableId = createTable("returns");
    String base = "urn:unitycatalog:" + scopeId() + ":";
    JsonNode cls = createTyped("Order concept", "CLASS");
    ok(request("POST", linksPath(cls, "DATA_MAPPING"), linkBody("ASSET_TYPE_UC_TABLE", tableId)));
    ok(
        request(
            "POST",
            linksPath(cls, "DATA_MAPPING"),
            linkBody("ASSET_TYPE_UC_TABLE", secondTableId)));
    ObjectNode property =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Order amount")
            .put("description", "A mapped amount")
            .put("page_type", "PROPERTY")
            .put("datatype", "DECIMAL")
            .put("applies_to", cls.path("name").asText())
            .put("column", "amount");
    property
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", tableId);
    JsonNode mapped = ok(request("POST", "/knowledge/pages", property.toString()));
    property.put("display_name", "Table mapping without column").remove("column");
    ((ObjectNode) property.path("data_mapping")).put("asset_id", secondTableId);
    JsonNode noColumn = ok(request("POST", "/knowledge/pages", property.toString()));
    ok(request("POST", "/domains?domain_id=marketing", "{\"tag_key\":\"marketing\"}"));
    ObjectNode other =
        JSON.createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Outside ontology")
            .put("description", "Outside")
            .put("page_type", "CLASS");
    String otherName =
        ok(request("POST", "/knowledge/pages", other.toString())).path("name").asText();
    String filter = URLEncoder.encode("domain = \"domains/finance\"", StandardCharsets.UTF_8);
    var response = request("GET", "/knowledge/export?format=TURTLE&filter=" + filter, null);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    String text = response.body();
    assertThat(text)
        .contains("<" + base + cls.path("name").asText() + "> a skos:Concept, uc:Page")
        .contains("uc:mapsTo <" + base + "tables/" + tableId + ">")
        .contains("uc:mapsToColumn <" + base + "tables/" + tableId + "/columns/amount>")
        .contains("uc:fullName \"kp.s.returns\"")
        .doesNotContain(otherName, "Outside ontology");
    assertThat(record(text, base, mapped)).contains("uc:mapsToColumn", "rdfs:range xsd:decimal");
    assertThat(record(text, base, noColumn))
        .contains("uc:mapsTo")
        .doesNotContain("uc:mapsToColumn");
    assertThat(record(text, base, noColumn))
        .contains("uc:mapsTo <" + base + "tables/" + secondTableId + ">");
  }

  @Test
  public void filtered_domain_resolves_a_property_mapping_without_its_class_link()
      throws Exception {
    String tableId = createOrdersTable();
    String base = "urn:unitycatalog:" + scopeId() + ":";
    JsonNode cls = createTyped("Finance concept", "CLASS");
    ok(request("POST", linksPath(cls, "DATA_MAPPING"), linkBody("ASSET_TYPE_UC_TABLE", tableId)));
    ok(request("POST", "/domains?domain_id=marketing", "{\"tag_key\":\"marketing\"}"));
    ObjectNode property =
        JSON.createObjectNode()
            .put("domain", "domains/marketing")
            .put("display_name", "Cross-domain amount")
            .put("page_type", "PROPERTY")
            .put("datatype", "DECIMAL")
            .put("applies_to", cls.path("name").asText())
            .put("column", "amount");
    property
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", tableId);
    JsonNode mapped = ok(request("POST", "/knowledge/pages", property.toString()));
    String filter = URLEncoder.encode("domain = \"domains/marketing\"", StandardCharsets.UTF_8);
    var response = request("GET", "/knowledge/export?format=TURTLE&filter=" + filter, null);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    String text = response.body();
    assertThat(text).doesNotContain("<" + base + cls.path("name").asText() + "> a ");
    assertThat(record(text, base, mapped))
        .contains("rdfs:domain <" + base + cls.path("name").asText() + ">")
        .contains("uc:mapsTo <" + base + "tables/" + tableId + ">")
        .contains("uc:mapsToColumn <" + base + "tables/" + tableId + "/columns/amount>");
  }

  @Test
  public void dropped_mapped_table_is_omitted_from_property_and_class_link() throws Exception {
    String tableId = createOrdersTable();
    String base = "urn:unitycatalog:" + scopeId() + ":";
    JsonNode cls = createTyped("Dropped mapping concept", "CLASS");
    ok(request("POST", linksPath(cls, "DATA_MAPPING"), linkBody("ASSET_TYPE_UC_TABLE", tableId)));
    ObjectNode property =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Dropped mapping property")
            .put("description", "Retained property")
            .put("page_type", "PROPERTY")
            .put("datatype", "DECIMAL")
            .put("applies_to", cls.path("name").asText())
            .put("column", "amount");
    property
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", tableId);
    JsonNode mapped = ok(request("POST", "/knowledge/pages", property.toString()));
    String filter = URLEncoder.encode("domain = \"domains/finance\"", StandardCharsets.UTF_8);
    var before = request("GET", "/knowledge/export?format=TURTLE&filter=" + filter, null);
    assertThat(before.statusCode()).as(before.body()).isEqualTo(200);
    assertThat(record(before.body(), base, mapped)).contains("uc:mapsTo", "uc:mapsToColumn");
    deleteOrdersTable();
    var after = request("GET", "/knowledge/export?format=TURTLE&filter=" + filter, null);
    assertThat(after.statusCode()).as(after.body()).isEqualTo(200);
    assertThat(after.body())
        .doesNotContain(
            "tables/" + tableId, "uc:mapsTo", "uc:mapsToColumn", "uc:category uc:DataMapping");
    assertThat(record(after.body(), base, mapped))
        .contains(
            "a owl:DatatypeProperty",
            "rdfs:range xsd:decimal",
            "rdfs:label \"Dropped mapping property\"",
            "rdfs:comment \"Retained property\"");
  }

  @Test
  public void scoped_published_names_never_leak_into_export_labels() throws Exception {
    ok(request("POST", "/domains?domain_id=q44-label", "{\"tag_key\":\"q44-label\"}"));
    ObjectNode cls =
        JSON.createObjectNode()
            .put("domain", "domains/q44-label")
            .put("display_name", "Label origin")
            .put("description", "Origin class")
            .put("page_type", "CLASS")
            .put("state", "PUBLISHED");
    JsonNode origin = ok(request("POST", "/knowledge/pages", cls.toString()));
    cls.put("display_name", "Label destination").put("description", "Destination class");
    JsonNode destination = ok(request("POST", "/knowledge/pages", cls.toString()));
    ObjectNode property =
        JSON.createObjectNode()
            .put("domain", "domains/q44-label")
            .put("display_name", "Readable property")
            .put("page_type", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", origin.path("name").asText())
            .put("state", "PUBLISHED");
    JsonNode savedProperty = ok(request("POST", "/knowledge/pages", property.toString()));
    ObjectNode relation =
        JSON.createObjectNode()
            .put("domain", "domains/q44-label")
            .put("display_name", "Readable relation")
            .put("page_type", "RELATIONSHIP")
            .put("origin", origin.path("name").asText())
            .put("destination", destination.path("name").asText())
            .put("state", "PUBLISHED");
    JsonNode savedRelation = ok(request("POST", "/knowledge/pages", relation.toString()));
    String separator = Character.toString(31);
    try (var session = hibernateConfigurator.getSessionFactory().openSession()) {
      var propertyRow =
          session.find(
              io.unitycatalog.server.persist.dao.PageDAO.class,
              java.util.UUID.fromString(id(savedProperty)));
      var relationRow =
          session.find(
              io.unitycatalog.server.persist.dao.PageDAO.class,
              java.util.UUID.fromString(id(savedRelation)));
      assertThat(propertyRow.getPublishedDisplayName())
          .isEqualTo("Readable property" + separator + id(origin));
      assertThat(relationRow.getPublishedDisplayName())
          .isEqualTo("Readable relation" + separator + id(origin) + separator + id(destination));
    }
    String filter = URLEncoder.encode("domain = \"domains/q44-label\"", StandardCharsets.UTF_8);
    var turtle = request("GET", "/knowledge/export?format=TURTLE&filter=" + filter, null);
    assertThat(turtle.statusCode()).as(turtle.body()).isEqualTo(200);
    assertThat(turtle.body()).doesNotContain(separator, "\\u001f", "\\u001F");
    String base = "urn:unitycatalog:" + scopeId() + ":";
    for (JsonNode page : java.util.List.of(savedProperty, savedRelation)) {
      String label = page.path("display_name").asText();
      String text = record(turtle.body(), base, page);
      assertThat(text)
          .containsOnlyOnce("skos:prefLabel ")
          .containsOnlyOnce("skos:prefLabel \"" + label + "\"")
          .containsOnlyOnce("rdfs:label ")
          .containsOnlyOnce("rdfs:label \"" + label + "\"");
    }
  }

  private JsonNode createTyped(String name, String type) throws Exception {
    ObjectNode page =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", name)
            .put("description", "A concept")
            .put("page_type", type);
    return ok(request("POST", "/knowledge/pages", page.toString()));
  }

  private static String record(String text, String base, JsonNode page) {
    String subject = "<" + base + page.path("name").asText() + "> a ";
    int begin = text.indexOf(subject);
    assertThat(begin).as(subject).isGreaterThanOrEqualTo(0);
    int end = text.indexOf(" .\n", begin);
    assertThat(end).isGreaterThan(begin);
    return text.substring(begin, end + 3);
  }
}
