package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.dao.ColumnInfoDAO;
import io.unitycatalog.server.persist.dao.PageDAO;
import io.unitycatalog.server.persist.knowledge.PageFilterQuery;
import io.unitycatalog.server.persist.model.CreateUser;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

public class TypedPageTest extends PageTestBase {
  @Test
  public void list_pages_match_get_except_for_body() throws Exception {
    var user =
        new UserRepository(null, hibernateConfigurator.getSessionFactory())
            .createUser(CreateUser.builder().name("Owner").email("owner@example.org").build());
    var freeform =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Freeform")
            .put("description", "A freeform page")
            .put("body", "Freeform body");
    freeform.putArray("synonyms").add("Alternate name");
    freeform.putArray("owner_ids").add(user.getEmail());
    var defaultPage = ok(request("POST", "/knowledge/pages", freeform.toString()));

    var cls = createClass("Order");
    ok(request("PATCH", pagePath(cls) + "?update_mask=body", "{\"body\":\"Class body\"}"));
    String table = createOrdersTable();
    ok(request("POST", linksPath(cls, "DATA_MAPPING"), linkBody("ASSET_TYPE_UC_TABLE", table)));
    var property =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Amount")
            .put("description", "Order amount")
            .put("body", "Property body")
            .put("page_type", "PROPERTY")
            .put("datatype", "DECIMAL")
            .put("applies_to", cls.path("name").asText())
            .put("column", "amount");
    property
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", table);
    var propertyPage = ok(request("POST", "/knowledge/pages", property.toString()));
    var relationship =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Association")
            .put("description", "An association")
            .put("body", "Relationship body")
            .put("page_type", "RELATIONSHIP")
            .put("origin", cls.path("name").asText())
            .put("destination", cls.path("name").asText())
            .put("cardinality", "ONE_TO_MANY")
            .put("axioms", "[] a <urn:Test> .");
    var relationshipPage = ok(request("POST", "/knowledge/pages", relationship.toString()));
    assertThat(propertyPage.path("datatype").asText()).isEqualTo("DECIMAL");
    assertThat(propertyPage.path("applies_to")).isEqualTo(cls.path("name"));
    assertThat(propertyPage.path("data_mapping").path("asset_id").asText())
        .isEqualTo("kp.s.orders");
    assertThat(propertyPage.path("column").asText()).isEqualTo("amount");
    assertThat(relationshipPage.path("origin")).isEqualTo(cls.path("name"));
    assertThat(relationshipPage.path("destination")).isEqualTo(cls.path("name"));
    assertThat(relationshipPage.path("cardinality").asText()).isEqualTo("ONE_TO_MANY");
    assertThat(relationshipPage.path("axioms").asText()).isEqualTo("[] a <urn:Test> .");

    var expectedPages = java.util.List.of(defaultPage, cls, propertyPage, relationshipPage);
    var listed = ok(request("GET", "/knowledge/pages?page_size=100", null)).path("pages");
    assertThat(listed.size()).isEqualTo(expectedPages.size());
    for (var created : expectedPages) {
      var expected =
          (com.fasterxml.jackson.databind.node.ObjectNode)
              ok(request("GET", pagePath(created), null));
      var matches = new java.util.ArrayList<com.fasterxml.jackson.databind.JsonNode>();
      listed.forEach(
          item -> {
            if (item.path("name").equals(created.path("name"))) matches.add(item);
          });
      assertThat(matches).as(created.path("name").asText()).hasSize(1);
      assertThat(expected.path("body").asText()).isNotEmpty();
      assertThat(matches.get(0).has("body")).isFalse();
      expected.remove("body");
      assertThat(matches.get(0)).as(created.path("name").asText()).isEqualTo(expected);
    }
  }

  @Test
  public void default_and_class_page_types_survive_read() throws Exception {
    var defaultPage = createPage("Freeform", null);
    assertThat(defaultPage.path("page_type").asText()).isEqualTo("DEFAULT");

    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Customer")
            .put("description", "A customer")
            .put("page_type", "CLASS");
    var created = ok(request("POST", "/knowledge/pages", body.toString()));
    assertThat(created.path("page_type").asText()).isEqualTo("CLASS");
    assertThat(ok(request("GET", pagePath(created), null)).path("page_type").asText())
        .isEqualTo("CLASS");
    var updatedDefault =
        ok(
            request(
                "PATCH",
                pagePath(defaultPage) + "?update_mask=description",
                "{\"description\":\"A freeform page\"}"));
    assertThat(updatedDefault.path("description").asText()).isEqualTo("A freeform page");
    var updatedClass =
        ok(
            request(
                "PATCH",
                pagePath(created) + "?update_mask=description",
                "{\"description\":\"A business customer\"}"));
    assertThat(updatedClass.path("description").asText()).isEqualTo("A business customer");
    for (var entry : Map.of("DEFAULT", defaultPage, "CLASS", created).entrySet()) {
      String filter =
          java.net.URLEncoder.encode(
              "page_type = \"" + entry.getKey() + "\"", java.nio.charset.StandardCharsets.UTF_8);
      var listed = ok(request("GET", "/knowledge/pages?filter=" + filter, null)).path("pages");
      assertThat(listed.size()).isEqualTo(1);
      assertThat(listed.get(0).path("name")).isEqualTo(entry.getValue().path("name"));
    }
  }

  @Test
  public void class_requires_description_and_type_is_immutable() throws Exception {
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Customer")
            .put("page_type", "CLASS");
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
    body.put("description", " ");
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
    body.put("description", "A customer");
    var page = ok(request("POST", "/knowledge/pages", body.toString()));
    error(
        request("PATCH", pagePath(page) + "?update_mask=description", "{\"description\":null}"),
        400,
        "INVALID_ARGUMENT");
    error(
        request("PATCH", pagePath(page) + "?update_mask=page_type", "{\"page_type\":\"CLASS\"}"),
        400,
        "INVALID_ARGUMENT");
    assertThat(ok(request("GET", pagePath(page), null)).path("description").asText())
        .isEqualTo("A customer");
  }

  @Test
  public void property_fields_round_trip_and_required_fields_are_validated() throws Exception {
    var cls = createClass("Customer");
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Age")
            .put("page_type", "PROPERTY");
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
    body.put("datatype", "INT");
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
    body.put("applies_to", cls.path("name").asText());
    var page = ok(request("POST", "/knowledge/pages", body.toString()));
    assertThat(page.path("datatype").asText()).isEqualTo("INT");
    assertThat(page.path("applies_to").asText()).isEqualTo(cls.path("name").asText());
    var stored = ok(request("GET", pagePath(page), null));
    assertThat(stored.path("datatype").asText()).isEqualTo("INT");
    assertThat(stored.path("applies_to").asText()).isEqualTo(cls.path("name").asText());
    var updated =
        ok(request("PATCH", pagePath(page) + "?update_mask=datatype", "{\"datatype\":\"STRING\"}"));
    assertThat(updated.path("datatype").asText()).isEqualTo("STRING");
    error(
        request("PATCH", pagePath(page) + "?update_mask=applies_to", "{\"applies_to\":null}"),
        400,
        "INVALID_ARGUMENT");
    error(
        request("PATCH", pagePath(page) + "?update_mask=datatype", "{\"datatype\":null}"),
        400,
        "INVALID_ARGUMENT");
    var deletion = request("DELETE", pagePath(cls), null);
    error(deletion, 400, "FAILED_PRECONDITION");
    assertThat(JSON.readTree(deletion.body()).path("message").asText()).contains("1 page");
  }

  @Test
  public void relationship_fields_round_trip_and_require_classes() throws Exception {
    var origin = createClass("Customer");
    var destination = createClass("Order");
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Placed")
            .put("page_type", "RELATIONSHIP")
            .put("origin", origin.path("name").asText())
            .put("cardinality", "ONE_TO_MANY")
            .put("axioms", "[] a <urn:Test> .");
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
    var withoutOrigin = body.deepCopy().put("destination", destination.path("name").asText());
    withoutOrigin.remove("origin");
    var noOrigin = request("POST", "/knowledge/pages", withoutOrigin.toString());
    error(noOrigin, 400, "INVALID_ARGUMENT");
    assertThat(JSON.readTree(noOrigin.body()).path("message").asText()).contains("origin");
    body.put("destination", destination.path("name").asText());
    var page = ok(request("POST", "/knowledge/pages", body.toString()));
    var stored = ok(request("GET", pagePath(page), null));
    assertThat(stored.path("origin").asText()).isEqualTo(origin.path("name").asText());
    assertThat(stored.path("destination").asText()).isEqualTo(destination.path("name").asText());
    assertThat(stored.path("cardinality").asText()).isEqualTo("ONE_TO_MANY");
    assertThat(stored.path("axioms").asText()).isEqualTo("[] a <urn:Test> .");
    for (var referenced : java.util.List.of(origin, destination)) {
      var deletion = request("DELETE", pagePath(referenced), null);
      error(deletion, 400, "FAILED_PRECONDITION");
      assertThat(JSON.readTree(deletion.body()).path("message").asText()).contains("1 page");
      assertThat(ok(request("GET", pagePath(referenced), null)).path("name"))
          .isEqualTo(referenced.path("name"));
    }
    var updated =
        ok(request("PATCH", pagePath(page) + "?update_mask=axioms", "{\"axioms\":\"changed\"}"));
    assertThat(updated.path("axioms").asText()).isEqualTo("changed");
    var cleared =
        ok(
            request(
                "PATCH",
                pagePath(page) + "?update_mask=axioms,cardinality",
                "{\"axioms\":null,\"cardinality\":null}"));
    assertThat(cleared.has("axioms")).isFalse();
    assertThat(cleared.has("cardinality")).isFalse();
    for (String field : java.util.List.of("origin", "destination")) {
      error(
          request("PATCH", pagePath(page) + "?update_mask=" + field, "{\"" + field + "\":null}"),
          400,
          "INVALID_ARGUMENT");
    }
  }

  @Test
  public void list_filters_typed_pages_and_binds_page_tokens() throws Exception {
    var first = createClass("First");
    var second = createClass("Second");
    for (String name : java.util.List.of("First property", "Second property")) {
      var body =
          JSON.createObjectNode()
              .put("domain", "domains/finance")
              .put("display_name", name)
              .put("page_type", "PROPERTY")
              .put("datatype", "STRING")
              .put("applies_to", first.path("name").asText());
      ok(request("POST", "/knowledge/pages", body.toString()));
    }
    var relationship =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Association")
            .put("page_type", "RELATIONSHIP")
            .put("origin", first.path("name").asText())
            .put("destination", second.path("name").asText());
    var relation = ok(request("POST", "/knowledge/pages", relationship.toString()));
    String propertyFilter =
        "page_type = \"PROPERTY\" AND applies_to = \""
            + first.path("name").asText()
            + "\" AND domain = \"domains/finance\" AND state = \"DRAFT\"";
    String encoded =
        java.net.URLEncoder.encode(propertyFilter, java.nio.charset.StandardCharsets.UTF_8);
    var firstPage = ok(request("GET", "/knowledge/pages?page_size=1&filter=" + encoded, null));
    assertThat(firstPage.path("pages").size()).isEqualTo(1);
    assertThat(firstPage.path("pages").get(0).path("page_type").asText()).isEqualTo("PROPERTY");
    String token = firstPage.path("next_page_token").asText();
    assertThat(token).isNotEmpty();
    var next =
        ok(
            request(
                "GET",
                "/knowledge/pages?page_size=1&filter="
                    + encoded
                    + "&page_token="
                    + java.net.URLEncoder.encode(token, java.nio.charset.StandardCharsets.UTF_8),
                null));
    assertThat(next.path("pages").size()).isEqualTo(1);
    assertThat(next.path("pages").get(0).path("name"))
        .isNotEqualTo(firstPage.path("pages").get(0).path("name"));
    String relationFilter =
        "origin = \""
            + first.path("name").asText()
            + "\" AND destination = \""
            + second.path("name").asText()
            + "\"";
    String encodedRelation =
        java.net.URLEncoder.encode(relationFilter, java.nio.charset.StandardCharsets.UTF_8);
    var filtered = ok(request("GET", "/knowledge/pages?filter=" + encodedRelation, null));
    assertThat(filtered.path("pages").size()).isEqualTo(1);
    assertThat(filtered.path("pages").get(0).path("name")).isEqualTo(relation.path("name"));
    String bareReferenceFilter =
        java.net.URLEncoder.encode(
            "applies_to = \"" + id(first) + "\"", java.nio.charset.StandardCharsets.UTF_8);
    assertThat(
            ok(request("GET", "/knowledge/pages?filter=" + bareReferenceFilter, null))
                .path("pages"))
        .hasSize(2);
    String bareRelationFilter =
        java.net.URLEncoder.encode(
            "origin = \"" + id(first) + "\" AND destination = \"" + id(second) + "\"",
            java.nio.charset.StandardCharsets.UTF_8);
    assertThat(
            ok(request("GET", "/knowledge/pages?filter=" + bareRelationFilter, null))
                .path("pages")
                .get(0)
                .path("name"))
        .isEqualTo(relation.path("name"));
    try (var requestContext =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.GET, "/")).push()) {
      try (var session = hibernateConfigurator.getSessionFactory().openSession()) {
        var searchRestriction =
            PageFilterQuery.of(session, Map.of("origin", first.path("name").asText()));
        assertThat(searchRestriction.where()).contains("1 = 0");
      }
    }
    error(
        request("GET", "/knowledge/pages?filter=" + encodedRelation + "&page_token=" + token, null),
        400,
        "INVALID_ARGUMENT");
    String badType =
        java.net.URLEncoder.encode("page_type = \"NOPE\"", java.nio.charset.StandardCharsets.UTF_8);
    error(request("GET", "/knowledge/pages?filter=" + badType, null), 400, "INVALID_ARGUMENT");
    String badReference =
        java.net.URLEncoder.encode(
            "applies_to = \"pages/not-a-uuid\"", java.nio.charset.StandardCharsets.UTF_8);
    assertThat(ok(request("GET", "/knowledge/pages?filter=" + badReference, null)).path("pages"))
        .isEmpty();
  }

  @Test
  public void invalid_typed_enums_name_the_field_without_java_types() throws Exception {
    for (String field : java.util.List.of("page_type", "datatype", "cardinality")) {
      var body =
          JSON.createObjectNode()
              .put("domain", "domains/finance")
              .put("display_name", "Invalid enum")
              .put(field, "NOT_A_VALUE");
      var response = request("POST", "/knowledge/pages", body.toString());
      error(response, 400, "INVALID_ARGUMENT");
      String message = JSON.readTree(response.body()).path("message").asText();
      assertThat(message).contains(field).doesNotContain("io.unitycatalog", "java.lang");
    }
  }

  @Test
  public void typed_fields_reject_other_page_types_and_excess_axioms() throws Exception {
    var regular = createPage("Regular", null);
    error(
        request("PATCH", pagePath(regular) + "?update_mask=datatype", "{\"datatype\":\"STRING\"}"),
        400,
        "INVALID_ARGUMENT");
    var first = createClass("First");
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Relation")
            .put("page_type", "RELATIONSHIP")
            .put("origin", first.path("name").asText())
            .put("destination", first.path("name").asText())
            .put("axioms", "é".repeat(32769));
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
    body.put("axioms", "é".repeat(32768));
    var relation = ok(request("POST", "/knowledge/pages", body.toString()));
    assertThat(relation.path("axioms").asText()).hasSize(32768);
  }

  @Test
  public void property_mapping_requires_class_link_and_valid_table_column() throws Exception {
    String table = createOrdersTable();
    var cls = createClass("Order");
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Amount")
            .put("page_type", "PROPERTY")
            .put("datatype", "DECIMAL")
            .put("applies_to", cls.path("name").asText())
            .put("column", "AMOUNT");
    body.putObject("data_mapping").put("asset_type", "ASSET_TYPE_UC_TABLE").put("asset_id", table);
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
    var link =
        ok(request("POST", linksPath(cls, "DATA_MAPPING"), linkBody("ASSET_TYPE_UC_TABLE", table)));
    var page = ok(request("POST", "/knowledge/pages", body.toString()));
    assertThat(page.path("data_mapping").path("asset_id").asText()).isEqualTo("kp.s.orders");
    assertThat(page.path("column").asText()).isEqualTo("amount");
    var stored = ok(request("GET", pagePath(page), null));
    assertThat(stored.path("data_mapping").path("asset_id").asText()).isEqualTo("kp.s.orders");
    assertThat(stored.path("column").asText()).isEqualTo("amount");
    var otherClass = createClass("Other concept");
    var move = JSON.createObjectNode().put("applies_to", otherClass.path("name").asText());
    error(
        request("PATCH", pagePath(page) + "?update_mask=applies_to", move.toString()),
        400,
        "INVALID_ARGUMENT");
    var tooLong = JSON.createObjectNode().put("column", "x".repeat(256));
    error(
        request("PATCH", pagePath(page) + "?update_mask=column", tooLong.toString()),
        400,
        "INVALID_ARGUMENT");
    body.put("column", "missing");
    var unknown = request("POST", "/knowledge/pages", body.toString());
    error(unknown, 400, "INVALID_ARGUMENT");
    assertThat(JSON.readTree(unknown.body()).path("message").asText())
        .isEqualTo("column must name a column of the mapped table");
    String linkName = link.path("name").asText();
    String linkId = linkName.substring(linkName.lastIndexOf('/') + 1);
    var protectedLink = request("DELETE", linksPath(cls, "DATA_MAPPING") + "/" + linkId, null);
    error(protectedLink, 400, "FAILED_PRECONDITION");
    assertThat(JSON.readTree(protectedLink.body()).path("message").asText()).contains("1 page");
    error(
        request("PATCH", pagePath(page) + "?update_mask=data_mapping", "{\"data_mapping\":null}"),
        400,
        "INVALID_ARGUMENT");
    var cleared =
        ok(
            request(
                "PATCH",
                pagePath(page) + "?update_mask=data_mapping,column",
                "{\"data_mapping\":null,\"column\":null}"));
    assertThat(cleared.has("data_mapping")).isFalse();
    assertThat(cleared.has("column")).isFalse();
    assertThat(request("DELETE", linksPath(cls, "DATA_MAPPING") + "/" + linkId, null).statusCode())
        .isEqualTo(200);
  }

  @Test
  public void ambiguous_column_matching_requires_an_exact_spelling() throws Exception {
    String tableId = createOrdersTable();
    // Model legacy metadata with two names that differ only by case.
    try (var session = hibernateConfigurator.getSessionFactory().openSession()) {
      var transaction = session.beginTransaction();
      var original =
          session
              .createSelectionQuery(
                  "from ColumnInfoDAO c where c.table.id = :id and c.name = 'amount'",
                  ColumnInfoDAO.class)
              .setParameter("id", UUID.fromString(tableId))
              .getSingleResult();
      var duplicate = ColumnInfoDAO.from(original.toColumnInfo());
      duplicate.setId(UUID.randomUUID());
      duplicate.setName("AMOUNT");
      duplicate.setOrdinalPosition((short) 1);
      duplicate.setTable(original.getTable());
      session.persist(duplicate);
      transaction.commit();
    }
    var cls = createClass("Order");
    ok(request("POST", linksPath(cls, "DATA_MAPPING"), linkBody("ASSET_TYPE_UC_TABLE", tableId)));
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Amount")
            .put("page_type", "PROPERTY")
            .put("datatype", "DECIMAL")
            .put("applies_to", cls.path("name").asText())
            .put("column", "AmOuNt");
    body.putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", tableId);
    var ambiguous = request("POST", "/knowledge/pages", body.toString());
    error(ambiguous, 400, "INVALID_ARGUMENT");
    assertThat(JSON.readTree(ambiguous.body()).path("message").asText())
        .isEqualTo(
            "column matches more than one column of the mapped table; use its exact spelling");
    for (String exact : java.util.List.of("amount", "AMOUNT")) {
      body.put("column", exact);
      assertThat(ok(request("POST", "/knowledge/pages", body.toString())).path("column").asText())
          .isEqualTo(exact);
    }
  }

  @Test
  public void function_links_are_removed() throws Exception {
    createOrdersTable();
    createFunction();
    var cls = createClass("Calculation");
    String function = "kp.s.net_amount";
    for (String category : java.util.List.of("SOURCE", "RELATED_ASSETS", "DATA_MAPPING")) {
      error(
          request("POST", linksPath(cls, category), linkBody("ASSET_TYPE_UC_FUNCTION", function)),
          400,
          "INVALID_ARGUMENT");
    }
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Calculated amount")
            .put("page_type", "PROPERTY")
            .put("datatype", "FLOAT")
            .put("applies_to", cls.path("name").asText());
    body.putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_FUNCTION")
        .put("asset_id", function);
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
  }

  @Test
  public void force_deleting_a_domain_cannot_break_other_domains_references() throws Exception {
    ok(request("POST", "/domains?domain_id=operations", "{\"tag_key\":\"operations\"}"));
    var cls = createClass("Customer");
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/operations")
            .put("display_name", "Customer id")
            .put("page_type", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", cls.path("name").asText());
    var page = ok(request("POST", "/knowledge/pages", body.toString()));
    var response = request("DELETE", "/domains/finance?force=true", null);
    error(response, 400, "FAILED_PRECONDITION");
    assertThat(JSON.readTree(response.body()).path("message").asText()).contains("1");
    assertThat(ok(request("GET", pagePath(page), null)).path("applies_to"))
        .isEqualTo(cls.path("name"));
  }

  @Test
  public void class_pages_reject_every_other_typed_field() throws Exception {
    String table = createOrdersTable();
    var target = createClass("Valid target");
    var values =
        JSON.createObjectNode()
            .put("datatype", "STRING")
            .put("applies_to", target.path("name").asText())
            .put("column", "amount")
            .put("origin", target.path("name").asText())
            .put("destination", target.path("name").asText())
            .put("cardinality", "ONE_TO_ONE")
            .put("axioms", "text");
    values
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", table);
    var fields = values.fieldNames();
    while (fields.hasNext()) {
      String field = fields.next();
      var body =
          JSON.createObjectNode()
              .put("domain", "domains/finance")
              .put("display_name", "Wrong field")
              .put("page_type", "CLASS")
              .put("description", "A concept");
      body.set(field, values.get(field));
      var response = request("POST", "/knowledge/pages", body.toString());
      error(response, 400, "INVALID_ARGUMENT");
      assertThat(JSON.readTree(response.body()).path("message").asText()).contains(field);
    }
  }

  @Test
  public void property_and_relationship_reject_each_others_fields() throws Exception {
    String table = createOrdersTable();
    var cls = createClass("Concept");
    var property =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Property")
            .put("page_type", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", cls.path("name").asText());
    var relation =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Relationship")
            .put("page_type", "RELATIONSHIP")
            .put("origin", cls.path("name").asText())
            .put("destination", cls.path("name").asText());
    for (String field : java.util.List.of("origin", "destination", "cardinality", "axioms")) {
      var body = property.deepCopy();
      body.put(
          field,
          field.equals("cardinality")
              ? "ONE_TO_ONE"
              : field.equals("axioms") ? "text" : cls.path("name").asText());
      var response = request("POST", "/knowledge/pages", body.toString());
      error(response, 400, "INVALID_ARGUMENT");
      assertThat(JSON.readTree(response.body()).path("message").asText()).contains(field);
    }
    for (String field : java.util.List.of("datatype", "applies_to", "column", "data_mapping")) {
      var body = relation.deepCopy();
      if (field.equals("data_mapping")) {
        body.putObject(field).put("asset_type", "ASSET_TYPE_UC_TABLE").put("asset_id", table);
      } else {
        body.put(
            field,
            field.equals("datatype")
                ? "STRING"
                : field.equals("applies_to") ? cls.path("name").asText() : "amount");
      }
      var response = request("POST", "/knowledge/pages", body.toString());
      error(response, 400, "INVALID_ARGUMENT");
      assertThat(JSON.readTree(response.body()).path("message").asText()).contains(field);
    }
  }

  @Test
  public void malformed_mappings_and_columns_name_the_invalid_field() throws Exception {
    var cls = createClass("Concept");
    for (String mapping :
        java.util.List.of(
            "{}",
            "{\"asset_type\":\"ASSET_TYPE_UC_TABLE\"}",
            "{\"asset_type\":\"ASSET_TYPE_ACCOUNT_PAGE\",\"asset_id\":\"pages/x\"}",
            "{\"asset_type\":\"ASSET_TYPE_UC_TABLE\",\"asset_id\":\"not-an-asset\"}",
            "{\"asset_type\":\"ASSET_TYPE_UC_TABLE\",\"asset_id\":\"00000000-0000-0000-0000-000000000000\"}",
            "{\"asset_type\":\"UNKNOWN\",\"asset_id\":\"kp.s.table\"}")) {
      var body =
          JSON.createObjectNode()
              .put("domain", "domains/finance")
              .put("display_name", "Invalid mapping")
              .put("page_type", "PROPERTY")
              .put("datatype", "STRING")
              .put("applies_to", cls.path("name").asText());
      body.set("data_mapping", JSON.readTree(mapping));
      var response = request("POST", "/knowledge/pages", body.toString());
      error(response, 400, "INVALID_ARGUMENT");
      assertThat(JSON.readTree(response.body()).path("message").asText()).contains("data_mapping");
    }
    var withoutMapping =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Column without mapping")
            .put("page_type", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", cls.path("name").asText())
            .put("column", "id");
    var response = request("POST", "/knowledge/pages", withoutMapping.toString());
    error(response, 400, "INVALID_ARGUMENT");
    assertThat(JSON.readTree(response.body()).path("message").asText()).contains("column");
  }

  @Test
  public void references_must_name_existing_class_pages() throws Exception {
    var cls = createClass("Class");
    var regular = createPage("Regular", null);
    for (String field : java.util.List.of("applies_to", "origin", "destination")) {
      for (String bad :
          java.util.List.of(
              "not-a-page",
              regular.path("name").asText(),
              "pages/00000000-0000-0000-0000-000000000000")) {
        var body =
            JSON.createObjectNode()
                .put("domain", "domains/finance")
                .put("display_name", "Invalid reference")
                .put("page_type", field.equals("applies_to") ? "PROPERTY" : "RELATIONSHIP")
                .put("datatype", "STRING");
        if (field.equals("applies_to")) {
          body.put(field, bad);
        } else {
          body.remove("datatype");
          body.put("origin", cls.path("name").asText());
          body.put("destination", cls.path("name").asText());
          body.put(field, bad);
        }
        var response = request("POST", "/knowledge/pages", body.toString());
        error(response, 400, "INVALID_ARGUMENT");
        assertThat(JSON.readTree(response.body()).path("message").asText()).contains(field);
      }
    }
  }

  @Test
  public void relationship_categories_require_relationship_pages() throws Exception {
    String table = createOrdersTable();
    var cls = createClass("Concept");
    var input =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "First relationship")
            .put("page_type", "RELATIONSHIP")
            .put("origin", cls.path("name").asText())
            .put("destination", cls.path("name").asText());
    var first = ok(request("POST", "/knowledge/pages", input.toString()));
    input.put("display_name", "Second relationship");
    var second = ok(request("POST", "/knowledge/pages", input.toString()));
    for (String category : java.util.List.of("CHILD_RELATIONSHIP_OF", "EQUIVALENT_RELATIONSHIP")) {
      ok(
          request(
              "POST", linksPath(first, category), linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(second))));
      error(
          request("POST", linksPath(first, category), linkBody("ASSET_TYPE_UC_TABLE", table)),
          400,
          "INVALID_ARGUMENT");
      error(
          request(
              "POST",
              linksPath(first, category),
              linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/relation")),
          400,
          "INVALID_ARGUMENT");
      error(
          request(
              "POST", linksPath(cls, category), linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(second))),
          400,
          "INVALID_ARGUMENT");
      error(
          request("POST", linksPath(first, category), linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(cls))),
          400,
          "INVALID_ARGUMENT");
      error(
          request(
              "POST", linksPath(first, category), linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(first))),
          400,
          "INVALID_ARGUMENT");
    }
    error(
        request("POST", linksPath(first, "SOURCE"), linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(first))),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void typed_page_link_categories_enforce_source_and_target_types() throws Exception {
    String table = createOrdersTable();
    var first = createClass("First");
    var second = createClass("Second");
    var regular = createPage("Regular", null);
    error(
        request("POST", linksPath(regular, "DATA_MAPPING"), linkBody("ASSET_TYPE_UC_TABLE", table)),
        400,
        "INVALID_ARGUMENT");
    error(
        request(
            "POST",
            linksPath(first, "DATA_MAPPING"),
            linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(second))),
        400,
        "INVALID_ARGUMENT");
    for (String category : java.util.List.of("CHILD_OF", "EQUIVALENT_TO", "REPLACES")) {
      ok(
          request(
              "POST",
              linksPath(first, category),
              linkBody("ASSET_TYPE_ACCOUNT_PAGE", second.path("name").asText())));
      error(
          request("POST", linksPath(first, category), linkBody("ASSET_TYPE_UC_TABLE", table)),
          400,
          "INVALID_ARGUMENT");
      error(
          request(
              "POST",
              linksPath(first, category),
              linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/class")),
          400,
          "INVALID_ARGUMENT");
      error(
          request(
              "POST",
              linksPath(first, category),
              linkBody("ASSET_TYPE_ACCOUNT_PAGE", first.path("name").asText())),
          400,
          "INVALID_ARGUMENT");
      error(
          request(
              "POST",
              linksPath(regular, category),
              linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(second))),
          400,
          "INVALID_ARGUMENT");
      error(
          request(
              "POST", linksPath(first, category), linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(regular))),
          400,
          "INVALID_ARGUMENT");
    }
    error(
        request(
            "POST",
            linksPath(first, "DATA_MAPPING"),
            linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/")),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void unrelated_property_patch_does_not_revalidate_a_stale_mapping() throws Exception {
    String table = createOrdersTable();
    var cls = createClass("Order");
    ok(request("POST", linksPath(cls, "DATA_MAPPING"), linkBody("ASSET_TYPE_UC_TABLE", table)));
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Amount")
            .put("page_type", "PROPERTY")
            .put("datatype", "DECIMAL")
            .put("applies_to", cls.path("name").asText())
            .put("column", "amount");
    body.putObject("data_mapping").put("asset_type", "ASSET_TYPE_UC_TABLE").put("asset_id", table);
    var property = ok(request("POST", "/knowledge/pages", body.toString()));
    deleteOrdersTable();

    var published =
        ok(
            request(
                "PATCH", pagePath(property) + "?update_mask=state", "{\"state\":\"PUBLISHED\"}"));
    assertThat(published.path("state").asText()).isEqualTo("PUBLISHED");
    var renamed =
        ok(
            request(
                "PATCH",
                pagePath(property) + "?update_mask=display_name",
                "{\"display_name\":\"Total\"}"));
    assertThat(renamed.path("display_name").asText()).isEqualTo("Total");

    var mapping = JSON.createObjectNode();
    mapping
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", table);
    error(
        request("PATCH", pagePath(property) + "?update_mask=data_mapping", mapping.toString()),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void published_page_names_are_unique_within_typed_scope() throws Exception {
    var firstClass = createPublishedClass("First class");
    var secondClass = createPublishedClass("Second class");
    var thirdClass = createPublishedClass("Third class");
    var fourthClass = createPublishedClass("Fourth class");
    createPublishedClass("id");

    var firstId = createPublishedProperty("id", firstClass.path("name").asText());
    var secondId = createPublishedProperty("id", secondClass.path("name").asText());
    assertThat(firstId.path("page_type").asText()).isEqualTo("PROPERTY");
    assertThat(secondId.path("page_type").asText()).isEqualTo("PROPERTY");
    error(
        request(
            "POST",
            "/knowledge/pages",
            publishedPropertyBody("id", firstClass.path("name").asText()).toString()),
        409,
        "ALREADY_EXISTS");

    var firstPair =
        createPublishedRelationship(
            "connects", firstClass.path("name").asText(), secondClass.path("name").asText());
    var otherPair =
        createPublishedRelationship(
            "connects", thirdClass.path("name").asText(), fourthClass.path("name").asText());
    assertThat(firstPair.path("name")).isNotEqualTo(otherPair.path("name"));
    error(
        request(
            "POST",
            "/knowledge/pages",
            publishedRelationshipBody(
                    "connects", firstClass.path("name").asText(), secondClass.path("name").asText())
                .toString()),
        409,
        "ALREADY_EXISTS");
    var sameNameProperty = createPublishedProperty("id", thirdClass.path("name").asText());
    assertThat(sameNameProperty.path("display_name").asText()).isEqualTo("id");
  }

  @Test
  public void published_name_key_tracks_scope_changes() throws Exception {
    var first = createPublishedClass("Scope one");
    var second = createPublishedClass("Scope two");
    var property = createPublishedProperty("id", first.path("name").asText());
    var propertyId = UUID.fromString(property.path("name").asText().substring(6));
    String firstId = first.path("name").asText().substring(6);
    String secondId = second.path("name").asText().substring(6);
    try (var session = hibernateConfigurator.getSessionFactory().openSession()) {
      var row = session.find(PageDAO.class, propertyId);
      assertThat(row.getPublishedDisplayName()).isEqualTo("id\u001f" + firstId);
    }
    ok(
        request(
            "PATCH",
            pagePath(property) + "?update_mask=applies_to",
            JSON.createObjectNode().put("applies_to", second.path("name").asText()).toString()));
    try (var session = hibernateConfigurator.getSessionFactory().openSession()) {
      var row = session.find(PageDAO.class, propertyId);
      assertThat(row.getPublishedDisplayName()).isEqualTo("id\u001f" + secondId);
    }
    createPublishedProperty("id", first.path("name").asText());
  }

  @Test
  public void page_display_names_reject_control_characters_on_create_and_patch() throws Exception {
    var original = createPublishedClass("Safe name");
    for (String name :
        java.util.List.of("bad\u0000name", "bad\u001fname", "bad\u007fname", "\tname")) {
      var create =
          JSON.createObjectNode().put("domain", "domains/finance").put("display_name", name);
      var created = request("POST", "/knowledge/pages", create.toString());
      error(created, 400, "INVALID_ARGUMENT");
      assertThat(JSON.readTree(created.body()).path("message").asText())
          .contains("control characters");
      var patch = JSON.createObjectNode().put("display_name", name);
      var updated =
          request("PATCH", pagePath(original) + "?update_mask=display_name", patch.toString());
      error(updated, 400, "INVALID_ARGUMENT");
      assertThat(JSON.readTree(updated.body()).path("message").asText())
          .contains("control characters");
    }
  }

  private com.fasterxml.jackson.databind.node.ObjectNode publishedPropertyBody(
      String displayName, String appliesTo) {
    return JSON.createObjectNode()
        .put("domain", "domains/finance")
        .put("display_name", displayName)
        .put("page_type", "PROPERTY")
        .put("datatype", "STRING")
        .put("applies_to", appliesTo)
        .put("state", "PUBLISHED");
  }

  private com.fasterxml.jackson.databind.JsonNode createPublishedProperty(
      String displayName, String appliesTo) throws Exception {
    return ok(
        request(
            "POST", "/knowledge/pages", publishedPropertyBody(displayName, appliesTo).toString()));
  }

  private com.fasterxml.jackson.databind.node.ObjectNode publishedRelationshipBody(
      String displayName, String origin, String destination) {
    return JSON.createObjectNode()
        .put("domain", "domains/finance")
        .put("display_name", displayName)
        .put("page_type", "RELATIONSHIP")
        .put("origin", origin)
        .put("destination", destination)
        .put("state", "PUBLISHED");
  }

  private com.fasterxml.jackson.databind.JsonNode createPublishedRelationship(
      String displayName, String origin, String destination) throws Exception {
    return ok(
        request(
            "POST",
            "/knowledge/pages",
            publishedRelationshipBody(displayName, origin, destination).toString()));
  }

  private com.fasterxml.jackson.databind.JsonNode createPublishedClass(String displayName)
      throws Exception {
    return ok(
        request(
            "POST",
            "/knowledge/pages",
            JSON.createObjectNode()
                .put("domain", "domains/finance")
                .put("display_name", displayName)
                .put("page_type", "CLASS")
                .put("description", "A published class")
                .put("state", "PUBLISHED")
                .toString()));
  }

  private com.fasterxml.jackson.databind.JsonNode createClass(String name) throws Exception {
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", name)
            .put("description", "A business concept")
            .put("page_type", "CLASS");
    return ok(request("POST", "/knowledge/pages", body.toString()));
  }
}
