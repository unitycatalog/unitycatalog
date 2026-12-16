package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Page type and domain filters on Turtle exports. */
public class KnowledgePageTypeFilterTest extends PageTestBase {
  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.KNOWLEDGE_EXPORT_PAGE_SIZE.getKey(), "1");
  }

  @Test
  public void export_narrows_by_page_type_and_scopes_tokens() throws Exception {
    JsonNode first = typedPage("First class", "CLASS", null, null);
    JsonNode second = typedPage("Second class", "CLASS", null, null);
    JsonNode property = typedPage("Property", "PROPERTY", first, null);
    JsonNode relationship = typedPage("Relationship", "RELATIONSHIP", first, second);
    JsonNode regular = typedPage("Regular", "DEFAULT", null, null);

    String classFilter = "domain = \"domains/finance\" AND page_type = \"CLASS\"";
    String propertyFilter = "domain = \"domains/finance\" AND page_type = \"PROPERTY\"";
    var classPage = export(classFilter, null);
    assertThat(classPage.statusCode()).as(classPage.body()).isEqualTo(200);
    String token = nextToken(classPage.body());
    assertThat(token).isNotBlank();
    var classPage2 = export(classFilter, token);
    assertThat(classPage2.statusCode()).as(classPage2.body()).isEqualTo(200);
    assertThat(classPage.body() + classPage2.body())
        .contains(first.path("name").asText(), second.path("name").asText())
        .doesNotContain(property.path("name").asText(), relationship.path("name").asText());
    error(export(propertyFilter, token), 400, "INVALID_ARGUMENT");

    var onlyProperty = export(propertyFilter, null);
    assertThat(onlyProperty.statusCode()).as(onlyProperty.body()).isEqualTo(200);
    assertThat(onlyProperty.body())
        .contains(property.path("name").asText())
        .doesNotContain(relationship.path("name").asText(), regular.path("name").asText());
    var onlyRelationship = export("page_type = \"RELATIONSHIP\"", null);
    assertThat(onlyRelationship.statusCode()).as(onlyRelationship.body()).isEqualTo(200);
    assertThat(onlyRelationship.body())
        .contains(relationship.path("name").asText())
        .doesNotContain(property.path("name").asText());
    var onlyDefault = export("page_type = \"DEFAULT\"", null);
    assertThat(onlyDefault.statusCode()).as(onlyDefault.body()).isEqualTo(200);
    assertThat(onlyDefault.body()).contains(regular.path("name").asText());
    error(export("page_type = \"UNKNOWN\"", null), 400, "INVALID_ARGUMENT");
    error(request("GET", "/knowledge/export?format=JSONL", null), 400, "INVALID_ARGUMENT");
  }

  private JsonNode typedPage(String displayName, String type, JsonNode first, JsonNode second)
      throws Exception {
    ObjectNode body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", displayName)
            .put("page_type", type)
            .put("state", "PUBLISHED");
    if (type.equals("CLASS")) body.put("description", "A concept");
    if (type.equals("PROPERTY")) {
      body.put("datatype", "STRING").put("applies_to", first.path("name").asText());
    }
    if (type.equals("RELATIONSHIP")) {
      body.put("origin", first.path("name").asText())
          .put("destination", second.path("name").asText());
    }
    return ok(request("POST", "/knowledge/pages", body.toString()));
  }

  private java.net.http.HttpResponse<String> export(String filter, String token) throws Exception {
    String query = "?format=TURTLE&filter=" + URLEncoder.encode(filter, StandardCharsets.UTF_8);
    if (token != null) query += "&page_token=" + URLEncoder.encode(token, StandardCharsets.UTF_8);
    return request("GET", "/knowledge/export" + query, null);
  }

  private static String nextToken(String turtle) {
    var matcher = Pattern.compile("uc:nextPageToken \\\"([^\\\"]+)\\\"").matcher(turtle);
    return matcher.find() ? matcher.group(1) : null;
  }
}
