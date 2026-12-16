package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Typed records remain complete and uniquely addressed across Turtle export pages. */
public class KnowledgeTurtleTypedPagingTest extends PageTestBase {
  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.KNOWLEDGE_EXPORT_PAGE_SIZE.getKey(), "1");
  }

  @Test
  public void typed_records_survive_small_export_pages() throws Exception {
    JsonNode first = createTyped("Page class", "CLASS");
    JsonNode second = createTyped("Page target", "CLASS");
    ObjectNode property =
        body("Page property", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", first.path("name").asText());
    JsonNode prop = ok(request("POST", "/knowledge/pages", property.toString()));
    ObjectNode relationship =
        body("Page relation", "RELATIONSHIP")
            .put("origin", first.path("name").asText())
            .put("destination", second.path("name").asText())
            .put("cardinality", "MANY_TO_ONE");
    JsonNode rel = ok(request("POST", "/knowledge/pages", relationship.toString()));
    JsonNode regular = createPage("Page freeform", "PUBLISHED");
    ok(
        request(
            "POST", linksPath(first, "CHILD_OF"), linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(second))));
    String filter = URLEncoder.encode("domain = \"domains/finance\"", StandardCharsets.UTF_8);
    String base = "urn:unitycatalog:" + scopeId() + ":";
    String token = null;
    StringBuilder all = new StringBuilder();
    Set<String> tokens = new HashSet<>();
    int pages = 0;
    do {
      String path =
          "/knowledge/export?format=TURTLE&filter="
              + filter
              + (token == null
                  ? ""
                  : "&page_token=" + URLEncoder.encode(token, StandardCharsets.UTF_8));
      var response = request("GET", path, null);
      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
      int pagesInResponse = response.body().split("a skos:Concept, uc:Page", -1).length - 1;
      int domainsInResponse =
          response.body().split("a skos:ConceptScheme, uc:Domain", -1).length - 1;
      assertThat(pagesInResponse + domainsInResponse).isEqualTo(1);
      assertThat(response.body().split("a uc:ExportPage", -1)).hasSize(2);
      var match = Pattern.compile("uc:nextPageToken \\\"([^\\\"]+)\\\"").matcher(response.body());
      token = match.find() ? match.group(1) : null;
      if (token != null) assertThat(tokens.add(token)).isTrue();
      all.append(response.body());
      pages++;
      assertThat(pages).isLessThanOrEqualTo(6);
    } while (token != null);
    assertThat(pages).isEqualTo(6);
    String result = all.toString();
    for (JsonNode page : List.of(first, second, prop, rel, regular)) {
      String subject = "<" + base + page.path("name").asText() + "> a skos:Concept, uc:Page";
      assertThat(result.split(Pattern.quote(subject), -1)).hasSize(2);
    }
    assertThat(result)
        .contains(
            "a owl:Class",
            "a owl:DatatypeProperty",
            "a owl:ObjectProperty",
            "uc:pageType uc:DefaultPage",
            "uc:pageType uc:ClassPage",
            "uc:pageType uc:PropertyPage",
            "uc:pageType uc:RelationshipPage",
            "uc:cardinality uc:ManyToOne",
            "uc:assetLink [");
  }

  @Test
  public void unfiltered_export_pages_domains_then_pages_with_each_link_once() throws Exception {
    JsonNode first = createPage("First page", "PUBLISHED");
    JsonNode second = createPage("Second page", "PUBLISHED");
    String firstUrl = "https://example.org/first";
    String secondUrl = "https://example.org/second";
    ok(request("POST", linksPath(first, "SOURCE"), linkBody("ASSET_TYPE_EXTERNAL_URL", firstUrl)));
    ok(
        request(
            "POST", linksPath(second, "SOURCE"), linkBody("ASSET_TYPE_EXTERNAL_URL", secondUrl)));

    String token = null;
    StringBuilder all = new StringBuilder();
    Set<String> tokens = new HashSet<>();
    int pages = 0;
    do {
      String path =
          "/knowledge/export?format=TURTLE"
              + (token == null
                  ? ""
                  : "&page_token=" + URLEncoder.encode(token, StandardCharsets.UTF_8));
      var response = request("GET", path, null);
      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
      String body = response.body();
      int domains = body.split("a skos:ConceptScheme, uc:Domain", -1).length - 1;
      int records = body.split("a skos:Concept, uc:Page", -1).length - 1;
      assertThat(domains + records).isEqualTo(1);
      if (pages == 0) {
        assertThat(domains).isEqualTo(1);
        assertThat(body).doesNotContain("uc:assetLink [");
      } else {
        assertThat(records).isEqualTo(1);
        assertThat(body.split(Pattern.quote("uc:assetLink ["), -1)).hasSize(2);
      }
      var match = Pattern.compile("uc:nextPageToken \\\"([^\\\"]+)\\\"").matcher(body);
      token = match.find() ? match.group(1) : null;
      if (token != null) assertThat(tokens.add(token)).isTrue();
      all.append(body);
      pages++;
      assertThat(pages).isLessThanOrEqualTo(3);
    } while (token != null);

    assertThat(pages).isEqualTo(3);
    String result = all.toString();
    String base = "urn:unitycatalog:" + scopeId() + ":";
    assertThat(
            result.split(
                Pattern.quote("<" + base + "domains/finance> a skos:ConceptScheme, uc:Domain"), -1))
        .hasSize(2);
    for (JsonNode page : List.of(first, second)) {
      String subject = "<" + base + page.path("name").asText() + "> a skos:Concept, uc:Page";
      assertThat(result.split(Pattern.quote(subject), -1)).hasSize(2);
    }
    for (String url : List.of(firstUrl, secondUrl)) {
      assertThat(result.split(Pattern.quote("uc:asset <" + url + ">"), -1)).hasSize(2);
    }
  }

  private JsonNode createTyped(String name, String type) throws Exception {
    return ok(request("POST", "/knowledge/pages", body(name, type).toString()));
  }

  private ObjectNode body(String name, String type) {
    return JSON.createObjectNode()
        .put("domain", "domains/finance")
        .put("display_name", name)
        .put("description", "A typed page")
        .put("page_type", type)
        .put("state", "PUBLISHED");
  }
}
