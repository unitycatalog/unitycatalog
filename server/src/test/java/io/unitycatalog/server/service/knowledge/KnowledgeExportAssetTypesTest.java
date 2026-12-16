package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

/** Turtle page-link regressions for the supported asset types. */
public class KnowledgeExportAssetTypesTest extends PageTestBase {
  private static final String TABLE = "kp.s.orders";
  private static final String URL = "https://wiki.example.com/source";

  @Test
  public void exports_table_page_and_url_links() throws Exception {
    String tableId = createOrdersTable();
    JsonNode source = createClass("Asset source");
    JsonNode target = createClass("Asset target");
    addLink(source, "DATA_MAPPING", "ASSET_TYPE_UC_TABLE", tableId);
    addLink(source, "CHILD_OF", "ASSET_TYPE_ACCOUNT_PAGE", id(target));
    addLink(source, "SOURCE", "ASSET_TYPE_EXTERNAL_URL", URL);

    var turtle = request("GET", "/knowledge/export?format=TURTLE", null);
    assertThat(turtle.statusCode()).as(turtle.body()).isEqualTo(200);
    assertThat(turtle.body())
        .contains(
            "uc:assetType uc:UcTable",
            "uc:assetType uc:AccountPage",
            "uc:assetType uc:ExternalUrl",
            TABLE,
            URL,
            "pages/" + id(target),
            "uc:category uc:DataMapping",
            "uc:category uc:ChildOf")
        .doesNotContain("uc:assetType uc:UcFunction");
  }

  @Test
  public void dropped_link_targets_are_absent_from_turtle() throws Exception {
    String tableId = createOrdersTable();
    JsonNode source = createClass("Remaining page");
    JsonNode target = createClass("Dropped page");
    addLink(source, "DATA_MAPPING", "ASSET_TYPE_UC_TABLE", tableId);
    addLink(source, "CHILD_OF", "ASSET_TYPE_ACCOUNT_PAGE", id(target));
    addLink(source, "SOURCE", "ASSET_TYPE_EXTERNAL_URL", URL);
    deleteOrdersTable();
    assertThat(request("DELETE", pagePath(target), null).statusCode()).isEqualTo(200);

    var turtle = request("GET", "/knowledge/export?format=TURTLE", null);
    assertThat(turtle.statusCode()).as(turtle.body()).isEqualTo(200);
    assertThat(turtle.body())
        .contains("Remaining page", URL, "uc:assetType uc:ExternalUrl")
        .doesNotContain(
            TABLE, id(target), "uc:assetType uc:UcTable", "uc:assetType uc:AccountPage");
  }

  private JsonNode createClass(String name) throws Exception {
    ObjectNode body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", name)
            .put("description", "A concept")
            .put("page_type", "CLASS")
            .put("state", "PUBLISHED");
    return ok(request("POST", "/knowledge/pages", body.toString()));
  }

  private void addLink(JsonNode page, String category, String type, String target)
      throws Exception {
    ok(request("POST", linksPath(page, category), linkBody(type, target)));
  }
}
