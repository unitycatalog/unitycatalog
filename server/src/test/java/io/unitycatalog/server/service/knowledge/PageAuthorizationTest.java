package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.auth0.jwt.JWT;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

/** Exercises the page write gate through an authorization-enabled server. */
public class PageAuthorizationTest extends SdkAccessControlBaseCRUDTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final HttpClient http = HttpClient.newHttpClient();

  private HttpResponse<String> request(String token, String method, String path, String body)
      throws Exception {
    var request =
        HttpRequest.newBuilder(
                URI.create(serverConfig.getServerUrl() + "/api/2.1/unity-catalog" + path))
            .header("Authorization", "Bearer " + token)
            .header("Content-Type", "application/json")
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body))
            .build();
    return http.send(request, HttpResponse.BodyHandlers.ofString());
  }

  @Test
  public void writes_follow_domain_page_permissions_and_reads_follow_the_page_rule()
      throws Exception {
    createTestUser(REGULAR_1);
    createTestUser(REGULAR_2);
    String admin = adminConfig.getAuthToken();
    String curator = createTestJwtToken(REGULAR_1);
    String other = createTestJwtToken(REGULAR_2);
    assertThat(
            request(admin, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}")
                .statusCode())
        .isEqualTo(200);
    // Any authenticated principal who can read the domain may create a DRAFT page they own.
    String draftInput = "{\"domain\":\"domains/finance\",\"display_name\":\"Draft\"}";
    var otherOwned =
        JSON.createObjectNode().put("domain", "domains/finance").put("display_name", "Other owner");
    otherOwned.putArray("owner_ids").add(REGULAR_1);
    assertThat(request(other, "POST", "/knowledge/pages", otherOwned.toString()).statusCode())
        .isEqualTo(403);
    var ownerDraft = request(other, "POST", "/knowledge/pages", draftInput);
    assertThat(ownerDraft.statusCode()).as(ownerDraft.body()).isEqualTo(200);
    String ownerDraftName = JSON.readTree(ownerDraft.body()).path("name").asText();
    assertThat(request(other, "DELETE", "/knowledge/" + ownerDraftName, null).statusCode())
        .isEqualTo(200);
    var created = request(curator, "POST", "/knowledge/pages", draftInput);
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    var draft = JSON.readTree(created.body());
    assertThat(draft.path("state").asText()).isEqualTo("DRAFT");
    assertThat(draft.path("owner_ids").get(0).asText()).isEqualTo(JWT.decode(curator).getSubject());
    String draftPath =
        "/knowledge/pages/" + draft.path("name").asText().substring("pages/".length());
    // Publishing it needs MODIFY (page manager) or MANAGE (domain admin) on the domain.
    var publish =
        request(curator, "PATCH", draftPath + "?update_mask=state", "{\"state\":\"PUBLISHED\"}");
    assertThat(publish.statusCode()).as(publish.body()).isEqualTo(403);
    assertThat(JSON.readTree(publish.body()).path("error_code").asText())
        .isEqualTo("PERMISSION_DENIED");
    // The owner may edit their own draft.
    assertThat(
            request(
                    curator,
                    "PATCH",
                    draftPath + "?update_mask=display_name",
                    "{\"display_name\":\"Draft renamed\"}")
                .statusCode())
        .isEqualTo(200);
    var transfer = JSON.createObjectNode();
    transfer.putArray("owner_ids").add(REGULAR_2);
    assertThat(
            request(curator, "PATCH", draftPath + "?update_mask=owner_ids", transfer.toString())
                .statusCode())
        .isEqualTo(403);
    // A curator with MODIFY on the domain may publish it.
    grantPermissions(REGULAR_1, SecurableType.DOMAIN, "finance", Privileges.MODIFY);
    otherOwned.putArray("owner_ids").add(REGULAR_2);
    var managedDraft = request(curator, "POST", "/knowledge/pages", otherOwned.toString());
    assertThat(managedDraft.statusCode()).as(managedDraft.body()).isEqualTo(200);
    assertThat(
            request(curator, "PATCH", draftPath + "?update_mask=state", "{\"state\":\"PUBLISHED\"}")
                .statusCode())
        .as(request(curator, "GET", draftPath, null).body())
        .isEqualTo(200);
    // A published page is readable by any authenticated principal, but editing it still needs a
    // page manager: the owner's draft rights end with the draft.
    assertThat(request(other, "GET", draftPath, null).statusCode()).isEqualTo(200);
    var edited =
        request(
            other, "PATCH", draftPath + "?update_mask=display_name", "{\"display_name\":\"Nope\"}");
    assertThat(edited.statusCode()).as(edited.body()).isEqualTo(403);
    // Creating a PUBLISHED page, or one owned by someone else, needs the grant.
    String publishedInput =
        "{\"domain\":\"domains/finance\",\"display_name\":\"Pub\",\"state\":\"PUBLISHED\"}";
    assertThat(request(other, "POST", "/knowledge/pages", publishedInput).statusCode())
        .isEqualTo(403);
    var publishedPage = request(admin, "POST", "/knowledge/pages", publishedInput);
    assertThat(publishedPage.statusCode()).as(publishedPage.body()).isEqualTo(200);
    var otherPublished =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Owned published")
            .put("state", "PUBLISHED");
    otherPublished.putArray("owner_ids").add(REGULAR_2);
    var ownedPublished = request(admin, "POST", "/knowledge/pages", otherPublished.toString());
    assertThat(ownedPublished.statusCode()).as(ownedPublished.body()).isEqualTo(200);
    String ownedPublishedPath =
        "/knowledge/" + JSON.readTree(ownedPublished.body()).path("name").asText();
    assertThat(
            request(
                    other,
                    "PATCH",
                    ownedPublishedPath + "?update_mask=state",
                    "{\"state\":\"DRAFT\"}")
                .statusCode())
        .isEqualTo(403);
    // A draft is read by its owner and the domain's curators; another user gets a 404.
    var ownDraft = JSON.readTree(request(curator, "POST", "/knowledge/pages", draftInput).body());
    String ownDraftPath =
        "/knowledge/pages/" + ownDraft.path("name").asText().substring("pages/".length());
    assertThat(request(curator, "GET", ownDraftPath, null).statusCode()).isEqualTo(200);
    assertThat(request(other, "GET", ownDraftPath, null).statusCode()).isEqualTo(404);
    String anonymousPath = ownDraftPath;
    var anonymous =
        HttpRequest.newBuilder(
                URI.create(serverConfig.getServerUrl() + "/api/2.1/unity-catalog" + anonymousPath))
            .GET()
            .build();
    assertThat(http.send(anonymous, HttpResponse.BodyHandlers.ofString()).statusCode())
        .isEqualTo(401);
    // Deleting someone else's page needs the grant; the owner may delete their own draft.
    assertThat(request(other, "DELETE", ownDraftPath, null).statusCode()).isEqualTo(404);
    assertThat(request(curator, "DELETE", ownDraftPath, null).statusCode()).isEqualTo(200);
    // Links follow the page rule: another user's page needs a grant to change its links.
    String scope =
        JSON.readTree(request(admin, "GET", "/metastore_summary", null).body())
            .path("metastore_id")
            .asText();
    var link =
        JSON.createObjectNode()
            .put("asset_type", "ASSET_TYPE_EXTERNAL_URL")
            .put("asset_scope_id", scope)
            .put("asset_id", "https://example.org/doc");
    String pubPath =
        "/knowledge/pages/"
            + JSON.readTree(publishedPage.body())
                .path("name")
                .asText()
                .substring("pages/".length());
    String linksPath = pubPath + "/asset-link-categories/SOURCE/asset-links";
    assertThat(request(other, "POST", linksPath, link.toString()).statusCode()).isEqualTo(403);
    assertThat(request(admin, "POST", linksPath, link.toString()).statusCode()).isEqualTo(200);
    String linkName =
        JSON.readTree(request(curator, "GET", linksPath, null).body())
            .path("asset_links")
            .get(0)
            .path("name")
            .asText();
    String linkPath = linksPath + "/" + linkName.substring(linkName.lastIndexOf('/') + 1);
    assertThat(request(other, "GET", linkPath, null).statusCode()).isEqualTo(200);
    assertThat(request(other, "DELETE", linkPath, null).statusCode()).isEqualTo(403);
    assertThat(request(other, "DELETE", pubPath, null).statusCode()).isEqualTo(403);
    assertThat(request(admin, "DELETE", linkPath, null).statusCode()).isEqualTo(200);
    assertThat(request(admin, "DELETE", pubPath, null).statusCode()).isEqualTo(200);
    assertThat(request(admin, "DELETE", draftPath, null).statusCode()).isEqualTo(200);
  }

  @Test
  public void page_link_targets_must_be_readable() throws Exception {
    createTestUser(REGULAR_1);
    createTestUser(REGULAR_2);
    String admin = adminConfig.getAuthToken();
    String writer = createTestJwtToken(REGULAR_1);
    String owner = createTestJwtToken(REGULAR_2);
    assertThat(
            request(admin, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}")
                .statusCode())
        .isEqualTo(200);
    var source =
        request(
            writer,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Source\"}");
    var hidden =
        request(
            owner,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Hidden\"}");
    assertThat(source.statusCode()).as(source.body()).isEqualTo(200);
    assertThat(hidden.statusCode()).as(hidden.body()).isEqualTo(200);
    String sourceName = JSON.readTree(source.body()).path("name").asText();
    String hiddenName = JSON.readTree(hidden.body()).path("name").asText();
    String scope =
        JSON.readTree(request(admin, "GET", "/metastore_summary", null).body())
            .path("metastore_id")
            .asText();
    String path = "/knowledge/" + sourceName + "/asset-link-categories/SOURCE/asset-links";
    var link =
        JSON.createObjectNode()
            .put("asset_type", "ASSET_TYPE_ACCOUNT_PAGE")
            .put("asset_scope_id", scope)
            .put("asset_id", hiddenName);
    var denied = request(writer, "POST", path, link.toString());
    assertThat(denied.statusCode()).as(denied.body()).isEqualTo(404);
    assertThat(JSON.readTree(denied.body()).path("error_code").asText()).isEqualTo("NOT_FOUND");
    // A denied link must not leave a reference that blocks its owner's delete.
    assertThat(request(owner, "DELETE", "/knowledge/" + hiddenName, null).statusCode())
        .isEqualTo(200);
    var missing = request(writer, "POST", path, link.toString());
    assertThat(missing.statusCode()).as(missing.body()).isEqualTo(404);
    assertThat(JSON.readTree(missing.body())).isEqualTo(JSON.readTree(denied.body()));
    var second =
        request(
            owner,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Second\"}");
    assertThat(second.statusCode()).as(second.body()).isEqualTo(200);
    String secondName = JSON.readTree(second.body()).path("name").asText();
    link.put("asset_id", secondName);
    var ownerSource =
        request(
            owner,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Owner source\"}");
    assertThat(ownerSource.statusCode()).as(ownerSource.body()).isEqualTo(200);
    String ownerPath =
        "/knowledge/"
            + JSON.readTree(ownerSource.body()).path("name").asText()
            + "/asset-link-categories/SOURCE/asset-links";
    assertThat(request(owner, "POST", ownerPath, link.toString()).statusCode()).isEqualTo(200);
    grantPermissions(REGULAR_1, SecurableType.DOMAIN, "finance", Privileges.MODIFY);
    var permitted = request(writer, "POST", path, link.toString());
    assertThat(permitted.statusCode()).as(permitted.body()).isEqualTo(200);
  }

  @Test
  public void typed_page_references_must_be_readable_on_create_and_update() throws Exception {
    createTestUser(REGULAR_1);
    createTestUser(REGULAR_2);
    String admin = adminConfig.getAuthToken();
    String writer = createTestJwtToken(REGULAR_1);
    String owner = createTestJwtToken(REGULAR_2);
    assertThat(
            request(admin, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}")
                .statusCode())
        .isEqualTo(200);
    var hidden =
        request(
            owner,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Hidden"
                + " class\",\"description\":\"Class\",\"page_type\":\"CLASS\"}");
    var wrongType =
        request(
            owner,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Hidden non-class\"}");
    var visible =
        request(
            admin,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Visible class\","
                + "\"description\":\"Class\",\"page_type\":\"CLASS\",\"state\":\"PUBLISHED\"}");
    assertThat(hidden.statusCode()).as(hidden.body()).isEqualTo(200);
    assertThat(wrongType.statusCode()).as(wrongType.body()).isEqualTo(200);
    assertThat(visible.statusCode()).as(visible.body()).isEqualTo(200);
    String hiddenName = JSON.readTree(hidden.body()).path("name").asText();
    String wrongName = JSON.readTree(wrongType.body()).path("name").asText();
    String visibleName = JSON.readTree(visible.body()).path("name").asText();
    String missingName = "pages/" + java.util.UUID.randomUUID();
    for (String field : java.util.List.of("applies_to", "origin", "destination")) {
      var body =
          JSON.createObjectNode()
              .put("domain", "domains/finance")
              .put("display_name", "Draft " + field);
      if (field.equals("applies_to")) {
        body.put("page_type", "PROPERTY").put("datatype", "STRING");
      } else {
        body.put("page_type", "RELATIONSHIP")
            .put("origin", visibleName)
            .put("destination", visibleName);
      }
      body.put(field, hiddenName);
      var denied = request(writer, "POST", "/knowledge/pages", body.toString());
      body.put(field, missingName);
      var missing = request(writer, "POST", "/knowledge/pages", body.toString());
      body.put(field, wrongName);
      var wrong = request(writer, "POST", "/knowledge/pages", body.toString());
      assertThat(denied.statusCode()).as(denied.body()).isEqualTo(400);
      assertThat(missing.statusCode()).isEqualTo(400);
      assertThat(wrong.statusCode()).isEqualTo(400);
      assertThat(JSON.readTree(denied.body())).isEqualTo(JSON.readTree(missing.body()));
      assertThat(JSON.readTree(wrong.body())).isEqualTo(JSON.readTree(missing.body()));
      body.put(field, visibleName);
      var created = request(writer, "POST", "/knowledge/pages", body.toString());
      assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
      String path =
          "/knowledge/"
              + JSON.readTree(created.body()).path("name").asText()
              + "?update_mask="
              + field;
      var patch = JSON.createObjectNode().put(field, hiddenName);
      var deniedPatch = request(writer, "PATCH", path, patch.toString());
      patch.put(field, missingName);
      var missingPatch = request(writer, "PATCH", path, patch.toString());
      assertThat(deniedPatch.statusCode()).as(deniedPatch.body()).isEqualTo(400);
      assertThat(JSON.readTree(deniedPatch.body())).isEqualTo(JSON.readTree(missingPatch.body()));
    }
    grantPermissions(REGULAR_1, SecurableType.DOMAIN, "finance", Privileges.MODIFY);
    var property =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Curated property")
            .put("page_type", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", hiddenName);
    var allowed = request(writer, "POST", "/knowledge/pages", property.toString());
    assertThat(allowed.statusCode()).as(allowed.body()).isEqualTo(200);
  }

  @Test
  public void table_link_targets_must_be_readable() throws Exception {
    createTestUser(REGULAR_1);
    String admin = adminConfig.getAuthToken();
    String writer = createTestJwtToken(REGULAR_1);
    var api = io.unitycatalog.server.utils.TestUtils.createApiClient(adminConfig);
    new io.unitycatalog.server.sdk.catalog.SdkCatalogOperations(api)
        .createCatalog(new io.unitycatalog.client.model.CreateCatalog().name("harbor"));
    new io.unitycatalog.server.sdk.schema.SdkSchemaOperations(api)
        .createSchema(
            new io.unitycatalog.client.model.CreateSchema().catalogName("harbor").name("facts"));
    createExternalTable(
        new io.unitycatalog.client.api.TablesApi(api),
        "harbor",
        "facts",
        "private_table",
        java.nio.file.Files.createTempDirectory(testDirectoryRoot, "private-table").toString());
    assertThat(
            request(admin, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}")
                .statusCode())
        .isEqualTo(200);
    var source =
        request(
            writer,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Source\"}");
    assertThat(source.statusCode()).as(source.body()).isEqualTo(200);
    String path =
        "/knowledge/"
            + JSON.readTree(source.body()).path("name").asText()
            + "/asset-link-categories/SOURCE/asset-links";
    String scope =
        JSON.readTree(request(admin, "GET", "/metastore_summary", null).body())
            .path("metastore_id")
            .asText();
    var link =
        JSON.createObjectNode()
            .put("asset_type", "ASSET_TYPE_UC_TABLE")
            .put("asset_scope_id", scope)
            .put("asset_id", "harbor.facts.private_table");
    var denied = request(writer, "POST", path, link.toString());
    assertThat(denied.statusCode()).as(denied.body()).isEqualTo(404);
    assertThat(JSON.readTree(denied.body()).path("error_code").asText()).isEqualTo("NOT_FOUND");
    grantPermissions(REGULAR_1, SecurableType.CATALOG, "harbor", Privileges.USE_CATALOG);
    grantPermissions(REGULAR_1, SecurableType.SCHEMA, "harbor.facts", Privileges.USE_SCHEMA);
    grantPermissions(
        REGULAR_1, SecurableType.TABLE, "harbor.facts.private_table", Privileges.SELECT);
    var allowed = request(writer, "POST", path, link.toString());
    assertThat(allowed.statusCode()).as(allowed.body()).isEqualTo(200);
    assertThat(JSON.readTree(allowed.body()).path("asset_id").asText())
        .isEqualTo("harbor.facts.private_table");
    assertThat(request(admin, "DELETE", "/tables/harbor.facts.private_table", null).statusCode())
        .isEqualTo(200);
    var missing = request(writer, "POST", path, link.toString());
    assertThat(missing.statusCode()).as(missing.body()).isEqualTo(404);
    assertThat(JSON.readTree(denied.body())).isEqualTo(JSON.readTree(missing.body()));
  }

  @Test
  public void property_table_mapping_requires_read_access() throws Exception {
    createTestUser(REGULAR_1);
    String admin = adminConfig.getAuthToken();
    String writer = createTestJwtToken(REGULAR_1);
    var api = io.unitycatalog.server.utils.TestUtils.createApiClient(adminConfig);
    new io.unitycatalog.server.sdk.catalog.SdkCatalogOperations(api)
        .createCatalog(new io.unitycatalog.client.model.CreateCatalog().name("harbor"));
    new io.unitycatalog.server.sdk.schema.SdkSchemaOperations(api)
        .createSchema(
            new io.unitycatalog.client.model.CreateSchema().catalogName("harbor").name("facts"));
    createExternalTable(
        new io.unitycatalog.client.api.TablesApi(api),
        "harbor",
        "facts",
        "private_table",
        java.nio.file.Files.createTempDirectory(testDirectoryRoot, "mapping-table").toString());
    assertThat(
            request(admin, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}")
                .statusCode())
        .isEqualTo(200);
    var cls =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Class")
            .put("description", "Class")
            .put("page_type", "CLASS");
    cls.putArray("owner_ids").add(REGULAR_1);
    var created = request(admin, "POST", "/knowledge/pages", cls.toString());
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    String name = JSON.readTree(created.body()).path("name").asText();
    String scope =
        JSON.readTree(request(admin, "GET", "/metastore_summary", null).body())
            .path("metastore_id")
            .asText();
    var link =
        JSON.createObjectNode()
            .put("asset_type", "ASSET_TYPE_UC_TABLE")
            .put("asset_scope_id", scope)
            .put("asset_id", "harbor.facts.private_table");
    var linked =
        request(
            admin,
            "POST",
            "/knowledge/" + name + "/asset-link-categories/DATA_MAPPING/asset-links",
            link.toString());
    assertThat(linked.statusCode()).as(linked.body()).isEqualTo(200);
    var property =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Property")
            .put("page_type", "PROPERTY")
            .put("datatype", "STRING")
            .put("applies_to", name);
    property
        .putObject("data_mapping")
        .put("asset_type", "ASSET_TYPE_UC_TABLE")
        .put("asset_id", "harbor.facts.private_table");
    var denied = request(writer, "POST", "/knowledge/pages", property.toString());
    assertThat(denied.statusCode()).as(denied.body()).isEqualTo(400);
    grantPermissions(REGULAR_1, SecurableType.CATALOG, "harbor", Privileges.USE_CATALOG);
    grantPermissions(REGULAR_1, SecurableType.SCHEMA, "harbor.facts", Privileges.USE_SCHEMA);
    grantPermissions(
        REGULAR_1, SecurableType.TABLE, "harbor.facts.private_table", Privileges.SELECT);
    var allowed = request(writer, "POST", "/knowledge/pages", property.toString());
    assertThat(allowed.statusCode()).as(allowed.body()).isEqualTo(200);
    assertThat(request(admin, "DELETE", "/tables/harbor.facts.private_table", null).statusCode())
        .isEqualTo(200);
    var missing = request(writer, "POST", "/knowledge/pages", property.toString());
    assertThat(missing.statusCode()).as(missing.body()).isEqualTo(400);
    assertThat(JSON.readTree(denied.body())).isEqualTo(JSON.readTree(missing.body()));
  }

  @Test
  public void curator_can_read_other_drafts_with_pagination() throws Exception {
    createTestUser(REGULAR_1);
    createTestUser(REGULAR_2);
    String admin = adminConfig.getAuthToken();
    String curator = createTestJwtToken(REGULAR_1);
    String owner = createTestJwtToken(REGULAR_2);
    assertThat(
            request(admin, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}")
                .statusCode())
        .isEqualTo(200);
    assertThat(
            request(admin, "POST", "/domains?domain_id=marketing", "{\"tag_key\":\"marketing\"}")
                .statusCode())
        .isEqualTo(200);
    var foreign =
        request(
            owner,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/marketing\",\"display_name\":\"Foreign\"}");
    assertThat(foreign.statusCode()).as(foreign.body()).isEqualTo(200);
    String foreignName = JSON.readTree(foreign.body()).path("name").asText();
    var first =
        request(
            owner,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"One\"}");
    var second =
        request(
            owner,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/finance\",\"display_name\":\"Two\"}");
    assertThat(first.statusCode()).as(first.body()).isEqualTo(200);
    assertThat(second.statusCode()).as(second.body()).isEqualTo(200);
    String firstName = JSON.readTree(first.body()).path("name").asText();
    String secondName = JSON.readTree(second.body()).path("name").asText();
    assertThat(request(curator, "GET", "/knowledge/" + firstName, null).statusCode())
        .isEqualTo(404);
    grantPermissions(REGULAR_1, SecurableType.DOMAIN, "finance", Privileges.MODIFY);
    assertThat(request(curator, "GET", "/knowledge/" + firstName, null).statusCode())
        .isEqualTo(200);
    assertThat(request(curator, "GET", "/knowledge/" + foreignName, null).statusCode())
        .isEqualTo(404);
    var page1 = request(curator, "GET", "/knowledge/pages?page_size=1", null);
    assertThat(page1.statusCode()).as(page1.body()).isEqualTo(200);
    var json1 = JSON.readTree(page1.body());
    assertThat(json1.path("pages").size()).isEqualTo(1);
    String token = json1.path("next_page_token").asText();
    assertThat(token).isNotEmpty();
    var page2 =
        request(
            curator,
            "GET",
            "/knowledge/pages?page_size=1&page_token="
                + java.net.URLEncoder.encode(token, java.nio.charset.StandardCharsets.UTF_8),
            null);
    assertThat(page2.statusCode()).as(page2.body()).isEqualTo(200);
    var json2 = JSON.readTree(page2.body());
    assertThat(json2.path("pages").size()).isEqualTo(1);
    assertThat(
            java.util.Set.of(
                json1.path("pages").get(0).path("name").asText(),
                json2.path("pages").get(0).path("name").asText()))
        .containsExactlyInAnyOrder(firstName, secondName);
    assertThat(json2.path("next_page_token").asText()).isEmpty();
  }

  @Test
  public void idempotent_replay_requires_current_create_and_read_access() throws Exception {
    createTestUser(REGULAR_1);
    createTestUser(REGULAR_2);
    String admin = adminConfig.getAuthToken();
    String owner = createTestJwtToken(REGULAR_1);
    assertThat(
            request(admin, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}")
                .statusCode())
        .isEqualTo(200);
    String path = "/knowledge/pages?request_id=" + java.util.UUID.randomUUID();
    var input = JSON.createObjectNode().put("domain", "domains/finance").put("display_name", "One");
    var created = request(owner, "POST", path, input.toString());
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    String name = JSON.readTree(created.body()).path("name").asText();
    assertThat(request(owner, "POST", path, input.toString()).statusCode()).isEqualTo(200);
    input.put("state", "PUBLISHED");
    assertThat(request(owner, "POST", path, input.toString()).statusCode()).isEqualTo(403);
    input.remove("state");
    String transfer = "{\"owner_ids\":[\"" + REGULAR_2 + "\"]}";
    assertThat(
            request(admin, "PATCH", "/knowledge/" + name + "?update_mask=owner_ids", transfer)
                .statusCode())
        .isEqualTo(200);
    assertThat(request(owner, "GET", "/knowledge/" + name, null).statusCode()).isEqualTo(404);
    assertThat(request(owner, "POST", path, input.toString()).statusCode()).isEqualTo(404);
    String secondPath = "/knowledge/pages?request_id=" + java.util.UUID.randomUUID();
    input.put("display_name", "Two");
    assertThat(request(owner, "POST", secondPath, input.toString()).statusCode()).isEqualTo(200);
    assertThat(
            request(admin, "PATCH", "/domains/finance?update_mask=draft", "{\"draft\":true}")
                .statusCode())
        .isEqualTo(200);
    assertThat(request(owner, "POST", secondPath, input.toString()).statusCode()).isEqualTo(404);
    assertThat(request(owner, "POST", "/knowledge/pages", input.toString()).statusCode())
        .isEqualTo(404);
  }

  @Test
  public void pages_in_unreadable_domains_remain_hidden() throws Exception {
    createTestUser(REGULAR_1);
    String admin = adminConfig.getAuthToken();
    String reader = createTestJwtToken(REGULAR_1);
    assertThat(
            request(
                    admin,
                    "POST",
                    "/domains?domain_id=private-domain",
                    "{\"tag_key\":\"private-domain\",\"draft\":true}")
                .statusCode())
        .isEqualTo(200);
    var created =
        request(
            admin,
            "POST",
            "/knowledge/pages",
            "{\"domain\":\"domains/private-domain\",\"display_name\":\"Published\",\"state\":\"PUBLISHED\"}");
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    String name = JSON.readTree(created.body()).path("name").asText();
    assertThat(request(reader, "GET", "/knowledge/" + name, null).statusCode()).isEqualTo(404);
    grantPermissions(REGULAR_1, SecurableType.DOMAIN, "private-domain", Privileges.MODIFY);
    assertThat(request(reader, "GET", "/knowledge/" + name, null).statusCode()).isEqualTo(404);
    assertThat(request(admin, "GET", "/knowledge/" + name, null).statusCode()).isEqualTo(200);
    var listed =
        request(
            reader,
            "GET",
            "/knowledge/pages?filter="
                + java.net.URLEncoder.encode(
                    "domain = \"domains/private-domain\"", java.nio.charset.StandardCharsets.UTF_8),
            null);
    assertThat(listed.statusCode()).as(listed.body()).isEqualTo(200);
    assertThat(JSON.readTree(listed.body()).path("pages")).isEmpty();
  }
}
