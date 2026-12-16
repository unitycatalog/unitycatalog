package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class PageServiceTest extends PageTestBase {
  @Test
  public void delete_page_returns_empty_json() throws Exception {
    var page = createPage("Delete page", null);
    assertEmptyJsonDelete(request("DELETE", pagePath(page), null));
  }

  @Test
  public void delete_page_asset_link_returns_empty_json() throws Exception {
    var page = createPage("Delete link", null);
    var link =
        ok(
            request(
                "POST",
                linksPath(page, "SOURCE"),
                linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/reference")));
    String linkName = link.path("name").asText();
    String linkId = linkName.substring(linkName.lastIndexOf('/') + 1);
    assertEmptyJsonDelete(request("DELETE", linksPath(page, "SOURCE") + "/" + linkId, null));
  }

  private void assertEmptyJsonDelete(HttpResponse<String> response) throws Exception {
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.headers().firstValue("Content-Type").orElse(""))
        .startsWith("application/json");
    assertThat(JSON.readTree(response.body())).isEqualTo(JSON.createObjectNode());
  }

  @Test
  public void create_defaults_draft_and_owner() throws Exception {
    var page = createPage("Finance", null);
    assertThat(page.path("name").asText()).startsWith("pages/");
    assertThat(page.path("domain").asText()).isEqualTo("domains/finance");
    assertThat(page.path("state").asText()).isEqualTo("DRAFT");
    assertThat(page.path("owner_ids").isArray()).isTrue();
    assertThat(page.path("owner_ids").isEmpty()).isTrue();
    assertThat(page.has("source")).isFalse();
    assertThat(ok(request("GET", pagePath(page), null)).path("name")).isEqualTo(page.path("name"));
  }

  @Test
  public void page_responses_include_documented_fields_and_partial_patch_is_valid()
      throws Exception {
    var created = createPage("Finance", null);
    var fetched = ok(request("GET", pagePath(created), null));
    var patched =
        ok(
            request(
                "PATCH",
                pagePath(created) + "?update_mask=description",
                "{\"description\":\"Updated\"}"));
    var listed = ok(request("GET", "/knowledge/pages", null)).path("pages").get(0);
    for (var page : List.of(created, fetched, patched, listed)) {
      for (String field :
          List.of("name", "domain", "display_name", "state", "create_time", "update_time")) {
        assertThat(page.hasNonNull(field)).as(field).isTrue();
      }
    }
    assertThat(patched.path("description").asText()).isEqualTo("Updated");
    error(
        request("POST", "/knowledge/pages", "{\"display_name\":\"Missing domain\"}"),
        400,
        "INVALID_ARGUMENT");
    error(
        request("POST", "/knowledge/pages", "{\"domain\":\"domains/finance\"}"),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void create_requires_existing_well_formed_domain() throws Exception {
    var body = JSON.createObjectNode().put("display_name", "Page").put("domain", "finance");
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
    body.put("domain", "domains/missing");
    error(request("POST", "/knowledge/pages", body.toString()), 404, "NOT_FOUND");
  }

  @Test
  public void default_owner_is_caller_email() throws Exception {
    var properties = new io.unitycatalog.server.utils.ServerProperties(serverProperties);
    var repositories =
        new io.unitycatalog.server.persist.Repositories(
            hibernateConfigurator.getSessionFactory(),
            properties,
            org.mockito.Mockito.mock(
                io.unitycatalog.server.service.credential.CloudCredentialVendor.class));
    var readFilter =
        new io.unitycatalog.server.auth.decorator.KnowledgeReadFilter(
            new io.unitycatalog.server.auth.AllowingAuthorizer(), repositories, properties);
    var input =
        new io.unitycatalog.server.model.Page().domain("domains/finance").displayName("Owned");
    var page =
        repositories
            .getPageRepository()
            .create(input, java.util.Optional.empty(), "caller@example.org", readFilter, null);
    assertThat(page.getOwnerIds()).containsExactly("caller@example.org");
  }

  @Test
  public void malformed_resource_path_ids_are_not_found() throws Exception {
    String path = "/knowledge/pages/not-a-uuid";
    error(request("GET", path, null), 404, "NOT_FOUND");
    error(request("PATCH", path + "?update_mask=state", "{\"state\":\"DRAFT\"}"), 404, "NOT_FOUND");
    error(request("DELETE", path, null), 404, "NOT_FOUND");
    var page = createPage("Finance", null);
    String link = linksPath(page, "SOURCE") + "/not-a-uuid";
    error(request("GET", link, null), 404, "NOT_FOUND");
    error(request("DELETE", link, null), 404, "NOT_FOUND");

    UUID padded = UUID.fromString("00000001-0001-0001-0001-000000000001");
    try (var session = hibernateConfigurator.getSessionFactory().openSession()) {
      var tx = session.beginTransaction();
      UUID domainId =
          session
              .createSelectionQuery("select id from DomainDAO where domainId = :name", UUID.class)
              .setParameter("name", "finance")
              .getSingleResult();
      var now = new java.util.Date();
      session.persist(
          io.unitycatalog.server.persist.dao.PageDAO.builder()
              .id(padded)
              .domainId(domainId)
              .displayName("Padded")
              .state("DRAFT")
              .createTime(now)
              .updateTime(now)
              .build());
      session.persist(
          io.unitycatalog.server.persist.dao.PageAssetLinkDAO.builder()
              .id(padded)
              .pageId(UUID.fromString(id(page)))
              .category("SOURCE")
              .assetType("ASSET_TYPE_EXTERNAL_URL")
              .assetScopeId("scope")
              .assetUrl("https://example.org/x")
              .createTime(now)
              .build());
      tx.commit();
    }
    error(request("GET", "/knowledge/pages/1-1-1-1-1", null), 404, "NOT_FOUND");
    error(request("GET", linksPath(page, "SOURCE") + "/1-1-1-1-1", null), 404, "NOT_FOUND");
  }

  @Test
  public void published_name_unique_drafts_may_share() throws Exception {
    var first = createPage("Finance", "DRAFT");
    createPage("Finance", "DRAFT");
    createPage("Finance", "PUBLISHED");
    createPage("finance", "PUBLISHED");
    error(
        request("PATCH", pagePath(first) + "?update_mask=state", "{\"state\":\"PUBLISHED\"}"),
        409,
        "ALREADY_EXISTS");
  }

  @Test
  public void invalid_page_states_are_rejected() throws Exception {
    var create =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Bad")
            .put("state", "UNKNOWN");
    error(request("POST", "/knowledge/pages", create.toString()), 400, "INVALID_ARGUMENT");
    var page = createPage("Good", null);
    error(
        request("PATCH", pagePath(page) + "?update_mask=state", "{\"state\":\"UNKNOWN\"}"),
        400,
        "INVALID_ARGUMENT");
    error(
        request("PATCH", pagePath(page) + "?update_mask=state", "{\"state\":null}"),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void null_request_bodies_are_invalid() throws Exception {
    error(request("POST", "/knowledge/pages", "null"), 400, "INVALID_ARGUMENT");
    var page = createPage("Finance", null);
    error(request("PATCH", pagePath(page) + "?update_mask=state", "null"), 400, "INVALID_ARGUMENT");
    error(request("POST", linksPath(page, "SOURCE"), "null"), 400, "INVALID_ARGUMENT");
  }

  @Test
  public void synonyms_normalized() throws Exception {
    var body =
        JSON.createObjectNode().put("domain", "domains/finance").put("display_name", "Finance");
    body.putArray("synonyms").add(" z ").add("a").add("z");
    var page = ok(request("POST", "/knowledge/pages", body.toString()));
    assertThat(page.path("synonyms").toString()).isEqualTo("[\"a\",\"z\"]");
    var cleared =
        ok(request("PATCH", pagePath(page) + "?update_mask=synonyms", "{\"synonyms\":[]}"));
    assertThat(cleared.path("synonyms").isArray()).isTrue();
    assertThat(cleared.path("synonyms").isEmpty()).isTrue();
  }

  @Test
  public void body_exactly_1mib_accepted() throws Exception {
    String contents = "a".repeat(1024 * 1024);
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Finance")
            .put("body", contents);
    var page = ok(request("POST", "/knowledge/pages", body.toString()));
    assertThat(page.path("body").asText()).isEqualTo(contents);
  }

  @Test
  public void body_over_1mib_rejected() throws Exception {
    var body =
        JSON.createObjectNode()
            .put("domain", "domains/finance")
            .put("display_name", "Finance")
            .put("body", "a".repeat(1024 * 1024 + 1));
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
    body.put("body", "é".repeat(512 * 1024 + 1));
    error(request("POST", "/knowledge/pages", body.toString()), 400, "INVALID_ARGUMENT");
  }

  @Test
  public void update_mask_required_no_wildcard() throws Exception {
    var page = createPage("Finance", null);
    error(request("PATCH", pagePath(page), "{\"display_name\":\"New\"}"), 400, "INVALID_ARGUMENT");
    error(
        request("PATCH", pagePath(page) + "?update_mask=*", "{\"display_name\":\"New\"}"),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void same_domain_patch_is_noop_and_other_masked_fields_apply() throws Exception {
    var page = createPage("Finance", null);
    try (var session = hibernateConfigurator.getSessionFactory().openSession()) {
      var transaction = session.beginTransaction();
      var row =
          session.find(io.unitycatalog.server.persist.dao.PageDAO.class, UUID.fromString(id(page)));
      row.setUpdateTime(new java.util.Date(1_000L));
      transaction.commit();
    }
    var before = ok(request("GET", pagePath(page), null));
    var same =
        ok(
            request(
                "PATCH",
                pagePath(page) + "?update_mask=domain",
                "{\"domain\":\"domains/finance\"}"));
    assertThat(same).isEqualTo(before);
    assertThat(ok(request("GET", pagePath(page), null))).isEqualTo(before);
    var changed =
        ok(
            request(
                "PATCH",
                pagePath(page) + "?update_mask=domain,description",
                "{\"domain\":\"domains/finance\",\"description\":\"Updated\"}"));
    assertThat(changed.path("domain").asText()).isEqualTo("domains/finance");
    assertThat(changed.path("description").asText()).isEqualTo("Updated");
    var expected = (com.fasterxml.jackson.databind.node.ObjectNode) before.deepCopy();
    var actual = (com.fasterxml.jackson.databind.node.ObjectNode) changed.deepCopy();
    expected.put("description", "Updated");
    expected.remove("update_time");
    actual.remove("update_time");
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void moving_domain_rejected() throws Exception {
    var page = createPage("Finance", null);
    var moved =
        request("PATCH", pagePath(page) + "?update_mask=domain", "{\"domain\":\"domains/other\"}");
    error(moved, 400, "INVALID_ARGUMENT");
    assertThat(JSON.readTree(moved.body()).path("message").asText())
        .isEqualTo("moving a page to another domain isn't supported");
    assertThat(ok(request("GET", pagePath(page), null))).isEqualTo(page);
  }

  @Test
  public void owner_update_needs_exactly_one_existing_user() throws Exception {
    var page = createPage("Finance", null);
    for (String owners : List.of("[]", "[\"missing\"]", "[\"one\",\"two\"]")) {
      error(
          request(
              "PATCH", pagePath(page) + "?update_mask=owner_ids", "{\"owner_ids\":" + owners + "}"),
          400,
          "INVALID_ARGUMENT");
    }
    var user =
        new io.unitycatalog.server.persist.UserRepository(
                null, hibernateConfigurator.getSessionFactory())
            .createUser(
                io.unitycatalog.server.persist.model.CreateUser.builder()
                    .name("Owner")
                    .email("owner@example.org")
                    .build());
    var patch = JSON.createObjectNode();
    patch.putArray("owner_ids").add(user.getEmail());
    var updated = ok(request("PATCH", pagePath(page) + "?update_mask=owner_ids", patch.toString()));
    assertThat(updated.path("owner_ids").get(0).asText()).isEqualTo(user.getEmail());
    var create =
        JSON.createObjectNode().put("domain", "domains/finance").put("display_name", "Assigned");
    create.putArray("owner_ids").add(user.getEmail());
    assertThat(
            ok(request("POST", "/knowledge/pages", create.toString()))
                .path("owner_ids")
                .get(0)
                .asText())
        .isEqualTo(user.getEmail());
  }

  @Test
  public void link_scope_id_is_required_and_must_match_metastore() throws Exception {
    var page = createPage("Finance", null);
    var target = createPage("Target", null);
    String table = createOrdersTable();
    String path = linksPath(page, "SOURCE");
    String[][] assets = {
      {"ASSET_TYPE_EXTERNAL_URL", "https://example.org/x"},
      {"ASSET_TYPE_UC_TABLE", table},
      {"ASSET_TYPE_ACCOUNT_PAGE", id(target)}
    };
    for (String[] asset : assets) {
      var body = JSON.createObjectNode().put("asset_type", asset[0]).put("asset_id", asset[1]);
      error(request("POST", path, body.toString()), 400, "INVALID_ARGUMENT");
      body.put("asset_scope_id", scopeId());
      var created = ok(request("POST", path, body.toString()));
      assertThat(created.path("asset_scope_id").asText()).isEqualTo(scopeId());
      body.put("asset_scope_id", "wrong");
      error(request("POST", path, body.toString()), 400, "INVALID_ARGUMENT");
    }
    error(request("POST", path, linkBody("ASSET_TYPE_PAGE", id(target))), 400, "INVALID_ARGUMENT");
  }

  @Test
  public void external_url_requires_absolute_http_scheme() throws Exception {
    var page = createPage("Finance", null);
    String path = linksPath(page, "SOURCE");
    error(
        request("POST", path, linkBody("ASSET_TYPE_EXTERNAL_URL", "//example.org/doc")),
        400,
        "INVALID_ARGUMENT");
    var link =
        ok(request("POST", path, linkBody("ASSET_TYPE_EXTERNAL_URL", "HTTPS://example.org/doc")));
    assertThat(link.path("asset_id").asText()).isEqualTo("HTTPS://example.org/doc");
  }

  @Test
  public void malformed_table_reference_is_invalid_argument() throws Exception {
    var page = createPage("Finance", null);
    String path = linksPath(page, "RELATED_ASSETS");
    error(
        request("POST", path, linkBody("ASSET_TYPE_UC_TABLE", "not-a-table")),
        400,
        "INVALID_ARGUMENT");
    error(
        request(
            "POST", path, linkBody("ASSET_TYPE_UC_TABLE", java.util.UUID.randomUUID().toString())),
        404,
        "NOT_FOUND");
  }

  @Test
  public void table_link_by_id_returns_full_name() throws Exception {
    String tableId = createOrdersTable();
    var page = createPage("Finance", null);
    var link =
        ok(
            request(
                "POST",
                linksPath(page, "RELATED_ASSETS"),
                linkBody("ASSET_TYPE_UC_TABLE", tableId)));
    assertThat(link.path("asset_id").asText()).isEqualTo("kp.s.orders");
  }

  @Test
  public void link_to_dropped_table_is_404_and_deletable() throws Exception {
    String tableId = createOrdersTable();
    var page = createPage("Finance", null);
    String path = linksPath(page, "RELATED_ASSETS");
    var link = ok(request("POST", path, linkBody("ASSET_TYPE_UC_TABLE", tableId)));
    var target = createPage("Target", null);
    var liveLink = ok(request("POST", path, linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(target))));
    String name = link.path("name").asText();
    String linkId = name.substring(name.lastIndexOf('/') + 1);
    deleteOrdersTable();
    error(request("GET", path + "/" + linkId, null), 404, "NOT_FOUND");
    var visible = ok(request("GET", path, null)).path("asset_links");
    assertThat(visible.size()).isEqualTo(1);
    assertThat(visible.get(0).path("name")).isEqualTo(liveLink.path("name"));
    assertThat(request("DELETE", path + "/" + linkId, null).statusCode()).isEqualTo(200);
  }

  @Test
  public void delete_removes_links() throws Exception {
    var page = createPage("Finance", null);
    String path = linksPath(page, "SOURCE");
    var link =
        ok(request("POST", path, linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/x")));
    assertThat(pageRows("PageAssetLinkDAO", "pageId", page)).isEqualTo(1);
    assertThat(request("DELETE", pagePath(page), null).statusCode()).isEqualTo(200);
    assertThat(pageRows("PageAssetLinkDAO", "pageId", page)).isZero();
    String linkId =
        link.path("name").asText().substring(link.path("name").asText().lastIndexOf('/') + 1);
    error(request("GET", path + "/" + linkId, null), 404, "NOT_FOUND");
  }

  @Test
  public void page_size_zero_is_invalid_and_unset_defaults_to_fifty() throws Exception {
    for (String value : java.util.List.of("-1", "0", "101")) {
      error(request("GET", "/knowledge/pages?page_size=" + value, null), 400, "INVALID_ARGUMENT");
    }
    for (int n = 0; n < 51; n++) createPage("Draft " + n, "DRAFT");
    var omitted = ok(request("GET", "/knowledge/pages", null));
    assertThat(omitted.path("pages").size()).isEqualTo(50);
    assertThat(omitted.path("next_page_token").asText()).isNotEmpty();
    assertThat(ok(request("GET", "/knowledge/pages?page_size=1", null)).path("pages").size())
        .isEqualTo(1);
  }

  @Test
  public void link_list_page_size_zero_still_uses_the_default() throws Exception {
    var page = createPage("Finance", null);
    String path = linksPath(page, "SOURCE");
    var first =
        ok(request("POST", path, linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/a")));
    var second =
        ok(request("POST", path, linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/b")));
    // Two links, so a page_size of 0 read as 1 would show only one of them.
    var listed = ok(request("GET", path + "?page_size=0", null)).path("asset_links");
    assertThat(listed.size()).isEqualTo(2);
    assertThat(listed.get(0).path("name")).isEqualTo(first.path("name"));
    assertThat(listed.get(1).path("name")).isEqualTo(second.path("name"));
    error(request("GET", path + "?page_size=101", null), 400, "INVALID_ARGUMENT");
  }

  @Test
  public void malformed_domain_filter_matches_no_pages() throws Exception {
    var published = createPage("Quartz published", "PUBLISHED");
    createPage("Quartz draft", "DRAFT");
    String valid = "domain = \"domains/finance\" AND state = \"PUBLISHED\"";
    String validQuery = URLEncoder.encode(valid, StandardCharsets.UTF_8);
    var validPages =
        ok(request("GET", "/knowledge/pages?filter=" + validQuery, null)).path("pages");
    assertThat(validPages.size()).isEqualTo(1);
    assertThat(validPages.get(0).path("name")).isEqualTo(published.path("name"));
    for (String domain : List.of("finance", "domains/", "domains/Finance", "domains/a/b")) {
      String clause = "domain = \"" + domain + "\"";
      for (String state : List.of("", " AND state = \"PUBLISHED\"")) {
        String encoded = URLEncoder.encode(clause + state, StandardCharsets.UTF_8);
        var pages = ok(request("GET", "/knowledge/pages?filter=" + encoded, null)).path("pages");
        assertThat(pages.isEmpty()).as("domain=%s state=%s", domain, state).isTrue();
      }
    }
    String badSyntax = URLEncoder.encode("domain =", StandardCharsets.UTF_8);
    error(request("GET", "/knowledge/pages?filter=" + badSyntax, null), 400, "INVALID_ARGUMENT");
    String unsupported =
        URLEncoder.encode("source = \"sources/not-a-uuid\"", StandardCharsets.UTF_8);
    error(request("GET", "/knowledge/pages?filter=" + unsupported, null), 400, "INVALID_ARGUMENT");
  }

  @Test
  public void list_filter_domain_and_state() throws Exception {
    var draft = createPage("Draft", "DRAFT");
    createPage("Published", "PUBLISHED");
    String filter =
        URLEncoder.encode(
            "domain = \"domains/finance\" AND state = \"DRAFT\"", StandardCharsets.UTF_8);
    var pages = ok(request("GET", "/knowledge/pages?filter=" + filter, null)).path("pages");
    assertThat(pages.size()).isEqualTo(1);
    assertThat(pages.get(0).path("name")).isEqualTo(draft.path("name"));
    assertThat(pages.get(0).properties())
        .extracting(java.util.Map.Entry::getKey)
        .containsExactlyInAnyOrder(
            "name",
            "domain",
            "display_name",
            "synonyms",
            "page_type",
            "state",
            "owner_ids",
            "create_time",
            "update_time");
    assertThat(pages.get(0).path("page_type").asText()).isEqualTo("DEFAULT");
    var secondDraft = createPage("Second draft", "DRAFT");
    String path = "/knowledge/pages?page_size=1&filter=" + filter;
    var first = ok(request("GET", path, null));
    String token = first.path("next_page_token").asText();
    assertThat(token).isNotEmpty();
    var second = ok(request("GET", path + "&page_token=" + token, null));
    assertThat(
            java.util.List.of(
                first.path("pages").get(0).path("name").asText(),
                second.path("pages").get(0).path("name").asText()))
        .containsExactlyInAnyOrder(draft.path("name").asText(), secondDraft.path("name").asText());
    String otherFilter = URLEncoder.encode("state = \"PUBLISHED\"", StandardCharsets.UTF_8);
    error(
        request("GET", "/knowledge/pages?filter=" + otherFilter + "&page_token=" + token, null),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void duplicate_link_returns_existing() throws Exception {
    var page = createPage("Finance", null);
    String path = linksPath(page, "SOURCE");
    String body = linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/x");
    var first = ok(request("POST", path, body));
    var second = ok(request("POST", path, body));
    assertThat(second.path("name")).isEqualTo(first.path("name"));
  }

  @Test
  public void link_cap_200() throws Exception {
    var page = createPage("Finance", null);
    String path = linksPath(page, "SOURCE");
    String scope = scopeId();
    String firstLinkName = null;
    for (int n = 0; n < 200; n++) {
      String body =
          JSON.createObjectNode()
              .put("asset_type", "ASSET_TYPE_EXTERNAL_URL")
              .put("asset_scope_id", scope)
              .put("asset_id", "https://example.org/" + n)
              .toString();
      var link = ok(request("POST", path, body));
      if (n == 0) firstLinkName = link.path("name").asText();
    }
    var first = ok(request("GET", path + "?page_size=100", null));
    assertThat(first.path("asset_links").size()).isEqualTo(100);
    String token = first.path("next_page_token").asText();
    assertThat(token).isNotEmpty();
    var second = ok(request("GET", path + "?page_size=100&page_token=" + token, null));
    assertThat(second.path("asset_links").size()).isEqualTo(100);
    assertThat(second.has("next_page_token")).isFalse();
    error(
        request("POST", path, linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/201")),
        400,
        "FAILED_PRECONDITION");
    var duplicate =
        ok(request("POST", path, linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/0")));
    assertThat(duplicate.path("name").asText()).isEqualTo(firstLinkName);
    assertThat(
            request(
                    "POST",
                    linksPath(page, "RELATED_ASSETS"),
                    linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/201"))
                .statusCode())
        .isEqualTo(200);
  }

  @Test
  public void list_links_by_category() throws Exception {
    var page = createPage("Finance", null);
    var target = createPage("Target", null);
    String source = linksPath(page, "SOURCE");
    String related = linksPath(page, "RELATED%5FASSETS");
    ok(request("POST", source, linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/x")));
    var link = ok(request("POST", related, linkBody("ASSET_TYPE_ACCOUNT_PAGE", id(target))));
    assertThat(link.path("name").asText()).contains("/asset-link-categories/RELATED_ASSETS/");
    assertThat(ok(request("GET", source, null)).path("asset_links").size()).isEqualTo(1);
    var listed = ok(request("GET", related, null)).path("asset_links");
    assertThat(listed.size()).isEqualTo(1);
    assertThat(listed.get(0).path("name")).isEqualTo(link.path("name"));
    assertThat(request("DELETE", pagePath(target), null).statusCode()).isEqualTo(200);
    String name = link.path("name").asText();
    String linkId = name.substring(name.lastIndexOf('/') + 1);
    error(request("GET", related + "/" + linkId, null), 404, "NOT_FOUND");
    assertThat(ok(request("GET", related, null)).path("asset_links").isEmpty()).isTrue();
    assertThat(request("DELETE", related + "/" + linkId, null).statusCode()).isEqualTo(200);
  }

  @Test
  public void page_to_page_link_requires_existing_page() throws Exception {
    var page = createPage("Finance", null);
    error(
        request(
            "POST",
            linksPath(page, "RELATED_ASSETS"),
            linkBody("ASSET_TYPE_ACCOUNT_PAGE", UUID.randomUUID().toString())),
        404,
        "NOT_FOUND");
    error(
        request(
            "POST",
            linksPath(page, "RELATED_ASSETS"),
            linkBody("ASSET_TYPE_ACCOUNT_PAGE", "1-1-1-1-1")),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void force_delete_removes_pages() throws Exception {
    var page = createPage("Finance", "PUBLISHED");
    ok(
        request(
            "POST",
            linksPath(page, "SOURCE"),
            linkBody("ASSET_TYPE_EXTERNAL_URL", "https://example.org/x")));
    assertThat(pageRows("PageAssetLinkDAO", "pageId", page)).isEqualTo(1);
    assertThat(pageRows("KnowledgeTermDAO", "recordId", page)).isPositive();
    error(request("DELETE", "/domains/finance", null), 400, "FAILED_PRECONDITION");
    assertThat(request("DELETE", "/domains/finance?force=true", null).statusCode()).isEqualTo(200);
    error(request("GET", pagePath(page), null), 404, "NOT_FOUND");
    assertThat(pageRows("PageAssetLinkDAO", "pageId", page)).isZero();
    assertThat(pageRows("KnowledgeTermDAO", "recordId", page)).isZero();
  }

  @Test
  public void concurrent_publish_same_name_one_wins_409() throws Exception {
    var first = createPage("Finance", "DRAFT");
    var second = createPage("Finance", "DRAFT");
    var start = new CountDownLatch(1);
    var pool = Executors.newFixedThreadPool(2);
    try {
      var futures =
          new ArrayList<java.util.concurrent.Future<java.net.http.HttpResponse<String>>>();
      for (JsonNode page : List.of(first, second)) {
        futures.add(
            pool.submit(
                () -> {
                  start.await();
                  return request(
                      "PATCH", pagePath(page) + "?update_mask=state", "{\"state\":\"PUBLISHED\"}");
                }));
      }
      start.countDown();
      var responses =
          List.of(
              futures.get(0).get(60, TimeUnit.SECONDS), futures.get(1).get(60, TimeUnit.SECONDS));
      assertThat(responses.stream().map(r -> r.statusCode()).sorted().toList())
          .containsExactly(200, 409);
      error(
          responses.stream().filter(r -> r.statusCode() == 409).findFirst().orElseThrow(),
          409,
          "ALREADY_EXISTS");
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void request_id_accepts_uuid_v4() throws Exception {
    String path = "/knowledge/pages?request_id=550e8400-e29b-41d4-a716-446655440000";
    String body = "{\"domain\":\"domains/finance\",\"display_name\":\"Page\"}";
    var first = ok(request("POST", path, body));
    assertThat(ok(request("POST", path, body)).path("name")).isEqualTo(first.path("name"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "6f1a0c2e-ba1d-11ee-8c90-0242ac120002",
        "00000000-0000-0000-0000-000000000000",
        "not-a-uuid",
        "0195c27a-1b2a-7de1-a8c4-f0f4d8f2e1a0",
        "550e8400-e29b-41d4-0716-446655440000"
      })
  public void request_id_rejects_non_v4_or_wrong_variant(String requestId) throws Exception {
    error(
        request(
            "POST",
            "/knowledge/pages?request_id=" + requestId,
            "{\"domain\":\"domains/finance\",\"display_name\":\"Page\"}"),
        400,
        "INVALID_ARGUMENT");
  }

  @Test
  public void concurrent_same_request_id_returns_one_page() throws Exception {
    String path = "/knowledge/pages?request_id=" + UUID.randomUUID();
    String body = "{\"domain\":\"domains/finance\",\"display_name\":\"Finance\"}";
    var gate = new CountDownLatch(1);
    var pool = Executors.newFixedThreadPool(2);
    try {
      var first =
          pool.submit(
              () -> {
                gate.await();
                return request("POST", path, body);
              });
      var second =
          pool.submit(
              () -> {
                gate.await();
                return request("POST", path, body);
              });
      gate.countDown();
      var one = ok(first.get(60, TimeUnit.SECONDS));
      var two = ok(second.get(60, TimeUnit.SECONDS));
      assertThat(one.path("name")).isEqualTo(two.path("name"));
      assertThat(ok(request("GET", "/knowledge/pages", null)).path("pages").size()).isEqualTo(1);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void same_request_id_returns_same_page() throws Exception {
    String path = "/knowledge/pages?request_id=" + UUID.randomUUID();
    String body = "{\"domain\":\"domains/finance\",\"display_name\":\"Finance\"}";
    var first = ok(request("POST", path, body));
    var second = ok(request("POST", path, body));
    assertThat(second.path("name")).isEqualTo(first.path("name"));
  }
}
