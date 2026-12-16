package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import com.auth0.jwt.JWT;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.knowledge.KnowledgeSearchRepository;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.service.AuthDecorator;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;

/** Index drafts, then apply the page read rule at query time. */
class PageDraftIndexTest extends SdkAccessControlBaseCRUDTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String API = "/api/2.1/unity-catalog";
  private static final String OWNER = "draft-owner@localhost";
  private static final String OTHER = "draft-other@localhost";
  private static final String VIEWER = "draft-viewer@localhost";

  @Test
  @SneakyThrows
  void draft_postings_are_visible_only_under_the_page_read_rule() {
    createTestUser(OWNER, "Owner");
    createTestUser(OTHER, "Other");
    createTestUser(VIEWER, "Viewer");
    ok(
        request(
            adminConfig,
            "POST",
            "/domains?domain_id=index-domain",
            "{\"tag_key\":\"index-domain\"}"));
    UUID ownDraft = page("Own draft", "DRAFT", OWNER);
    UUID otherDraft = page("Other draft", "DRAFT", OTHER);
    UUID published = page("Published page", "PUBLISHED", null);
    List<UUID> all = List.of(ownDraft, otherDraft, published);

    try (var session = hibernateConfigurator.getSessionFactory().openSession()) {
      assertThat(
              session
                  .createSelectionQuery(
                      "select distinct recordId from KnowledgeTermDAO where recordType = 'PAGE'"
                          + " and term = :term and recordId in :ids",
                      UUID.class)
                  .setParameter("term", "quartz")
                  .setParameter("ids", all)
                  .getResultList())
          .containsExactlyInAnyOrderElementsOf(all);
    }
    Repositories repositories =
        new Repositories(
            hibernateConfigurator.getSessionFactory(), new ServerProperties(serverProperties));
    KnowledgeSearchRepository search = repositories.getKnowledgeSearchRepository();
    assertThat(searchAs(search, OWNER, false)).containsExactlyInAnyOrder(ownDraft, published);
    assertThat(searchAs(search, OTHER, false)).containsExactlyInAnyOrder(otherDraft, published);
    assertThat(searchAs(search, VIEWER, false)).containsExactly(published);
    assertThat(searchAs(search, OWNER, true)).containsExactlyInAnyOrderElementsOf(all);
  }

  private UUID page(String displayName, String state, String owner) throws Exception {
    ObjectNode body =
        JSON.createObjectNode()
            .put("domain", "domains/index-domain")
            .put("display_name", displayName)
            .put("state", state)
            .put("body", "quartz");
    if (owner != null) body.putArray("owner_ids").add(owner);
    String name =
        JSON.readTree(ok(request(adminConfig, "POST", "/knowledge/pages", body.toString())).body())
            .path("name")
            .asText();
    return UUID.fromString(name.substring("pages/".length()));
  }

  private List<UUID> searchAs(KnowledgeSearchRepository search, String principal, boolean admin) {
    ServiceRequestContext context =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/mcp/ontology"));
    context.setAttr(AuthDecorator.DECODED_JWT_ATTR, JWT.decode(createTestJwtToken(principal)));
    context.setAttr(IdentityUtils.METASTORE_ADMIN_ATTR, admin);
    try (var ignored = context.push()) {
      return search.matching(List.of("quartz"), Map.of("record_type", "PAGE"), 10);
    }
  }

  private static HttpResponse<String> request(
      ServerConfig config, String method, String path, String body) throws Exception {
    return TestUtils.sendRaw(config, method, API + path, Optional.ofNullable(body));
  }

  private static HttpResponse<String> ok(HttpResponse<String> response) {
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return response;
  }
}
