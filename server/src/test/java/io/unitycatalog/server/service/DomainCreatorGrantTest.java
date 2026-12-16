package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.hibernate.Session;
import org.junit.jupiter.api.Test;

/**
 * The principal who creates a domain gets MANAGE on it, through the grant store that {@code
 * /permissions/domain/{id}} reads, and deleting a domain removes every grant on it.
 */
class DomainCreatorGrantTest extends SdkAccessControlBaseCRUDTest {
  private static final String API = "/api/2.1/unity-catalog";
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String CREATOR = "domain-creator@localhost";
  private static final String OTHER = "domain-other@localhost";
  private static final String PUBLISHED_PAGE =
      "{\"domain\":\"domains/finance\",\"display_name\":\"%s\",\"state\":\"PUBLISHED\"}";

  private HttpResponse<String> request(ServerConfig config, String method, String path, String body)
      throws Exception {
    return TestUtils.sendRaw(config, method, API + path, Optional.ofNullable(body));
  }

  private static String grant(String principal, String privilege) {
    return "{\"changes\":[{\"principal\":\"" + principal + "\",\"add\":[\"" + privilege + "\"]}]}";
  }

  /** The principals the grant API lists on a domain, with their privileges. */
  private static List<String> assignments(HttpResponse<String> response) throws Exception {
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    List<String> result = new ArrayList<>();
    for (JsonNode assignment : MAPPER.readTree(response.body()).path("privilege_assignments")) {
      for (JsonNode privilege : assignment.path("privileges")) {
        result.add(assignment.path("principal").asText() + ":" + privilege.asText());
      }
    }
    return result;
  }

  private UUID domainUuid(String domainId) {
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      return session
          .createSelectionQuery("select id from DomainDAO where domainId = :id", UUID.class)
          .setParameter("id", domainId)
          .getSingleResult();
    }
  }

  @Test
  void creatorWithCreateDomainCanManageTheDomainTheyCreate() throws Exception {
    createTestUser(CREATOR, "Creator");
    createTestUser(OTHER, "Other");
    ServerConfig creator = createTestUserServerConfig(CREATOR);
    ServerConfig other = createTestUserServerConfig(OTHER);
    grantPermissions(CREATOR, SecurableType.METASTORE, METASTORE_NAME, Privileges.CREATE_DOMAIN);

    HttpResponse<String> created =
        request(creator, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}");
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    assertThat(assignments(request(adminConfig, "GET", "/permissions/domain/finance", null)))
        .containsExactly(CREATOR + ":MANAGE");
    assertThat(assignments(request(creator, "GET", "/permissions/domain/finance", null)))
        .containsExactly(CREATOR + ":MANAGE");

    assertThat(request(creator, "GET", "/domains/finance", null).statusCode()).isEqualTo(200);
    HttpResponse<String> patched =
        request(
            creator, "PATCH", "/domains/finance?update_mask=subtitle", "{\"subtitle\":\"mine\"}");
    assertThat(patched.statusCode()).as(patched.body()).isEqualTo(200);
    assertThat(MAPPER.readTree(patched.body()).path("subtitle").asText()).isEqualTo("mine");
    HttpResponse<String> page =
        request(creator, "POST", "/knowledge/pages", PUBLISHED_PAGE.formatted("Revenue"));
    assertThat(page.statusCode()).as(page.body()).isEqualTo(200);
    assertThat(MAPPER.readTree(page.body()).path("state").asText()).isEqualTo("PUBLISHED");

    // An unrelated user still gets no access.
    assertThat(request(other, "GET", "/domains/finance", null).statusCode()).isEqualTo(200);
    assertThat(
            request(other, "PATCH", "/domains/finance?update_mask=subtitle", "{\"subtitle\":\"x\"}")
                .statusCode())
        .isEqualTo(403);
    assertThat(
            request(other, "POST", "/knowledge/pages", PUBLISHED_PAGE.formatted("Other"))
                .statusCode())
        .isEqualTo(403);
    assertThat(
            request(other, "PATCH", "/permissions/domain/finance", grant(OTHER, "MANAGE"))
                .statusCode())
        .isEqualTo(403);
    assertThat(assignments(request(other, "GET", "/permissions/domain/finance", null))).isEmpty();
    assertThat(
            request(other, "GET", "/permissions/domain/finance?principal=" + CREATOR, null)
                .statusCode())
        .isEqualTo(403);
    assertThat(request(other, "DELETE", "/domains/finance?force=true", null).statusCode())
        .isEqualTo(403);

    // The domain holds a page, so the creator deletes it with force.
    assertThat(request(creator, "DELETE", "/domains/finance", null).statusCode()).isEqualTo(400);
    HttpResponse<String> deleted = request(creator, "DELETE", "/domains/finance?force=true", null);
    assertThat(deleted.statusCode()).as(deleted.body()).isEqualTo(200);
    assertThat(request(creator, "GET", "/domains/finance", null).statusCode()).isEqualTo(404);
  }

  @Test
  void creatorOfADraftDomainGetsManageButTheDraftStaysAdminOnly() throws Exception {
    // A draft domain stays visible to metastore admins only, even to its creator.
    createTestUser(CREATOR, "Creator");
    ServerConfig creator = createTestUserServerConfig(CREATOR);
    grantPermissions(CREATOR, SecurableType.METASTORE, METASTORE_NAME, Privileges.CREATE_DOMAIN);
    HttpResponse<String> created =
        request(
            creator, "POST", "/domains?domain_id=draft", "{\"tag_key\":\"draft\",\"draft\":true}");
    assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
    assertThat(assignments(request(adminConfig, "GET", "/permissions/domain/draft", null)))
        .containsExactly(CREATOR + ":MANAGE");
    assertThat(request(creator, "GET", "/domains/draft", null).statusCode()).isEqualTo(404);
    assertThat(
            request(adminConfig, "PATCH", "/domains/draft?update_mask=draft", "{\"draft\":false}")
                .statusCode())
        .isEqualTo(200);
    assertThat(request(creator, "GET", "/domains/draft", null).statusCode()).isEqualTo(200);
    assertThat(
            request(creator, "PATCH", "/domains/draft?update_mask=subtitle", "{\"subtitle\":\"s\"}")
                .statusCode())
        .isEqualTo(200);
  }

  @Test
  void deletingADomainRemovesEveryGrantOnIt() throws Exception {
    createTestUser(CREATOR, "Creator");
    createTestUser(OTHER, "Other");
    ServerConfig creator = createTestUserServerConfig(CREATOR);
    grantPermissions(CREATOR, SecurableType.METASTORE, METASTORE_NAME, Privileges.CREATE_DOMAIN);
    for (boolean force : List.of(false, true)) {
      assertThat(
              request(creator, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}")
                  .statusCode())
          .isEqualTo(200);
      UUID domain = domainUuid("finance");
      assertThat(
              request(adminConfig, "PATCH", "/permissions/domain/finance", grant(OTHER, "MODIFY"))
                  .statusCode())
          .isEqualTo(200);
      assertThat(assignments(request(adminConfig, "GET", "/permissions/domain/finance", null)))
          .containsExactlyInAnyOrder(CREATOR + ":MANAGE", OTHER + ":MODIFY");
      assertThat(countCasbinRulesReferencing(domain.toString())).isEqualTo(2);
      if (force) {
        assertThat(
                request(creator, "POST", "/knowledge/pages", PUBLISHED_PAGE.formatted("Revenue"))
                    .statusCode())
            .isEqualTo(200);
      }
      HttpResponse<String> deleted =
          request(creator, "DELETE", "/domains/finance" + (force ? "?force=true" : ""), null);
      assertThat(deleted.statusCode()).as(deleted.body()).isEqualTo(200);
      assertThat(countCasbinRulesReferencing(domain.toString())).as("force=%s", force).isZero();

      // A domain recreated with the same id starts with only its new creator's grant.
      assertThat(
              request(creator, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}")
                  .statusCode())
          .isEqualTo(200);
      assertThat(assignments(request(adminConfig, "GET", "/permissions/domain/finance", null)))
          .containsExactly(CREATOR + ":MANAGE");
      assertThat(request(creator, "DELETE", "/domains/finance", null).statusCode()).isEqualTo(200);
    }
  }
}
