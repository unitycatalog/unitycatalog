package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.model.SecurableType;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class DomainMutationAuthorizationTest extends SdkAccessControlBaseCRUDTest {
  private static final String API = "/api/2.1/unity-catalog";
  private static final String MANAGER = "domain-manager@localhost";
  private static final String MEMBER = "domain-member@localhost";

  private HttpResponse<String> request(ServerConfig config, String method, String path, String body)
      throws Exception {
    return TestUtils.sendRaw(config, method, API + path, Optional.ofNullable(body));
  }

  private static String grant(String principal, String privilege) {
    return "{\"changes\":[{\"principal\":\"" + principal + "\",\"add\":[\"" + privilege + "\"]}]}";
  }

  @Test
  void createRequiresMetastoreAdminOrCreateDomainGrant() throws Exception {
    createTestUser(MEMBER, "Member");
    ServerConfig member = createTestUserServerConfig(MEMBER);
    String path = "/domains?domain_id=finance";
    String body =
        "{\"tag_key\":\"free-form\",\"technical_owner_ids\":[1],\"business_owner_ids\":[2]}";
    assertThat(request(member, "POST", path, body).statusCode()).isEqualTo(403);
    grantPermissions(MEMBER, SecurableType.METASTORE, METASTORE_NAME, Privileges.CREATE_DOMAIN);
    assertThat(request(member, "POST", path, body).statusCode()).isEqualTo(200);
    assertThat(request(member, "GET", "/domains/finance", null).statusCode()).isEqualTo(200);
  }

  @Test
  void mutationsRequireManageAndKeepDraftsInvisible() throws Exception {
    createTestUser(MANAGER, "Manager");
    createTestUser(MEMBER, "Member");
    ServerConfig manager = createTestUserServerConfig(MANAGER);
    ServerConfig member = createTestUserServerConfig(MEMBER);
    assertThat(
            request(adminConfig, "POST", "/domains?domain_id=finance", "{\"tag_key\":\"finance\"}")
                .statusCode())
        .isEqualTo(200);
    assertThat(
            request(
                    adminConfig,
                    "POST",
                    "/domains?domain_id=draft",
                    "{\"tag_key\":\"draft\",\"draft\":true}")
                .statusCode())
        .isEqualTo(200);
    assertThat(
            request(adminConfig, "PATCH", "/permissions/domain/finance", grant(MANAGER, "MANAGE"))
                .statusCode())
        .isEqualTo(200);
    assertThat(
            request(adminConfig, "PATCH", "/permissions/domain/finance", grant(MEMBER, "MODIFY"))
                .statusCode())
        .isEqualTo(200);
    assertThat(
            request(adminConfig, "PATCH", "/permissions/domain/draft", grant(MANAGER, "MANAGE"))
                .statusCode())
        .isEqualTo(200);
    String patch = "/domains/finance?update_mask=subtitle";
    assertThat(request(member, "GET", "/domains/finance", null).statusCode()).isEqualTo(200);
    assertThat(request(member, "PATCH", patch, "{\"subtitle\":\"denied\"}").statusCode())
        .isEqualTo(403);
    assertThat(request(member, "DELETE", "/domains/finance", null).statusCode()).isEqualTo(403);
    assertThat(request(manager, "PATCH", patch, "{\"subtitle\":\"managed\"}").statusCode())
        .isEqualTo(200);
    assertThat(
            request(
                    manager,
                    "PATCH",
                    "/domains/draft?update_mask=subtitle",
                    "{\"subtitle\":\"hidden\"}")
                .statusCode())
        .isEqualTo(404);
    assertThat(request(manager, "DELETE", "/domains/draft", null).statusCode()).isEqualTo(404);
    assertThat(request(manager, "DELETE", "/domains/finance", null).statusCode()).isEqualTo(200);
  }
}
