package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.sdk.access.SdkAccessControlBaseCRUDTest;
import io.unitycatalog.server.utils.TestUtils;
import java.net.http.HttpResponse;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class DomainGrantAuthorizationTest extends SdkAccessControlBaseCRUDTest {
  private static final String API = "/api/2.1/unity-catalog";
  private static final String MANAGER = "domain-manager@localhost";
  private static final String MEMBER = "domain-member@localhost";

  private HttpResponse<String> request(ServerConfig config, String method, String path, String body)
      throws Exception {
    return TestUtils.sendRaw(config, method, API + path, Optional.ofNullable(body));
  }

  private String grant(String principal, String privilege) {
    return "{\"changes\":[{\"principal\":\"" + principal + "\",\"add\":[\"" + privilege + "\"]}]}";
  }

  @Test
  void onlyAdminOrDomainManagerCanChangeGrantsAndDraftsStayHidden() throws Exception {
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
    String finance = "/permissions/domain/finance";
    assertThat(request(manager, "PATCH", finance, grant(MANAGER, "MANAGE")).statusCode())
        .isEqualTo(403);
    assertThat(request(adminConfig, "PATCH", finance, grant(MANAGER, "MANAGE")).statusCode())
        .isEqualTo(200);
    assertThat(request(manager, "PATCH", finance, grant(MEMBER, "MODIFY")).statusCode())
        .isEqualTo(200);
    assertThat(request(member, "PATCH", finance, grant(MEMBER, "MANAGE")).statusCode())
        .isEqualTo(403);
    HttpResponse<String> all = request(manager, "GET", finance, null);
    assertThat(all.statusCode()).as(all.body()).isEqualTo(200);
    assertThat(all.body()).contains(MANAGER, MEMBER, "MANAGE", "MODIFY");
    HttpResponse<String> own = request(member, "GET", finance, null);
    assertThat(own.statusCode()).as(own.body()).isEqualTo(200);
    assertThat(own.body()).contains(MEMBER, "MODIFY").doesNotContain(MANAGER);
    assertThat(request(member, "GET", finance + "?principal=" + MANAGER, null).statusCode())
        .isEqualTo(403);
    assertThat(request(member, "GET", "/permissions/domain/draft", null).statusCode())
        .isEqualTo(404);
    assertThat(
            request(member, "PATCH", "/permissions/domain/draft", grant(MEMBER, "MANAGE"))
                .statusCode())
        .isEqualTo(404);
    assertThat(request(adminConfig, "GET", "/permissions/domain/draft", null).statusCode())
        .isEqualTo(200);
  }
}
