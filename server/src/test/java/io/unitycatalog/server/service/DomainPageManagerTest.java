package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class DomainPageManagerTest {
  private static class Service extends AuthorizedService {
    Service(
        UnityCatalogAuthorizer authorizer, Repositories repositories, ServerProperties properties) {
      super(authorizer, repositories, properties);
    }

    boolean check(UUID domain) {
      return canManageDomainPages(domain);
    }
  }

  @Test
  void pageManagerIncludesModifyManageAndMetastoreAdmin() {
    var authorizer = mock(UnityCatalogAuthorizer.class);
    var repositories = mock(Repositories.class);
    var properties = mock(ServerProperties.class);
    var users = mock(UserRepository.class);
    var metastores = mock(MetastoreRepository.class);
    UUID principal = UUID.randomUUID();
    UUID metastore = UUID.randomUUID();
    UUID domain = UUID.randomUUID();
    when(repositories.getUserRepository()).thenReturn(users);
    when(repositories.getMetastoreRepository()).thenReturn(metastores);
    when(users.findPrincipalId()).thenReturn(principal);
    when(metastores.getMetastoreId()).thenReturn(metastore);
    when(properties.isAuthorizationEnabled()).thenReturn(true);
    var service = new Service(authorizer, repositories, properties);
    assertThat(service.check(domain)).isFalse();
    when(authorizer.authorize(principal, SecurableType.DOMAIN, domain, Privileges.MODIFY))
        .thenReturn(true);
    assertThat(service.check(domain)).isTrue();
    when(authorizer.authorize(principal, SecurableType.DOMAIN, domain, Privileges.MODIFY))
        .thenReturn(false);
    when(authorizer.authorize(principal, SecurableType.DOMAIN, domain, Privileges.MANAGE))
        .thenReturn(true);
    assertThat(service.check(domain)).isTrue();
    when(authorizer.authorize(principal, SecurableType.DOMAIN, domain, Privileges.MANAGE))
        .thenReturn(false);
    when(authorizer.authorize(principal, SecurableType.METASTORE, metastore, Privileges.OWNER))
        .thenReturn(true);
    assertThat(service.check(domain)).isTrue();
    when(properties.isAuthorizationEnabled()).thenReturn(false);
    assertThat(service.check(domain)).isTrue();
  }
}
