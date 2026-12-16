package io.unitycatalog.server.service.knowledge;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.model.ListPagesResponse;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.knowledge.PageRepository;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PageCuratorPrecomputeTest {
  @Test
  void evaluatesDomainGrantsBeforePageRepositoryCall() {
    var authorizer = mock(UnityCatalogAuthorizer.class);
    var repositories = mock(Repositories.class);
    var properties = mock(ServerProperties.class);
    var users = mock(UserRepository.class);
    var metastores = mock(MetastoreRepository.class);
    var pages = mock(PageRepository.class);
    var readFilter = mock(KnowledgeReadFilter.class);
    UUID principal = UUID.randomUUID();
    UUID first = UUID.randomUUID();
    UUID second = UUID.randomUUID();
    when(repositories.getUserRepository()).thenReturn(users);
    when(repositories.getMetastoreRepository()).thenReturn(metastores);
    when(repositories.getPageRepository()).thenReturn(pages);
    when(users.findPrincipalId()).thenReturn(principal);
    when(metastores.getMetastoreId()).thenReturn(UUID.randomUUID());
    when(properties.isAuthorizationEnabled()).thenReturn(true);
    when(pages.domainIdsForAuthorization()).thenReturn(List.of(first, second));
    when(authorizer.authorize(principal, SecurableType.DOMAIN, first, Privileges.MODIFY))
        .thenReturn(true);
    when(authorizer.authorize(principal, SecurableType.DOMAIN, second, Privileges.MANAGE))
        .thenReturn(true);
    when(pages.list(anyMap(), anyInt(), any(), same(readFilter)))
        .thenReturn(new ListPagesResponse());
    var service = new PageService(authorizer, repositories, properties, readFilter);
    var ctx = ServiceRequestContext.of(HttpRequest.of(HttpMethod.GET, "/knowledge/pages"));
    try (var ignored = ctx.push()) {
      service.listPages(Optional.empty(), Optional.empty(), Optional.empty());
    }
    var order = inOrder(pages, authorizer);
    order.verify(pages).domainIdsForAuthorization();
    order.verify(authorizer).authorize(principal, SecurableType.DOMAIN, first, Privileges.MODIFY);
    order.verify(authorizer).authorize(principal, SecurableType.DOMAIN, second, Privileges.MODIFY);
    order.verify(authorizer).authorize(principal, SecurableType.DOMAIN, second, Privileges.MANAGE);
    order.verify(pages).list(anyMap(), eq(50), any(), same(readFilter));
    // One lookup for metastore-admin status and one for the complete domain set, not one per
    // domain.
    verify(users, times(2)).findPrincipalId();
  }
}
