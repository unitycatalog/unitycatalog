package io.unitycatalog.server.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import io.unitycatalog.server.auth.AllowingAuthorizer;
import io.unitycatalog.server.auth.decorator.KnowledgeReadFilter;
import io.unitycatalog.server.model.Page;
import io.unitycatalog.server.model.PageState;
import io.unitycatalog.server.model.PageType;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.utils.ServerProperties;
import org.junit.jupiter.api.Test;

class ServerKnowledgeAccessTest {
  @Test
  void nullSourceAndDomainAreSafe() {
    Repositories repositories = mock(Repositories.class);
    ServerProperties properties = mock(ServerProperties.class);
    var access =
        new ServerKnowledgeAccess(
            new AllowingAuthorizer(), repositories, mock(KnowledgeReadFilter.class), properties);
    assertThat(access.sourceDisplayName(null)).isNull();
    verify(repositories, never()).getSessionFactory();
    Page page =
        new Page()
            .name("pages/test")
            .displayName("Title")
            .state(PageState.DRAFT)
            .pageType(PageType.DEFAULT);
    assertThat(ServerKnowledgeAccess.pageResult(page).domains()).isEmpty();
  }
}
