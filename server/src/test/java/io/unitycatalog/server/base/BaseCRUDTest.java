package io.unitycatalog.server.base;

import io.unitycatalog.server.base.catalog.CatalogOperations;
import java.util.Arrays;
import org.junit.jupiter.api.BeforeEach;

public abstract class BaseCRUDTest extends BaseServerTest {

  protected CatalogOperations catalogOperations;

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    catalogOperations = createCatalogOperations(serverConfig);
  }

  protected abstract CatalogOperations createCatalogOperations(ServerConfig serverConfig);

  protected long getPropertyQueryCount() {
    var statistics = hibernateConfigurator.getSessionFactory().getStatistics();
    return Arrays.stream(statistics.getQueries())
        .filter(query -> query.contains("PropertyDAO"))
        .mapToLong(query -> statistics.getQueryStatistics(query).getExecutionCount())
        .sum();
  }
}
