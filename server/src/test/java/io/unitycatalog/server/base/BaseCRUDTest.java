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

  /** Returns how many queries have read properties since the first call, which starts the count. */
  protected long getPropertyQueryCount() {
    var statistics = hibernateConfigurator.getSessionFactory().getStatistics();
    statistics.setStatisticsEnabled(true);
    return Arrays.stream(statistics.getQueries())
        .filter(query -> query.startsWith("FROM PropertyDAO"))
        .mapToLong(query -> statistics.getQueryStatistics(query).getExecutionCount())
        .sum();
  }
}
