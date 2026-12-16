package io.unitycatalog.server.service.knowledge;

import static io.unitycatalog.server.utils.TestUtils.assertApiException;
import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.client.ApiClient;
import io.unitycatalog.client.api.KnowledgeSourcesApi;
import io.unitycatalog.client.model.AssetLinkCategory;
import io.unitycatalog.client.model.ColumnInfo;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateTable;
import io.unitycatalog.client.model.DataSourceFormat;
import io.unitycatalog.client.model.KnowledgeSource;
import io.unitycatalog.client.model.MergeItem;
import io.unitycatalog.client.model.MergeKnowledgeSourceItemsRequest;
import io.unitycatalog.client.model.SnippetAssetLink;
import io.unitycatalog.client.model.SnippetAssetType;
import io.unitycatalog.client.model.SnippetContent;
import io.unitycatalog.client.model.TableType;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.SyncRunDAO;
import io.unitycatalog.server.sdk.catalog.SdkCatalogOperations;
import io.unitycatalog.server.sdk.schema.SdkSchemaOperations;
import io.unitycatalog.server.sdk.tables.SdkTableOperations;
import io.unitycatalog.server.utils.ServerProperties.Property;
import io.unitycatalog.server.utils.TestUtils;
import java.nio.file.Files;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import lombok.SneakyThrows;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests the fail-safe of a sync run finish with {@code server.knowledge.fail-safe-share} set to
 * 0.5, rather than its default of 0.75.
 */
public class SyncRunFailSafeShareTest extends BaseServerTest {
  private static final String ORDERS = "kp.s.orders";

  private KnowledgeSourcesApi sourcesApi;
  private UUID sourceId;

  @Override
  protected void setUpProperties() {
    super.setUpProperties();
    serverProperties.setProperty(Property.KNOWLEDGE_FAIL_SAFE_SHARE.getKey(), "0.5");
  }

  @BeforeEach
  @Override
  @SneakyThrows
  public void setUp() {
    super.setUp();
    ApiClient client = TestUtils.createApiClient(serverConfig);
    sourcesApi = new KnowledgeSourcesApi(client);
    new SdkCatalogOperations(client).createCatalog(new CreateCatalog().name("kp"));
    new SdkSchemaOperations(client).createSchema(new CreateSchema().catalogName("kp").name("s"));
    createOrders();
    KnowledgeSource source =
        sourcesApi.createKnowledgeSource(new KnowledgeSource().displayName("Finance wiki"), null);
    sourceId = UUID.fromString(source.getName().substring("sources/".length()));
  }

  /** With the share at 0.5, dropping 11 of 20 records is more than half, so finish refuses. */
  @Test
  @SneakyThrows
  public void fail_safe_boundaries() {
    sourcesApi.startSyncRun(sourceId.toString());
    sourcesApi.mergeKnowledgeSourceItems(sourceId.toString(), items("1", 20));
    sourcesApi.finishSyncRun(sourceId.toString(), "1", false);

    sourcesApi.startSyncRun(sourceId.toString());
    sourcesApi.mergeKnowledgeSourceItems(sourceId.toString(), items("2", 9));

    assertApiException(
        () -> sourcesApi.finishSyncRun(sourceId.toString(), "2", false),
        ErrorCode.FAILED_PRECONDITION,
        "Finishing would drop 11 of 20 records.");
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      SyncRunDAO run =
          session
              .createSelectionQuery(
                  "from SyncRunDAO where sourceId = :sourceId and runId = 2", SyncRunDAO.class)
              .setParameter("sourceId", sourceId)
              .getSingleResult();
      assertThat(run.getState()).isEqualTo("FAILED_SAFE");
    }
  }

  /** The first {@code count} items, each a METRIC_DEFINITION linking kp.s.orders. */
  private static MergeKnowledgeSourceItemsRequest items(String runId, int count) {
    List<MergeItem> items =
        IntStream.range(0, count)
            .mapToObj(
                n ->
                    new MergeItem()
                        .externalId("item-" + n)
                        .snippet(
                            new SnippetContent()
                                .displayName("Item " + n)
                                .assetLinks(
                                    List.of(
                                        new SnippetAssetLink()
                                            .category(AssetLinkCategory.RELATED_ASSETS)
                                            .assetType(SnippetAssetType.UC_TABLE)
                                            .assetId(ORDERS)))))
            .toList();
    return new MergeKnowledgeSourceItemsRequest().runId(runId).items(items);
  }

  @SneakyThrows
  private void createOrders() {
    ColumnInfo amount =
        new ColumnInfo()
            .name("amount")
            .typeText("DOUBLE")
            .typeJson("{\"name\":\"amount\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}}")
            .typeName(ColumnTypeName.DOUBLE)
            .position(0)
            .nullable(true);
    new SdkTableOperations(TestUtils.createApiClient(serverConfig))
        .createTable(
            new CreateTable()
                .name("orders")
                .catalogName("kp")
                .schemaName("s")
                .columns(List.of(amount))
                .tableType(TableType.EXTERNAL)
                .dataSourceFormat(DataSourceFormat.DELTA)
                .storageLocation(
                    Files.createTempDirectory(testDirectoryRoot, "orders").toString()));
  }
}
