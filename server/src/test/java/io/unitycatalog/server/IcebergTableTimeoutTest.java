package io.unitycatalog.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.client.WebClientRequestPreparation;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.util.BlockingTaskExecutor;
import com.linecorp.armeria.server.Server;
import io.unitycatalog.server.auth.AllowingAuthorizer;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.SchemaInfo;
import io.unitycatalog.server.model.StagingTableInfo;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.SchemaRepository;
import io.unitycatalog.server.persist.StagingTableRepository;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.TableRepository.IcebergTableState;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.service.IcebergRestCatalogService;
import io.unitycatalog.server.service.iceberg.MetadataService;
import io.unitycatalog.server.service.iceberg.TableConfigService;
import io.unitycatalog.server.utils.ServerProperties;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.stubbing.Answer;

/**
 * Loading, creating, committing and unregistering a table reads or writes its whole metadata file
 * and vends credentials, which can outlast the default request timeout. The work goes on after a
 * timeout, so the client must not be told that it failed.
 */
class IcebergTableTimeoutTest {
  private static final String TABLE_LOCATION = "s3://bucket/warehouse/orders";
  private static final String METADATA_LOCATION =
      TABLE_LOCATION + "/metadata/00000-6f0e6bd4-6f7c-4d5c-9b55-6a2b0f3c1d11.metadata.json";
  private static final String TABLES = "/api/iceberg/v1/catalogs/main/namespaces/sales/tables";
  // Stands in for the server's default request timeout, to keep the test short.
  private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(1);

  private final MetadataService metadataService = mock();
  private final TableConfigService tableConfigService = mock();
  private final TableRepository tableRepository = mock();
  private final TableMetadata metadata =
      TableMetadata.buildFrom(
              TableMetadata.newTableMetadata(
                  new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                  PartitionSpec.unpartitioned(),
                  TABLE_LOCATION,
                  Map.of()))
          .discardChanges()
          .withMetadataLocation(METADATA_LOCATION)
          .build();
  private final BlockingTaskExecutor blockingTaskExecutor =
      BlockingTaskExecutor.builder().numThreads(2).build();
  private Server server;

  @BeforeEach
  void startServer() throws Exception {
    IcebergTableState state =
        new IcebergTableState(
            UUID.randomUUID(), DataSourceFormat.ICEBERG, METADATA_LOCATION, TABLE_LOCATION);
    when(tableRepository.getIcebergTableState(any(), any(), any())).thenReturn(state);
    when(tableRepository.getNativeIcebergTableState(any(), any(), any())).thenReturn(state);
    when(tableRepository.getManagedIcebergTableState(any(), any(), any())).thenReturn(state);
    when(metadataService.readTableMetadata(any(), any())).thenReturn(metadata);

    ServerProperties serverProperties = new ServerProperties(new Properties());
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    ArmeriaServerBuilder builder =
        new ArmeriaServerBuilder(
            port, "/api/", "/control/", serverProperties, blockingTaskExecutor);
    builder.withSecurityDecorators(
        (delegate, ctx, req) -> delegate.serve(ctx, req),
        (delegate, ctx, req) -> {
          ctx.setRequestTimeout(DEFAULT_TIMEOUT);
          return delegate.serve(ctx, req);
        });
    builder.annotate(
        "iceberg",
        new IcebergRestCatalogService(
            new AllowingAuthorizer(),
            tableConfigService,
            metadataService,
            repositories(),
            serverProperties));
    server = builder.build();
    server.start().join();
  }

  @AfterEach
  void stopServer() {
    try {
      server.stop().join();
    } finally {
      blockingTaskExecutor.shutdown();
    }
  }

  @Test
  void loadOutlastsTheDefaultRequestTimeout() {
    when(metadataService.readTableMetadata(any(), any())).thenAnswer(slowly(metadata));

    assertAnswered(client().get(TABLES + "/orders"));
  }

  @Test
  void commitOutlastsTheDefaultRequestTimeout() {
    doAnswer(slowly(null)).when(metadataService).writeTableMetadata(any(), any(), any());

    assertAnswered(commit());
    verify(tableRepository).commitIcebergTable(any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  void storedCommitIsAnsweredWhenVendingIsSlow() {
    when(tableConfigService.getTableConfig(any(), any(), any())).thenAnswer(slowly(Map.of()));

    assertAnswered(commit());
    verify(tableRepository).commitIcebergTable(any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  void createOutlastsTheDefaultRequestTimeout() {
    doAnswer(slowly(null)).when(metadataService).writeTableMetadata(any(), any(), any());

    AggregatedHttpResponse response =
        send(
            client()
                .post(TABLES)
                .content(
                    MediaType.JSON,
                    """
                    {"name": "orders", "schema": {"type": "struct", "schema-id": 0, "fields": [
                      {"id": 1, "name": "id", "required": true, "type": "long"}]}}
                    """));

    assertThat(response.status()).as(response.contentUtf8()).isEqualTo(HttpStatus.OK);
    verify(tableRepository).createTableForIceberg(any(), any());
  }

  @Test
  void unregisterOutlastsTheDefaultRequestTimeout() {
    TableInfoDAO dropped = mock();
    when(dropped.getId()).thenReturn(UUID.randomUUID());
    when(dropped.getSchemaId()).thenReturn(UUID.randomUUID());
    when(tableRepository.unregisterManagedIcebergTable(any(), any(), any(), any(), any()))
        .thenAnswer(slowly(dropped));

    // The answer is the only place that names the metadata file, which registering again takes.
    AggregatedHttpResponse response = assertAnswered(client().post(TABLES + "/orders/unregister"));
    assertThat(response.contentUtf8()).contains(METADATA_LOCATION);
  }

  private WebClientRequestPreparation commit() {
    return client()
        .post(TABLES + "/orders")
        .content(
            MediaType.JSON,
            """
            {"requirements": [],
             "updates": [{"action": "set-properties", "updates": {"key": "value"}}]}
            """);
  }

  private WebClientRequestPreparation client() {
    return WebClient.of("http://127.0.0.1:" + server.activeLocalPort()).prepare();
  }

  private AggregatedHttpResponse assertAnswered(WebClientRequestPreparation request) {
    AggregatedHttpResponse response = send(request);
    assertThat(response.status()).as(response.contentUtf8()).isEqualTo(HttpStatus.OK);
    assertThat(response.contentUtf8()).contains(metadata.uuid());
    return response;
  }

  private static AggregatedHttpResponse send(WebClientRequestPreparation request) {
    return request.responseTimeout(Duration.ofSeconds(60)).execute().aggregate().join();
  }

  private static <T> Answer<T> slowly(T result) {
    return invocation -> {
      Thread.sleep(DEFAULT_TIMEOUT.multipliedBy(3).toMillis());
      return result;
    };
  }

  private Repositories repositories() {
    StagingTableRepository stagingTableRepository = mock();
    when(stagingTableRepository.createStagingTable(any(), any()))
        .thenReturn(
            new StagingTableInfo()
                .id(UUID.randomUUID().toString())
                .stagingLocation(TABLE_LOCATION));
    SchemaRepository schemaRepository = mock();
    when(schemaRepository.getSchemaIdOrThrow(any(), any())).thenReturn(UUID.randomUUID());
    when(schemaRepository.getSchema(any()))
        .thenReturn(new SchemaInfo().schemaId(UUID.randomUUID().toString()));
    when(tableRepository.createTableForIceberg(any(), any()))
        .thenReturn(
            new TableInfo()
                .tableId(UUID.randomUUID().toString())
                .catalogName("main")
                .schemaName("sales")
                .storageLocation(TABLE_LOCATION));
    Repositories repositories = mock();
    when(repositories.getTableRepository()).thenReturn(tableRepository);
    when(repositories.getSchemaRepository()).thenReturn(schemaRepository);
    when(repositories.getStagingTableRepository()).thenReturn(stagingTableRepository);
    when(repositories.getUserRepository()).thenReturn(mock(UserRepository.class));
    return repositories;
  }
}
