package io.unitycatalog.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.util.BlockingTaskExecutor;
import com.linecorp.armeria.server.Server;
import io.unitycatalog.server.auth.AllowingAuthorizer;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.SchemaRepository;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.RegistrationStorage;
import io.unitycatalog.server.service.IcebergRestCatalogService;
import io.unitycatalog.server.service.iceberg.MetadataService;
import io.unitycatalog.server.service.iceberg.TableConfigService;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

/** Registration reads every retained manifest, so it outlasts the default request timeout. */
class IcebergRegistrationTimeoutTest {
  private static final String TABLE_LOCATION = "s3://bucket/warehouse/orders";
  // Stands in for the server's default request timeout, to keep the test short.
  private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(1);

  @Test
  void registrationOutlastsTheDefaultRequestTimeout() throws Exception {
    MetadataService metadataService = mock();
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            TABLE_LOCATION,
            Map.of());
    when(metadataService.readRegistrationMetadata(any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Thread.sleep(DEFAULT_TIMEOUT.multipliedBy(3).toMillis());
              return metadata;
            });

    ServerProperties serverProperties = new ServerProperties(new Properties());
    BlockingTaskExecutor blockingTaskExecutor =
        BlockingTaskExecutor.builder().numThreads(2).build();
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
            mock(TableConfigService.class),
            metadataService,
            repositories(),
            serverProperties));

    Server server = builder.build();
    server.start().join();
    try {
      AggregatedHttpResponse response =
          WebClient.of("http://127.0.0.1:" + port)
              .prepare()
              .post("/api/iceberg/v1/catalogs/main/namespaces/sales/register")
              .content(
                  MediaType.JSON,
                  "{\"name\": \"orders\", \"metadata-location\": \"%s/metadata/v1.metadata.json\"}"
                      .formatted(TABLE_LOCATION))
              .responseTimeout(Duration.ofSeconds(60))
              .execute()
              .aggregate()
              .join();

      assertThat(response.status()).as(response.contentUtf8()).isEqualTo(HttpStatus.OK);
      assertThat(response.contentUtf8()).contains(metadata.uuid());
    } finally {
      try {
        server.stop().join();
      } finally {
        blockingTaskExecutor.shutdown();
      }
    }
  }

  private static Repositories repositories() {
    TableRepository tableRepository = mock();
    when(tableRepository.getTable(any()))
        .thenThrow(new BaseException(ErrorCode.TABLE_NOT_FOUND, "Table not found"));
    when(tableRepository.getIcebergRegistrationStorage(any(), any(), any()))
        .thenReturn(
            new RegistrationStorage(
                NormalizedURL.from("s3://bucket/warehouse"),
                UUID.randomUUID(),
                UUID.randomUUID(),
                Optional.empty(),
                Optional.empty()));
    when(tableRepository.registerTableForIceberg(any(), any(), any()))
        .thenReturn(new TableInfo().tableId(UUID.randomUUID().toString()));
    Repositories repositories = mock();
    when(repositories.getTableRepository()).thenReturn(tableRepository);
    when(repositories.getSchemaRepository()).thenReturn(mock(SchemaRepository.class));
    return repositories;
  }
}
