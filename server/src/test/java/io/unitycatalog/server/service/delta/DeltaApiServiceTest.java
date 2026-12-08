package io.unitycatalog.server.service.delta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.annotation.JacksonResponseConverterFunction;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.model.CatalogInfo;
import io.unitycatalog.server.persist.CatalogRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.service.credential.StorageCredentialVendor;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.List;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.Test;

public class DeltaApiServiceTest {
  private static final String CATALOG = "c1";
  private static final String ROUTED_HEADER = "x-test-routed";

  @Test
  public void everyAdvertisedEndpointIsRouted() throws Exception {
    Repositories repositories = mock();
    CatalogRepository catalogs = mock();
    when(repositories.getCatalogRepository()).thenReturn(catalogs);
    when(repositories.getSchemaRepository()).thenReturn(mock());
    when(repositories.getTableRepository()).thenReturn(mock());
    when(repositories.getStagingTableRepository()).thenReturn(mock());
    when(catalogs.getCatalog(CATALOG)).thenReturn(new CatalogInfo().name(CATALOG));
    DeltaApiService service =
        new DeltaApiService(
            mock(UnityCatalogAuthorizer.class),
            repositories,
            mock(ServerProperties.class),
            mock(StorageCredentialVendor.class));

    Server server =
        Server.builder()
            .http(0)
            .annotatedService()
            .pathPrefix("/api/2.1/unity-catalog")
            .responseConverters(new JacksonResponseConverterFunction(DeltaApiMappers.MAPPER))
            .exceptionHandlers(service.exceptionHandler())
            .decorator(
                (delegate, ctx, req) -> {
                  ctx.addAdditionalResponseHeader(ROUTED_HEADER, "1");
                  return delegate.serve(ctx, req);
                })
            .build(service)
            .build();
    server.start().join();
    try {
      WebClient client =
          WebClient.of("http://127.0.0.1:" + server.activeLocalPort() + "/api/2.1/unity-catalog");
      AggregatedHttpResponse config =
          client
              .get("/delta/v1/config?catalog=" + CATALOG + "&protocol-versions=1.0")
              .aggregate()
              .join();
      JsonNode endpoints = DeltaApiMappers.MAPPER.readTree(config.contentUtf8()).get("endpoints");
      List<String> advertised =
          StreamSupport.stream(endpoints.spliterator(), false).map(JsonNode::asText).toList();
      assertThat(advertised).isNotEmpty();

      List<String> unrouted =
          advertised.stream().filter(endpoint -> !isRouted(client, endpoint)).toList();
      assertThat(unrouted).isEmpty();
    } finally {
      server.stop().join();
    }
  }

  private static boolean isRouted(WebClient client, String endpoint) {
    String[] methodAndPath = endpoint.split(" ", 2);
    String path =
        "/delta"
            + methodAndPath[1]
                .replace("{schema}", "s1")
                .replace("{table}", "t1")
                .replace("{table_id}", "00000000-0000-0000-0000-000000000000");
    HttpRequest request =
        HttpRequest.of(HttpMethod.valueOf(methodAndPath[0]), path, MediaType.JSON, "{}");
    return client.execute(request).aggregate().join().headers().contains(ROUTED_HEADER);
  }
}
