package io.unitycatalog.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidDefinitionException;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpRequest;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.RequestHeaders;
import com.linecorp.armeria.common.util.BlockingTaskExecutor;
import com.linecorp.armeria.internal.common.DefaultRequestTarget;
import com.linecorp.armeria.server.DecoratingHttpServiceFunction;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.JacksonRequestConverterFunction;
import com.linecorp.armeria.server.annotation.RequestConverterFunction;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.decorator.UnityAccessDecorator;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.service.UnityCatalogRestService;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.net.ServerSocket;
import java.util.Properties;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ErrorResponseParser;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

public class ArmeriaServerBuilderTest {

  private static BlockingTaskExecutor blockingTaskExecutor;

  @BeforeAll
  public static void createBlockingTaskExecutor() {
    blockingTaskExecutor = BlockingTaskExecutor.builder().numThreads(1).build();
  }

  @AfterAll
  public static void shutdownBlockingTaskExecutor() {
    blockingTaskExecutor.shutdown();
  }

  private static ArmeriaServerBuilder newBuilder(int port) {
    return new ArmeriaServerBuilder(
        port, "/api/", "/control/", new ServerProperties(new Properties()), blockingTaskExecutor);
  }

  @Test
  public void apiAndObservabilityPortsBindAllInterfaces() {
    // Clients connect to the API port directly, and kubelet/Prometheus reach the observability port
    // at the pod IP (guarded by network policy), so neither is limited to loopback.
    try (Server server = newBuilder(8080).observabilityPort(8090).build()) {
      for (int boundPort : new int[] {8080, 8090}) {
        assertThat(server.config().ports())
            .as("port %d", boundPort)
            .filteredOn(port -> port.localAddress().getPort() == boundPort)
            .isNotEmpty()
            .allSatisfy(
                port -> assertThat(port.localAddress().getAddress().isAnyLocalAddress()).isTrue());
      }
    }
  }

  @Test
  public void rejectsObservabilityPortEqualToApiPort() {
    // The two ports must be distinct: sharing one would collapse the API and the observability
    // endpoints onto a single listener, defeating the isolation. Fails fast at construction.
    assertThatThrownBy(() -> newBuilder(8080).observabilityPort(8080))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Observability port");
  }

  @Test
  public void defaultConfigurationBindsOnlyTheApiPort() {
    try (Server server = newBuilder(8080).build()) {
      assertThat(server.config().ports())
          .isNotEmpty()
          .allSatisfy(port -> assertThat(port.localAddress().getPort()).isEqualTo(8080));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 9464, 65535})
  public void bindsExplicitObservabilityPort(int observabilityPort) {
    try (Server server = newBuilder(9001).observabilityPort(observabilityPort).build()) {
      assertThat(server.config().ports())
          .extracting(port -> port.localAddress().getPort())
          .contains(9001, observabilityPort);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1, 65536, Integer.MAX_VALUE})
  public void rejectsOutOfRangeObservabilityPort(int configuredPort) {
    assertThatThrownBy(() -> newBuilder(9001).observabilityPort(configuredPort))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("between 1 and 65535");
  }

  // Armeria reads its allowSemicolonInPathComponent flag once per JVM, and only this internal
  // factory takes it as an argument.
  @ParameterizedTest
  @CsvSource({
    "/api/tables/a;b, false, true",
    "/api/tables/a;, false, true",
    "/api/a;b/tables, false, true",
    "/api/tables/a%3Bb, false, false",
    "/api/tables/a?x=b;c, false, false",
    "/api/tables/a;b, true, false",
    "/api/tables/a%3Bb, true, false",
    "/api/tables/a?x=b;c, true, false"
  })
  public void detectsAPathTruncatedAtASemicolon(
      String path, boolean allowSemicolon, boolean isTruncated) {
    assertThat(
            ArmeriaServerBuilder.isTruncated(
                DefaultRequestTarget.forServer(path, allowSemicolon, false)))
        .isEqualTo(isTruncated);
  }

  @Test
  public void malformedBodyConverterMapsServerDefinitionErrorToInternal() {
    RequestConverterFunction converter =
        new ArmeriaServerBuilder.MalformedBodyRejectingConverter(
            new JacksonRequestConverterFunction(new ObjectMapper()));
    RequestHeaders headers =
        RequestHeaders.builder(HttpMethod.POST, "/api/test").contentType(MediaType.JSON).build();
    AggregatedHttpRequest request = AggregatedHttpRequest.of(headers, HttpData.ofUtf8("{}"));
    ServiceRequestContext ctx = ServiceRequestContext.of(HttpRequest.of(headers));

    assertThatThrownBy(() -> converter.convertRequest(ctx, request, AbstractDto.class, null))
        .isInstanceOf(BaseException.class)
        .satisfies(
            failure -> {
              BaseException ex = (BaseException) failure;
              assertThat(ex.getErrorCode()).isEqualTo(ErrorCode.INTERNAL);
              assertThat(ex.getErrorMessage()).isEqualTo("Internal server error");
              assertThat(ex.getCause()).isInstanceOf(InvalidDefinitionException.class);
            });
  }

  @Test
  public void unroutedRequestsKeepTheirStatusWithAuthorizationEnabled() throws Exception {
    // With authorization enabled, the access decorator sits on every API path, including paths and
    // methods no service handles. Those must still be answered 404 or 405, under the Iceberg API as
    // an Iceberg error document, while routed requests stay authorized.
    Properties properties = new Properties();
    properties.setProperty(Property.AUTHORIZATION_ENABLED.getKey(), "enable");
    ServerProperties serverProperties = new ServerProperties(properties);
    Repositories repositories = mock();
    when(repositories.getKeyMapper()).thenReturn(mock());
    when(repositories.getUserRepository()).thenReturn(mock());
    DecoratingHttpServiceFunction authenticated = (delegate, ctx, req) -> delegate.serve(ctx, req);
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    ArmeriaServerBuilder builder =
        new ArmeriaServerBuilder(
            port, "/api/", "/control/", serverProperties, blockingTaskExecutor);
    builder.withSecurityDecorators(
        new UnityAccessDecorator(mock(), repositories, serverProperties), authenticated);
    builder.annotate("probe", new AuthorizedProbe());

    Server server = builder.build();
    server.start().join();
    try {
      WebClient client = WebClient.of("http://127.0.0.1:" + server.activeLocalPort());
      assertThat(client.get("/api/probe/allowed").aggregate().join().status())
          .isEqualTo(HttpStatus.OK);
      assertThat(client.get("/api/probe/denied").aggregate().join().status())
          .isEqualTo(HttpStatus.FORBIDDEN);

      assertThat(client.get("/api/probe/missing").aggregate().join().status())
          .isEqualTo(HttpStatus.NOT_FOUND);
      assertThat(client.get("/api/no-such-service").aggregate().join().status())
          .isEqualTo(HttpStatus.NOT_FOUND);
      assertThat(client.delete("/api/probe/allowed").aggregate().join().status())
          .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);

      AggregatedHttpResponse iceberg =
          client.get("/api/iceberg/v1/catalogs/c/namespaces/s/views").aggregate().join();
      assertThat(iceberg.status()).isEqualTo(HttpStatus.NOT_FOUND);
      ErrorResponse error = ErrorResponseParser.fromJson(iceberg.contentUtf8());
      assertThat(error.type()).isEqualTo("NotFoundException");
      assertThat(error.code()).isEqualTo(404);
    } finally {
      server.stop().join();
    }
  }

  private static final class AuthorizedProbe implements UnityCatalogRestService {

    @Get("/allowed")
    @AuthorizeExpression("true")
    public HttpResponse allowed() {
      return HttpResponse.of(HttpStatus.OK);
    }

    @Get("/denied")
    @AuthorizeExpression("false")
    public HttpResponse denied() {
      return HttpResponse.of(HttpStatus.OK);
    }
  }

  private interface AbstractDto {}
}
