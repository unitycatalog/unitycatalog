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
import com.linecorp.armeria.server.DecoratingHttpServiceFunction;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.JacksonRequestConverterFunction;
import com.linecorp.armeria.server.annotation.RequestConverterFunction;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.decorator.UnityAccessDecorator;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.service.UnityCatalogRestService;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ErrorResponseParser;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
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
  public void requestSpansLeaveCredentialPathsOut() throws IOException {
    ArmeriaServerBuilder builder =
        newBuilder(findAvailablePort())
            .selfAuthenticated(
                host ->
                    host.service("/share/activations/{code}", (ctx, req) -> HttpResponse.of(200)))
            .credentialPath("/share", "/share/activations");

    List<SpanData> spans =
        spansOf(
            builder,
            "/share/activations/SECRET",
            // Finds no route, so it may be a misspelled activation link.
            "/share/activation/SECRET",
            "/elsewhere/name");

    assertThat(spans)
        .extracting(span -> span.getAttributes().asMap().toString())
        .noneMatch(attributes -> attributes.contains("SECRET"));
    assertThat(spans).extracting(SpanData::getName).noneMatch(name -> name.contains("SECRET"));
    assertThat(spans)
        .extracting(span -> span.getAttributes().get(AttributeKey.stringKey("url.path")))
        .containsExactlyInAnyOrder(
            "/share/activations/<redacted>", "/share/<redacted>", "/elsewhere/name");
  }

  @Test
  public void requestThatFindsNoRouteIsNamedAfterItsMethodAndHasNoRoute() throws IOException {
    List<SpanData> spans = spansOf(newBuilder(findAvailablePort()), "/elsewhere/name");

    assertThat(spans).extracting(SpanData::getName).containsExactly("GET");
    assertThat(spans.get(0).getAttributes().get(AttributeKey.stringKey("http.route"))).isNull();
  }

  @Test
  public void googleCloudMetricsExporterLinksWithTracing() {
    var filter =
        com.google.cloud.opentelemetry.metric.MetricConfiguration
            .DEFAULT_RESOURCE_ATTRIBUTES_FILTER;
    assertThat(filter.test(AttributeKey.stringKey("service.name"))).isTrue();
    assertThat(filter.test(AttributeKey.stringKey("service.namespace"))).isTrue();
  }

  @Test
  public void requestSpanIsCurrentInAuthChecksAndHandlers() throws IOException {
    // The auth checks and the handler each run on the blocking pool, with an event loop hop
    // between.
    List<String> current = new CopyOnWriteArrayList<>();
    ArmeriaServerBuilder builder =
        newBuilder(findAvailablePort())
            .annotate("probe", new ProbeService(current))
            .withSecurityDecorators(
                (delegate, ctx, req) -> delegate.serve(ctx, req),
                (delegate, ctx, req) -> {
                  current.add(Span.current().getSpanContext().getSpanId());
                  return delegate.serve(ctx, req);
                });

    List<SpanData> spans = spansOf(builder, "/api/probe");

    assertThat(spans).hasSize(1);
    String requestSpan = spans.get(0).getSpanId();
    assertThat(current).containsExactly(requestSpan, requestSpan);
  }

  /** The spans a server built by {@code builder} records for one GET of each path. */
  private static List<SpanData> spansOf(ArmeriaServerBuilder builder, String... paths) {
    InMemorySpanExporter exporter = InMemorySpanExporter.create();
    try (OpenTelemetrySdk openTelemetry =
            OpenTelemetrySdk.builder()
                .setTracerProvider(
                    SdkTracerProvider.builder()
                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                        .build())
                .build();
        Server server = builder.withRequestTracing(openTelemetry).build()) {
      server.start().join();
      WebClient client = WebClient.of("http://127.0.0.1:" + server.activeLocalPort());
      for (String path : paths) {
        client.get(path).aggregate().join();
      }
      // Stopping waits for the requests to end, but a span ends just after its request does.
      server.stop().join();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (exporter.getFinishedSpanItems().size() < paths.length
          && System.nanoTime() < deadline) {
        Thread.onSpinWait();
      }
      return exporter.getFinishedSpanItems();
    }
  }

  private static int findAvailablePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  private record ProbeService(List<String> current) implements UnityCatalogRestService {
    @Get("")
    public HttpResponse probe() {
      current.add(Span.current().getSpanContext().getSpanId());
      return HttpResponse.of(200);
    }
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
