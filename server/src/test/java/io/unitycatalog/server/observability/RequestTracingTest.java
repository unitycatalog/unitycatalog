package io.unitycatalog.server.observability;

import static io.unitycatalog.server.utils.TestUtils.sendRawGet;
import static io.unitycatalog.server.utils.TestUtils.sendRawJsonPost;
import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.unitycatalog.server.UnityCatalogServer;
import io.unitycatalog.server.base.BaseServerTest;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The API port opens one OpenTelemetry server span per request, keyed by the route pattern rather
 * than the concrete path, so tracing backends can group requests per endpoint.
 */
public class RequestTracingTest extends BaseServerTest {

  private static final String API = "/api/2.1/unity-catalog";
  private static final AttributeKey<String> HTTP_ROUTE = AttributeKey.stringKey("http.route");
  private static final AttributeKey<String> HTTP_METHOD =
      AttributeKey.stringKey("http.request.method");
  private static final AttributeKey<Long> HTTP_STATUS =
      AttributeKey.longKey("http.response.status_code");

  private final InMemorySpanExporter spans = InMemorySpanExporter.create();
  private final OpenTelemetrySdk openTelemetry =
      OpenTelemetrySdk.builder()
          .setTracerProvider(
              SdkTracerProvider.builder()
                  .addSpanProcessor(SimpleSpanProcessor.create(spans))
                  .build())
          .build();

  /** False leaves the server with GlobalOpenTelemetry, as it runs in production. */
  private boolean injectOpenTelemetry = true;

  {
    observabilityEnabled = true;
  }

  @Override
  protected void customizeServerBuilder(UnityCatalogServer.Builder builder) {
    if (injectOpenTelemetry) {
      builder.openTelemetry(openTelemetry);
    }
  }

  @AfterEach
  void closeOpenTelemetry() {
    openTelemetry.close();
  }

  @Test
  public void apiRequestsGetOneServerSpanNamedAfterTheRoute() throws Exception {
    assertThat(
            sendRawJsonPost(
                    serverConfig, API + "/catalogs", "{\"name\": \"traced\"}", "application/json")
                .statusCode())
        .isEqualTo(200);
    assertThat(sendRawGet(serverConfig, API + "/catalogs/traced").statusCode()).isEqualTo(200);
    assertThat(sendRawGet(serverConfig, API + "/catalogs/missing").statusCode()).isEqualTo(404);

    SpanData create = awaitSpan(span -> "POST".equals(span.getAttributes().get(HTTP_METHOD)));
    assertThat(create.getKind()).isEqualTo(SpanKind.SERVER);
    assertThat(create.getAttributes().get(HTTP_ROUTE)).isEqualTo(API + "/catalogs");
    assertThat(create.getAttributes().get(HTTP_STATUS)).isEqualTo(200L);
    assertThat(create.getName()).isEqualTo("POST " + API + "/catalogs");

    List<SpanData> gets =
        awaitSpans(
            span -> (API + "/catalogs/{name}").equals(span.getAttributes().get(HTTP_ROUTE)), 2);
    // The concrete catalog names stay out of the route, so both requests share one endpoint.
    assertThat(gets)
        .extracting(span -> span.getAttributes().get(HTTP_STATUS))
        .containsExactlyInAnyOrder(200L, 404L);
    assertThat(gets).extracting(SpanData::getName).containsOnly("GET " + API + "/catalogs/{name}");
    assertThat(gets).extracting(SpanData::getKind).containsOnly(SpanKind.SERVER);

    assertThat(sendRawGet(serverConfig, API + "/tables/traced.none.none").statusCode())
        .isEqualTo(404);
    awaitSpan(span -> (API + "/tables/{full_name}").equals(span.getAttributes().get(HTTP_ROUTE)));

    // Every path parameter is converted, not only the first or a trailing one.
    assertThat(sendRawGet(serverConfig, API + "/models/a.b.c/versions/1").statusCode())
        .isEqualTo(404);
    awaitSpan(
        span ->
            (API + "/models/{full_name}/versions/{version}")
                .equals(span.getAttributes().get(HTTP_ROUTE)));
  }

  @Test
  public void observabilityEndpointsAreNotTraced() throws Exception {
    assertThat(sendRawGet(observabilityServerConfig, "/livez").statusCode()).isEqualTo(200);
    assertThat(sendRawGet(observabilityServerConfig, "/metrics").statusCode()).isEqualTo(200);
    // A traced API request after the probes: once its span is in, the probes would be too.
    assertThat(sendRawGet(serverConfig, API + "/catalogs").statusCode()).isEqualTo(200);
    awaitSpan(span -> (API + "/catalogs").equals(span.getAttributes().get(HTTP_ROUTE)));

    assertThat(spans.getFinishedSpanItems())
        .extracting(span -> span.getAttributes().get(HTTP_ROUTE))
        .containsOnly(API + "/catalogs");
  }

  @Test
  public void requestRejectedByAuthenticationGetsASpan() throws Exception {
    serverProperties.setProperty(Property.AUTHORIZATION_ENABLED.getKey(), "enable");
    restartServer();

    assertThat(sendRawGet(serverConfig, API + "/catalogs").statusCode()).isEqualTo(401);

    SpanData span = awaitSpan(any -> true);
    assertThat(span.getKind()).isEqualTo(SpanKind.SERVER);
    assertThat(span.getAttributes().get(HTTP_ROUTE)).isEqualTo(API + "/catalogs");
    assertThat(span.getAttributes().get(HTTP_STATUS)).isEqualTo(401L);
  }

  @Test
  public void withoutAnInjectedSdkTheGlobalOneRecordsSpans() throws Exception {
    injectOpenTelemetry = false;
    // Tracing must not depend on the observability port.
    observabilityEnabled = false;
    GlobalOpenTelemetry.resetForTest();
    try {
      GlobalOpenTelemetry.set(openTelemetry);
      restartServer();
      assertThat(sendRawGet(serverConfig, API + "/catalogs").statusCode()).isEqualTo(200);
      awaitSpan(span -> (API + "/catalogs").equals(span.getAttributes().get(HTTP_ROUTE)));
    } finally {
      GlobalOpenTelemetry.resetForTest();
    }
  }

  private SpanData awaitSpan(Predicate<SpanData> matching) throws InterruptedException {
    return awaitSpans(matching, 1).get(0);
  }

  /** Spans end when the request log completes, which can be just after the client has the reply. */
  private List<SpanData> awaitSpans(Predicate<SpanData> matching, int count)
      throws InterruptedException {
    Instant deadline = Instant.now().plus(Duration.ofSeconds(10));
    while (true) {
      List<SpanData> found = spans.getFinishedSpanItems().stream().filter(matching).toList();
      if (found.size() >= count || Instant.now().isAfter(deadline)) {
        assertThat(found)
            .as("finished spans: %s", spans.getFinishedSpanItems())
            .hasSizeGreaterThanOrEqualTo(count);
        return found;
      }
      Thread.sleep(20);
    }
  }
}
