package io.unitycatalog.server.auth.decorator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpResponseWriter;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.ResponseHeaders;
import com.linecorp.armeria.common.stream.AbortedStreamException;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.HttpService;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.AnnotatedService;
import io.netty.channel.DefaultEventLoop;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeKey;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.Repositories;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class UnityAccessDecoratorTest {
  private DefaultEventLoop eventLoop;
  private UnityAccessDecorator decorator;

  static class Routes {
    @AuthorizeExpression("true")
    @ResponseAuthorizeFilter
    public void list() {}

    /** Authorizes on a body field, so authorization is deferred to the gate converter. */
    @AuthorizeExpression("true")
    public void create(@AuthorizeKey(key = "name") Map<String, String> body) {}

    @AuthorizeExpression("#name == 'allowed'")
    public void update(
        @AuthorizeKey(key = "name", extractor = NameExtractor.class) Map<String, String> body) {}
  }

  public static class NameExtractor implements AuthorizeValueExtractor {
    @Override
    public Object extract(Object body) {
      return ((Map<?, ?>) body).get("name");
    }
  }

  @BeforeEach
  void setUp() {
    eventLoop = new DefaultEventLoop();
    Repositories repositories = mock();
    when(repositories.getKeyMapper()).thenReturn(mock());
    when(repositories.getUserRepository()).thenReturn(mock());
    decorator = new UnityAccessDecorator(mock(), repositories, mock());
  }

  @AfterEach
  void shutDownEventLoop() throws Exception {
    if (eventLoop != null) {
      eventLoop.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }
  }

  @Test
  void reusesTheExtractorButAuthorizesEachBody() throws Exception {
    Method update = Routes.class.getMethod("update", Map.class);
    try (var extractors =
        mockConstruction(NameExtractor.class, withSettings().defaultAnswer(CALLS_REAL_METHODS))) {
      HttpResponse response = serve(update, authorizeBody("allowed"));
      assertThat(response.aggregate(eventLoop).get(10, TimeUnit.SECONDS).status())
          .isEqualTo(HttpStatus.OK);
      assertThatThrownBy(() -> serve(update, authorizeBody("denied")))
          .isInstanceOf(BaseException.class)
          .hasFieldOrPropertyWithValue("errorCode", ErrorCode.PERMISSION_DENIED);
      assertThat(extractors.constructed()).hasSize(1);
      NameExtractor extractor = extractors.constructed().get(0);
      verify(extractor).extract(Map.of("name", "allowed"));
      verify(extractor).extract(Map.of("name", "denied"));
    }

    // A different method on the same service has its own expression.
    HttpResponse created = serve(authorizeBody("denied"));
    assertThat(created.aggregate(eventLoop).get(10, TimeUnit.SECONDS).status())
        .isEqualTo(HttpStatus.OK);
  }

  private static HttpService authorizeBody(String name) {
    return (ctx, req) -> {
      ctx.attr(UnityAccessDecorator.PAYLOAD_AUTHORIZER)
          .authorize(Map.of("name", name), new ObjectMapper());
      return HttpResponse.of(HttpStatus.OK);
    };
  }

  @ParameterizedTest(name = "authorized={0}")
  @ValueSource(booleans = {true, false})
  void checksSuccessfulResponse(boolean authorized) throws Exception {
    ResponseHeaders headers = ResponseHeaders.of(HttpStatus.OK, "x-check", "kept");
    HttpResponseWriter writer = HttpResponse.streaming();
    writer.write(headers);
    writer.write(HttpData.ofUtf8("payload"));
    writer.close();
    // The body binds after serve returns, as in the server, so the decorator checks the response.
    CompletableFuture<Void> bound = new CompletableFuture<>();
    HttpResponse response =
        serve(
            (ctx, req) ->
                HttpResponse.of(
                    bound.thenApply(
                        unused -> {
                          if (authorized) {
                            // What AuthorizationGateConverter does with the bound body.
                            ctx.attr(UnityAccessDecorator.PAYLOAD_AUTHORIZER)
                                .authorize(Map.of("name", "x"), new ObjectMapper());
                          }
                          return writer;
                        })));
    bound.complete(null);
    CompletableFuture<AggregatedHttpResponse> aggregated = response.aggregate(eventLoop);

    if (authorized) {
      AggregatedHttpResponse result = aggregated.get(10, TimeUnit.SECONDS);
      assertThat(result.headers()).containsAll(headers);
      assertThat(result.contentUtf8()).isEqualTo("payload");
    } else {
      assertDeniedAndAborted(aggregated, writer);
    }
  }

  @Test
  void requiresFilteringOnEveryRequest() throws Exception {
    Method list = Routes.class.getMethod("list");
    HttpResponse filtered =
        serve(
            list,
            (ctx, req) -> {
              ctx.attr(UnityAccessDecorator.RESULT_FILTER_ATTR)
                  .filter(SecurableType.TABLE, List.of());
              return HttpResponse.of(HttpStatus.OK);
            });
    assertThat(filtered.aggregate(eventLoop).get(10, TimeUnit.SECONDS).status())
        .isEqualTo(HttpStatus.OK);

    HttpResponseWriter writer = HttpResponse.streaming();
    writer.write(ResponseHeaders.of(HttpStatus.OK));
    writer.write(HttpData.ofUtf8("payload"));
    writer.close();
    HttpResponse response =
        serve(
            list,
            (ctx, req) -> {
              assertThat(ctx.attr(UnityAccessDecorator.RESULT_FILTER_ATTR)).isNotNull();
              return writer;
            });
    assertDeniedAndAborted(response.aggregate(eventLoop), writer);
  }

  private static void assertDeniedAndAborted(
      CompletableFuture<AggregatedHttpResponse> aggregated, HttpResponseWriter writer) {
    assertThatThrownBy(() -> aggregated.get(10, TimeUnit.SECONDS))
        .hasRootCauseInstanceOf(BaseException.class)
        .rootCause()
        .hasFieldOrPropertyWithValue("errorCode", ErrorCode.PERMISSION_DENIED)
        .hasMessage(UnityAccessDecorator.ERR_AUTH_NOT_EXECUTED);
    // The body is aborted, not just left unread.
    assertThatThrownBy(() -> writer.whenComplete().get(10, TimeUnit.SECONDS))
        .isInstanceOf(ExecutionException.class)
        .hasCauseInstanceOf(AbortedStreamException.class);
  }

  /** Serves a request to {@link Routes#create} through the decorator, as the server does. */
  private HttpResponse serve(HttpService delegate) throws Exception {
    return serve(Routes.class.getMethod("create", Map.class), delegate);
  }

  private HttpResponse serve(Method method, HttpService delegate) throws Exception {
    AnnotatedService route = mock(AnnotatedService.class, CALLS_REAL_METHODS);
    doReturn(method).when(route).method();
    doReturn(Routes.class).when(route).serviceClass();
    ServiceRequestContext ctx =
        ServiceRequestContext.builder(HttpRequest.of(HttpMethod.POST, "/"))
            .service(route)
            .eventLoop(eventLoop)
            .build();
    try (SafeCloseable ignored = ctx.push()) {
      return decorator.serve(delegate, ctx, ctx.request());
    }
  }
}
