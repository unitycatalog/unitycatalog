package io.unitycatalog.server.auth.decorator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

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
import io.unitycatalog.server.persist.Repositories;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class UnityAccessDecoratorTest {
  private DefaultEventLoop eventLoop;

  static class Routes {
    @AuthorizeExpression("true")
    @ResponseAuthorizeFilter
    public void list() {}

    /** Authorizes on a body field, so authorization is deferred to the gate converter. */
    @AuthorizeExpression("true")
    public void create(@AuthorizeKey(key = "name") Map<String, String> body) {}
  }

  @AfterEach
  void shutDownEventLoop() throws Exception {
    if (eventLoop != null) {
      eventLoop.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }
  }

  @ParameterizedTest(name = "authorized={0}")
  @ValueSource(booleans = {true, false})
  void checksSuccessfulResponse(boolean authorized) throws Exception {
    eventLoop = new DefaultEventLoop();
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
  void deniesSuccessfulResponseWhenFilterIsSkipped() throws Exception {
    eventLoop = new DefaultEventLoop();
    HttpResponseWriter writer = HttpResponse.streaming();
    writer.write(ResponseHeaders.of(HttpStatus.OK));
    writer.write(HttpData.ofUtf8("payload"));
    writer.close();
    HttpResponse response =
        serve(
            Routes.class.getMethod("list"),
            (ctx, req) -> {
              assertThat(ctx.attr(UnityAccessDecorator.RESULT_FILTER_ATTR)).isNotNull();
              return writer;
            });
    assertDeniedAndAborted(response.aggregate(eventLoop), writer);
  }

  @Test
  void rejectsRoutedServiceWithoutAnnotatedMethod() {
    // Only the fallback route may skip authorization. A route that serves something the decorator
    // cannot authorize must fail before the request reaches it.
    eventLoop = new DefaultEventLoop();
    HttpService plainService = (ctx, req) -> HttpResponse.of(HttpStatus.OK);
    HttpService delegate = mock();
    assertThatThrownBy(() -> serve(plainService, delegate))
        .isInstanceOf(RuntimeException.class)
        .hasMessage("Couldn't unwrap service.");
    verifyNoInteractions(delegate);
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
    return serve(route, delegate);
  }

  private HttpResponse serve(HttpService route, HttpService delegate) throws Exception {
    Repositories repositories = mock();
    when(repositories.getKeyMapper()).thenReturn(mock());
    when(repositories.getUserRepository()).thenReturn(mock());
    UnityAccessDecorator decorator = new UnityAccessDecorator(mock(), repositories, mock());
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
