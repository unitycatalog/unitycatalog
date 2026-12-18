package io.unitycatalog.server.auth.decorator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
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

  @Test
  void returnsBadRequestWhenBindingFailsDuringSubscription() throws Exception {
    CompletableFuture<HttpResponse> binding = new CompletableFuture<>();
    AtomicBoolean armed = new AtomicBoolean();
    eventLoop =
        new DefaultEventLoop() {
          @Override
          public void execute(Runnable task) {
            // Fails the binding when the first task is queued after recovery is set up. If split
            // subscribed from the calling thread, that task would queue onSubscribe, so onError
            // would arrive first and the request would hang (#2192). Here that task runs the
            // supplier on the event loop, so the binding fails before split subscribes. This
            // depends on DeferredStreamMessage.subscribe queuing onSubscribe off the event loop.
            if (armed.compareAndSet(true, false)) {
              binding.completeExceptionally(new IllegalArgumentException("invalid parameter"));
            }
            super.execute(task);
          }
        };
    HttpResponse response =
        serve(
            (ctx, req) -> {
              HttpResponse recovered =
                  HttpResponse.of(binding)
                      .recover(cause -> HttpResponse.of(HttpStatus.BAD_REQUEST));
              armed.set(true);
              return recovered;
            });
    assertThat(binding).isCompletedExceptionally();
    // The check would fail the response with PERMISSION_DENIED, so the 400 also shows it skips
    // failed responses.
    assertThat(response.aggregate(eventLoop).get(10, TimeUnit.SECONDS).status())
        .isEqualTo(HttpStatus.BAD_REQUEST);
  }

  @ParameterizedTest(name = "authorized={0}")
  @ValueSource(booleans = {true, false})
  void checksSuccessfulResponse(boolean authorized) throws Exception {
    eventLoop = new DefaultEventLoop();
    HttpStatus status = spy(HttpStatus.OK);
    ResponseHeaders headers = ResponseHeaders.of(status, "x-check", "kept");
    AtomicBoolean checkedOnEventLoop = new AtomicBoolean();
    doAnswer(
            invocation -> {
              checkedOnEventLoop.set(eventLoop.inEventLoop());
              return invocation.callRealMethod();
            })
        .when(status)
        .isSuccess();
    HttpResponseWriter writer = HttpResponse.streaming();
    writer.write(headers);
    writer.write(HttpData.ofUtf8("payload"));
    writer.close();
    // The body binds after serve returns, as in the server, so the decorator checks the response.
    CompletableFuture<Void> bound = new CompletableFuture<>();
    AtomicReference<HttpResponse> served = new AtomicReference<>();
    HttpResponse response =
        serve(
            (ctx, req) -> {
              served.set(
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
              return served.get();
            });
    // The decorator returns a checked response, not the delegate's.
    assertThat(response).isNotSameAs(served.get());
    bound.complete(null);
    CompletableFuture<AggregatedHttpResponse> aggregated = response.aggregate(eventLoop);

    if (authorized) {
      AggregatedHttpResponse result = aggregated.get(10, TimeUnit.SECONDS);
      assertThat(checkedOnEventLoop).isTrue();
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
