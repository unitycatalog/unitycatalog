package io.unitycatalog.server.auth.decorator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpResponseWriter;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.ResponseHeaders;
import io.netty.channel.DefaultEventLoop;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class UnityAccessDecoratorTest {
  private DefaultEventLoop eventLoop;

  @AfterEach
  void shutDownEventLoop() throws Exception {
    eventLoop.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
  }

  @Test
  void returnsBadRequestWhenBindingFailsDuringSubscription() throws Exception {
    CompletableFuture<HttpResponse> binding = new CompletableFuture<>();
    eventLoop =
        new DefaultEventLoop() {
          @Override
          public void execute(Runnable task) {
            // Failing the binding as Armeria (1.41.1) queues onSubscribe delivers onError first,
            // the order that hung requests in #2192.
            if (!binding.isDone()) {
              binding.completeExceptionally(new IllegalArgumentException("invalid parameter"));
            }
            super.execute(task);
          }
        };
    HttpResponse response =
        HttpResponse.of(binding).recover(cause -> HttpResponse.of(HttpStatus.BAD_REQUEST));
    AtomicBoolean verified = new AtomicBoolean();
    HttpResponse checked =
        UnityAccessDecorator.checkResponse(response, eventLoop, () -> verified.set(true));
    assertThat(checked.aggregate(eventLoop).get(2, TimeUnit.SECONDS).status())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(verified).as("only successful responses are verified").isFalse();
  }

  @ParameterizedTest(name = "deny={0}")
  @ValueSource(booleans = {false, true})
  void verifiesSuccessfulResponseOnEventLoop(boolean deny) throws Exception {
    eventLoop = new DefaultEventLoop();
    ResponseHeaders headers = ResponseHeaders.of(HttpStatus.OK, "x-check", "kept");
    HttpResponseWriter writer = HttpResponse.streaming();
    writer.write(headers);
    writer.write(HttpData.ofUtf8("payload"));
    writer.close();
    List<Boolean> verifyRanOnLoop = new CopyOnWriteArrayList<>();
    CompletableFuture<AggregatedHttpResponse> aggregated =
        UnityAccessDecorator.checkResponse(
                writer,
                eventLoop,
                () -> {
                  verifyRanOnLoop.add(eventLoop.inEventLoop());
                  if (deny) {
                    throw new BaseException(ErrorCode.PERMISSION_DENIED, "denied");
                  }
                })
            .aggregate(eventLoop);

    if (deny) {
      assertThatThrownBy(() -> aggregated.get(2, TimeUnit.SECONDS))
          .hasRootCauseInstanceOf(BaseException.class)
          .rootCause()
          .hasFieldOrPropertyWithValue("errorCode", ErrorCode.PERMISSION_DENIED);
      // The body is aborted, not just left unread.
      assertThatThrownBy(() -> writer.whenComplete().get(2, TimeUnit.SECONDS))
          .isInstanceOf(ExecutionException.class);
    } else {
      AggregatedHttpResponse result = aggregated.get(2, TimeUnit.SECONDS);
      assertThat(result.headers()).containsAll(headers);
      assertThat(result.contentUtf8()).isEqualTo("payload");
    }
    assertThat(verifyRanOnLoop).containsExactly(true);
  }
}
