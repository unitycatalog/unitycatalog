package io.unitycatalog.server.auth.decorator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.fail;

import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import io.netty.channel.DefaultEventLoop;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class UnityAccessDecoratorTest {
  @Test
  void returnsBadRequestWhenBindingFailsDuringSubscription() throws Exception {
    CompletableFuture<HttpResponse> binding = new CompletableFuture<>();
    DefaultEventLoop eventLoop =
        new DefaultEventLoop() {
          @Override
          public void execute(Runnable task) {
            // Fail just before the first task is queued, as a concurrent binding failure can.
            if (!binding.isDone()) {
              binding.completeExceptionally(new IllegalArgumentException("invalid parameter"));
            }
            super.execute(task);
          }
        };
    try {
      HttpResponse response =
          HttpResponse.of(binding).recover(cause -> HttpResponse.of(HttpStatus.BAD_REQUEST));
      HttpResponse checked =
          UnityAccessDecorator.checkResponse(
              response, eventLoop, () -> fail("Only successful responses need verification"));
      assertThat(checked.aggregate(eventLoop).get(2, TimeUnit.SECONDS).status())
          .isEqualTo(HttpStatus.BAD_REQUEST);
    } finally {
      eventLoop.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }
  }
}
