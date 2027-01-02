package io.unitycatalog.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linecorp.armeria.client.HttpPreference;
import com.linecorp.armeria.client.RequestOptions;
import com.linecorp.armeria.client.SessionProtocolNegotiationCache;
import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.util.BlockingTaskExecutor;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.common.util.TimeoutMode;
import com.linecorp.armeria.server.DecoratingHttpServiceFunction;
import com.linecorp.armeria.server.HttpService;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.ServerPortBindException;
import com.linecorp.armeria.server.ServiceConfig;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.annotation.Decorator;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Post;
import io.netty.channel.DefaultEventLoop;
import io.netty.util.AttributeKey;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeKey;
import io.unitycatalog.server.auth.decorator.UnityAccessDecorator;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.service.UnityCatalogRestService;
import io.unitycatalog.server.utils.ServerProperties;
import io.unitycatalog.server.utils.ServerProperties.Property;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import org.junit.jupiter.api.Test;

/**
 * One HTTP/2 connection is served by a single Netty event loop. Auth and the catalog handlers do
 * their JDBC on that thread, so a second stream on the same connection cannot start until the first
 * returns. This test holds the first stream in a decorator, the way {@code AuthDecorator} holds it
 * in {@code userRepository.getUserByEmail}, and requires the second stream to enter while that hold
 * is still taken.
 */
class EventLoopStallTest {

  /**
   * Upper bound for things that should happen: a request reaching its handler, a response, an
   * executor task. Passing runs return as soon as they do, so the bound only matters on a slow
   * machine. The timings that are themselves assertions, like the 3s window in which {@code stop()}
   * must still be waiting, stay fixed.
   */
  private static final long WAIT_SECONDS = 30;

  private static final int MAX_START_ATTEMPTS = 3;

  /**
   * The request timeout of a held request, on the server and in the client: long enough for a
   * request held through every wait in a test, so neither side gives up first.
   */
  private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(3 * WAIT_SECONDS);

  @Test
  void secondStreamStartsWhileFirstIsBlocked() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch fastEntered = new CountDownLatch(1);

    DecoratingHttpServiceFunction blockingAuth =
        (delegate, ctx, req) -> {
          if (req.path().endsWith("/hold")) {
            hold(ctx, entered, release);
          }
          return delegate.serve(ctx, req);
        };
    DecoratingHttpServiceFunction passThrough = (delegate, ctx, req) -> delegate.serve(ctx, req);

    // Two threads: the second stream needs one while the first is still held.
    BlockingTaskExecutor blockingTaskExecutor =
        BlockingTaskExecutor.builder().numThreads(2).build();
    Server server =
        startServer(
            port -> {
              ArmeriaServerBuilder builder =
                  new ArmeriaServerBuilder(
                      port,
                      "/api/",
                      "/control/",
                      new ServerProperties(new Properties()),
                      blockingTaskExecutor);
              builder.withSecurityDecorators(passThrough, blockingAuth);
              builder.annotate("probe", new Probe(fastEntered));
              return builder.build();
            });
    assertSecondStreamOverlaps(
        server, blockingTaskExecutor, entered, release, fastEntered, "the blocking decorator");
  }

  @Test
  void secondStreamStartsWhileHandlerIsBlocked() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch fastEntered = new CountDownLatch(1);

    // No security decorators: this is a deployment with authorization disabled, so only
    // useBlockingTaskExecutor can move the handler off the event loop.
    BlockingTaskExecutor blockingTaskExecutor =
        BlockingTaskExecutor.builder().numThreads(2).build();
    Server server =
        startServer(
            port -> {
              ArmeriaServerBuilder builder =
                  new ArmeriaServerBuilder(
                      port,
                      "/api/",
                      "/control/",
                      new ServerProperties(new Properties()),
                      blockingTaskExecutor);
              builder.annotate("probe", new BlockingProbe(entered, release, fastEntered));
              return builder.build();
            });
    assertSecondStreamOverlaps(
        server, blockingTaskExecutor, entered, release, fastEntered, "the blocking handler");
  }

  @Test
  void securityDecoratorsCallTheHandlerOnTheEventLoop() throws Exception {
    // Armeria subscribes to the handler's response on the thread that calls the handler. From a
    // pool thread, a handler failure could land while that was being set up and be lost, so the
    // request hung until its timeout and was answered with a 500.
    DecoratingHttpServiceFunction passThrough = (delegate, ctx, req) -> delegate.serve(ctx, req);
    BlockingTaskExecutor blockingTaskExecutor =
        BlockingTaskExecutor.builder().numThreads(1).build();
    Server server =
        startServer(
            port -> {
              ArmeriaServerBuilder builder =
                  new ArmeriaServerBuilder(
                      port,
                      "/api/",
                      "/control/",
                      new ServerProperties(new Properties()),
                      blockingTaskExecutor);
              builder.withSecurityDecorators(passThrough, passThrough);
              builder.annotate("probe", new ThreadProbe());
              return builder.build();
            });
    try {
      WebClient client = WebClient.of("h2c://127.0.0.1:" + server.activeLocalPort());
      AggregatedHttpResponse response =
          client.get("/api/probe/called-on").aggregate().get(WAIT_SECONDS, TimeUnit.SECONDS);
      assertThat(response.status()).isEqualTo(HttpStatus.OK);
      assertThat(response.contentUtf8()).isEqualTo("event loop");
      // Sanity check of the failure path: a handler error still reaches the client as its 403.
      assertThat(
              client
                  .get("/api/probe/denied")
                  .aggregate()
                  .get(WAIT_SECONDS, TimeUnit.SECONDS)
                  .status())
          .isEqualTo(HttpStatus.FORBIDDEN);
    } finally {
      try {
        server.stop().join();
      } finally {
        blockingTaskExecutor.shutdown();
      }
    }
  }

  @Test
  void deferredPayloadAuthReturnsBadRequestWhenBindingFailsDuringSubscription() throws Exception {
    CountDownLatch afterAccess = new CountDownLatch(1);
    CountDownLatch entered = new CountDownLatch(1);
    CompletableFuture<HttpResponse> binding = new CompletableFuture<>();
    AtomicBoolean armed = new AtomicBoolean();

    BlockingTaskExecutor blockingTaskExecutor =
        BlockingTaskExecutor.builder().numThreads(1).build();
    Repositories repositories = mock();
    when(repositories.getKeyMapper()).thenReturn(mock());
    when(repositories.getUserRepository()).thenReturn(mock());
    Properties properties = new Properties();
    properties.setProperty(Property.AUTHORIZATION_ENABLED.getKey(), "enable");
    ServerProperties serverProperties = new ServerProperties(properties);
    UnityAccessDecorator accessDecorator =
        new UnityAccessDecorator(mock(), repositories, serverProperties);
    DecoratingHttpServiceFunction passThrough = (delegate, ctx, req) -> delegate.serve(ctx, req);

    ArmeriaServerBuilder builder =
        new ArmeriaServerBuilder(
            findAvailablePort(), "/api/", "/control/", serverProperties, blockingTaskExecutor);
    builder.withSecurityDecorators(
        (delegate, ctx, req) -> {
          HttpResponse r = accessDecorator.serve(delegate, ctx, req);
          afterAccess.countDown();
          return r;
        },
        passThrough);
    builder.annotate("probe", new DeferredAuthProbe());

    DefaultEventLoop eventLoop =
        new DefaultEventLoop() {
          @Override
          public void execute(Runnable task) {
            // Fails the binding when the first task is queued after recovery is set up.
            // UnityAccessDecorator.runAfterRequest still calls split() on the blocking thread,
            // subscribing to the outer DeferredHttpResponse there. Without offEventLoop's hop,
            // split() subscribes directly to the handler's recoverable response from the blocking
            // thread, so that task queues onSubscribe and onError arrives first, hanging
            // RecoverableStreamMessage (#2192). With the hop, the outer DeferredHttpResponse runs
            // the delegate and subscribes to the handler's recoverable response on the event loop,
            // where onSubscribe runs synchronously.
            if (armed.compareAndSet(true, false)) {
              binding.completeExceptionally(new IllegalArgumentException("invalid parameter"));
            }
            super.execute(task);
          }
        };

    Server server = builder.build();
    try {
      ServiceConfig probeConfig =
          server.config().virtualHosts().stream()
              .flatMap(vh -> vh.serviceConfigs().stream())
              .filter(sc -> sc.route().paths().contains("/api/probe/create"))
              .findFirst()
              .orElseThrow();

      // Hold the event loop until UnityAccessDecorator.runAfterRequest has returned so split()
      // runs before the event-loop delegate task (or, without offEventLoop, does not matter since
      // the delegate runs synchronously on the pool thread before split()).
      eventLoop.execute(
          () -> {
            try {
              afterAccess.await(WAIT_SECONDS, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          });

      HttpRequest req = HttpRequest.of(HttpMethod.POST, "/api/probe/create");
      ServiceRequestContext ctx =
          ServiceRequestContext.builder(req)
              .service(probeConfig.service())
              .route(probeConfig.route())
              .eventLoop(eventLoop)
              .serverConfigurator(sb -> sb.blockingTaskExecutor(blockingTaskExecutor, false))
              .build();
      ctx.setAttr(DEFERRED_BINDING, binding);
      ctx.setAttr(ARMED_FAILURE, armed);
      ctx.setAttr(DEFERRED_ENTERED, entered);

      HttpResponse response;
      try (SafeCloseable ignored = ctx.push()) {
        response = probeConfig.service().serve(ctx, req);
      }
      CompletableFuture<AggregatedHttpResponse> aggregated = response.aggregate(eventLoop);

      assertThat(entered.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
      // Trigger the next eventLoop.execute() if subscribe ran synchronously on the event loop.
      eventLoop.execute(() -> {});

      assertThat(binding).isCompletedExceptionally();
      assertThat(aggregated.get(WAIT_SECONDS, TimeUnit.SECONDS).status())
          .isEqualTo(HttpStatus.BAD_REQUEST);
    } finally {
      afterAccess.countDown();
      try {
        server.close();
      } finally {
        try {
          eventLoop.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
        } finally {
          blockingTaskExecutor.shutdown();
        }
      }
    }
  }

  @Test
  void stopWaitsForBlockedRequestAndExecutorRemainsActive() throws Exception {
    // Long enough to outlast the waits below, unlike the default of 5s: stop() must still be
    // waiting for the held request when it is released.
    Properties properties = new Properties();
    properties.setProperty(Property.SHUTDOWN_TIMEOUT.getKey(), "PT" + WAIT_SECONDS + "S");
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    BlockingTaskExecutor blockingTaskExecutor =
        BlockingTaskExecutor.builder().numThreads(2).build();
    Server server =
        startServer(
            port -> {
              ArmeriaServerBuilder builder =
                  new ArmeriaServerBuilder(
                      port,
                      "/api/",
                      "/control/",
                      new ServerProperties(properties),
                      blockingTaskExecutor);
              builder.annotate("probe", new BlockingProbe(entered, release, new CountDownLatch(1)));
              return builder.build();
            });
    try {
      int port = server.activeLocalPort();
      WebClient client =
          WebClient.builder("h2c://127.0.0.1:" + port)
              .responseTimeoutMillis(REQUEST_TIMEOUT.toMillis())
              .build();

      CompletableFuture<AggregatedHttpResponse> response =
          client.get("/api/probe/hold").aggregate();
      assertThat(entered.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();

      // Armeria spends about 2s in its own quiet period even without draining, so wait past that
      // (but within the shutdown timeout set above) before releasing: a stop that does not drain
      // has closed the connection by then and the response below fails.
      CompletableFuture<Void> stopping = server.stop();
      assertThatThrownBy(() -> stopping.get(3, TimeUnit.SECONDS))
          .isInstanceOf(TimeoutException.class);

      release.countDown();
      assertThat(response.get(WAIT_SECONDS, TimeUnit.SECONDS).status()).isEqualTo(HttpStatus.OK);
      stopping.join();

      assertThat(blockingTaskExecutor.submit(() -> "still active").get()).isEqualTo("still active");
    } finally {
      release.countDown();
      try {
        server.stop().join();
      } finally {
        blockingTaskExecutor.shutdown();
      }
    }
  }

  @Test
  void requestCancelledWhileQueuedDoesNotRunAuthOrHandler() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch fastEntered = new CountDownLatch(1);
    AtomicInteger fastAuthCalls = new AtomicInteger();

    DecoratingHttpServiceFunction blockingAuth =
        (delegate, ctx, req) -> {
          if (req.path().endsWith("/hold")) {
            hold(ctx, entered, release);
          } else {
            fastAuthCalls.incrementAndGet();
          }
          return delegate.serve(ctx, req);
        };
    DecoratingHttpServiceFunction passThrough = (delegate, ctx, req) -> delegate.serve(ctx, req);

    // One thread, held by the first request, so the second waits in the executor queue.
    BlockingTaskExecutor blockingTaskExecutor =
        BlockingTaskExecutor.builder().numThreads(1).build();
    Server server =
        startServer(
            port -> {
              ArmeriaServerBuilder builder =
                  new ArmeriaServerBuilder(
                      port,
                      "/api/",
                      "/control/",
                      new ServerProperties(new Properties()),
                      blockingTaskExecutor);
              builder.withSecurityDecorators(passThrough, blockingAuth);
              builder.annotate("probe", new Probe(fastEntered));
              return builder.build();
            });
    try {
      // One client, so every request is a stream on the same connection and the server reads
      // their frames in order.
      WebClient client =
          WebClient.builder("h2c://127.0.0.1:" + server.activeLocalPort())
              .responseTimeoutMillis(REQUEST_TIMEOUT.toMillis())
              .build();
      CompletableFuture<AggregatedHttpResponse> held = client.get("/api/probe/hold").aggregate();
      assertThat(entered.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();

      // The client gives up while the request is still queued and resets the stream, which
      // cancels the request on the server.
      CompletableFuture<AggregatedHttpResponse> queued =
          client
              .execute(
                  HttpRequest.of(HttpMethod.GET, "/api/probe/fast"),
                  RequestOptions.builder().responseTimeoutMillis(300).build())
              .aggregate();
      assertThatThrownBy(() -> queued.get(WAIT_SECONDS, TimeUnit.SECONDS))
          .isInstanceOf(ExecutionException.class);
      // Answered on the event loop without the blocking pool, so once it returns the server has
      // processed the reset sent before it.
      assertThat(client.get("/unrouted").aggregate().get(WAIT_SECONDS, TimeUnit.SECONDS).status())
          .isEqualTo(HttpStatus.NOT_FOUND);

      release.countDown();
      assertThat(held.get(WAIT_SECONDS, TimeUnit.SECONDS).status()).isEqualTo(HttpStatus.OK);
      // Runs after the queued task on the single thread, so that task has finished.
      assertThat(blockingTaskExecutor.submit(() -> "drained").get(WAIT_SECONDS, TimeUnit.SECONDS))
          .isEqualTo("drained");
      assertThat(fastAuthCalls).hasValue(0);
      assertThat(fastEntered.getCount()).isEqualTo(1);
    } finally {
      release.countDown();
      try {
        server.stop().join();
      } finally {
        blockingTaskExecutor.shutdown();
      }
    }
  }

  @Test
  void requestCancelledDuringAuthDoesNotRunHandler() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch handlerEntered = new CountDownLatch(1);
    AtomicReference<ServiceRequestContext> heldCtx = new AtomicReference<>();

    DecoratingHttpServiceFunction blockingAuth =
        (delegate, ctx, req) -> {
          heldCtx.set(ctx);
          hold(ctx, entered, release);
          return delegate.serve(ctx, req);
        };
    DecoratingHttpServiceFunction passThrough = (delegate, ctx, req) -> delegate.serve(ctx, req);

    // One thread, so each drain below runs after every task queued before it.
    BlockingTaskExecutor blockingTaskExecutor =
        BlockingTaskExecutor.builder().numThreads(1).build();
    Server server =
        startServer(
            port -> {
              ArmeriaServerBuilder builder =
                  new ArmeriaServerBuilder(
                      port,
                      "/api/",
                      "/control/",
                      new ServerProperties(new Properties()),
                      blockingTaskExecutor);
              builder.withSecurityDecorators(passThrough, blockingAuth);
              builder.annotate("probe", new Probe(handlerEntered));
              return builder.build();
            });
    try {
      WebClient client =
          WebClient.builder("h2c://127.0.0.1:" + server.activeLocalPort())
              .responseTimeoutMillis(REQUEST_TIMEOUT.toMillis())
              .build();
      // The client aborts once auth holds the request and resets the stream, which cancels the
      // request on the server. Aborting only then means cancellation cannot win before the hold.
      HttpResponse response = client.get("/api/probe/fast");
      CompletableFuture<AggregatedHttpResponse> cancelled = response.aggregate();
      assertThat(entered.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
      response.abort();
      assertThatThrownBy(() -> cancelled.get(WAIT_SECONDS, TimeUnit.SECONDS))
          .isInstanceOf(ExecutionException.class);
      // Answered on the event loop without the blocking pool, so once it returns the server has
      // processed the reset sent before it.
      assertThat(client.get("/unrouted").aggregate().get(WAIT_SECONDS, TimeUnit.SECONDS).status())
          .isEqualTo(HttpStatus.NOT_FOUND);
      assertThat(heldCtx.get().isCancelled()).isTrue();

      release.countDown();
      // Auth's pool task queues the next step on the event loop, which would queue the handler
      // back on the pool: drain all three in order.
      blockingTaskExecutor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
      heldCtx.get().eventLoop().submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
      blockingTaskExecutor.submit(() -> {}).get(WAIT_SECONDS, TimeUnit.SECONDS);
      assertThat(handlerEntered.getCount()).isEqualTo(1);
    } finally {
      release.countDown();
      try {
        server.stop().join();
      } finally {
        blockingTaskExecutor.shutdown();
      }
    }
  }

  /**
   * Marks the request as entered, then holds it until {@code release}. Raises the request's own
   * timeout first: Armeria's default of 10s would otherwise fail a request held that long.
   *
   * @param ctx the held request's context
   * @param entered counted down once the request is held
   * @param release awaited before the request continues
   */
  private static void hold(
      ServiceRequestContext ctx, CountDownLatch entered, CountDownLatch release)
      throws InterruptedException {
    ctx.setRequestTimeout(TimeoutMode.SET_FROM_START, REQUEST_TIMEOUT);
    entered.countDown();
    release.await();
  }

  // The API surface is a port-based virtual host, which needs a concrete port rather than 0.
  // Armeria remembers, for the whole JVM, each address that failed HTTP/2 negotiation and fails
  // an h2c request to it without connecting. An HTTP/1-only server of an earlier test, such as
  // JwksOperationsTest's issuer, may have had the port the OS hands out now, so skip those.
  private static int findAvailablePort() throws Exception {
    while (true) {
      try (ServerSocket socket = new ServerSocket(0)) {
        int port = socket.getLocalPort();
        if (!SessionProtocolNegotiationCache.isUnsupported(
            new InetSocketAddress("127.0.0.1", port), HttpPreference.HTTP2_REQUIRED)) {
          return port;
        }
      }
    }
  }

  /**
   * Builds a server on a port picked by {@link #findAvailablePort()} and starts it. The port is
   * only free when picked, so another process can bind it before the server does; that start is
   * retried with a fresh port. Any other failure is rethrown at once.
   */
  private static Server startServer(IntFunction<Server> serverOnPort) throws Exception {
    for (int attempt = 1; ; attempt++) {
      Server server = serverOnPort.apply(findAvailablePort());
      try {
        server.start().join();
        return server;
      } catch (CompletionException e) {
        server.stop().join();
        if (!(e.getCause() instanceof ServerPortBindException) || attempt == MAX_START_ATTEMPTS) {
          throw e;
        }
      }
    }
  }

  private static void assertSecondStreamOverlaps(
      Server server,
      BlockingTaskExecutor blockingTaskExecutor,
      CountDownLatch entered,
      CountDownLatch release,
      CountDownLatch fastEntered,
      String blockedOn)
      throws Exception {
    try {
      int port = server.activeLocalPort();
      // h2c prior knowledge, one connection: both calls are streams on the same channel, which is
      // what a single JDK HttpClient does against this server.
      WebClient client =
          WebClient.builder("h2c://127.0.0.1:" + port)
              .responseTimeoutMillis(REQUEST_TIMEOUT.toMillis())
              .build();

      CompletableFuture<AggregatedHttpResponse> held = client.get("/api/probe/hold").aggregate();
      assertThat(entered.await(WAIT_SECONDS, TimeUnit.SECONDS))
          .as("the first stream reaches %s", blockedOn)
          .isTrue();

      CompletableFuture<AggregatedHttpResponse> fast = client.get("/api/probe/fast").aggregate();
      boolean overlapped = fastEntered.await(WAIT_SECONDS, TimeUnit.SECONDS);
      release.countDown();

      assertThat(overlapped)
          .as("second stream entered while the first was still blocked in %s", blockedOn)
          .isTrue();
      assertThat(held.join().status()).isEqualTo(HttpStatus.OK);
      assertThat(fast.join().status()).isEqualTo(HttpStatus.OK);
    } finally {
      release.countDown();
      try {
        server.stop().join();
      } finally {
        blockingTaskExecutor.shutdown();
      }
    }
  }

  /** Two routes and no database. The hold is in the decorator, matching production auth. */
  private static final class Probe implements UnityCatalogRestService {

    private final CountDownLatch fastEntered;

    private Probe(CountDownLatch fastEntered) {
      this.fastEntered = fastEntered;
    }

    @Get("/hold")
    public HttpResponse hold() {
      return HttpResponse.of("hold");
    }

    @Get("/fast")
    public HttpResponse fast() {
      fastEntered.countDown();
      return HttpResponse.of("fast");
    }
  }

  /** Hold is inside the handler, so the test fails if handlers still run on the event loop. */
  private static final class BlockingProbe implements UnityCatalogRestService {

    private final CountDownLatch entered;
    private final CountDownLatch release;
    private final CountDownLatch fastEntered;

    private BlockingProbe(
        CountDownLatch entered, CountDownLatch release, CountDownLatch fastEntered) {
      this.entered = entered;
      this.release = release;
      this.fastEntered = fastEntered;
    }

    @Get("/hold")
    public HttpResponse hold() throws InterruptedException {
      EventLoopStallTest.hold(ServiceRequestContext.current(), entered, release);
      return HttpResponse.of("hold");
    }

    @Get("/fast")
    public HttpResponse fast() {
      fastEntered.countDown();
      return HttpResponse.of("fast");
    }
  }

  /**
   * Answers with the kind of thread that called it, which the decorator below records, or fails.
   */
  private static final class ThreadProbe implements UnityCatalogRestService {

    @Get("/called-on")
    @Decorator(RecordCallingThread.class)
    public HttpResponse calledOn() {
      return HttpResponse.of(ServiceRequestContext.current().attr(CALLED_ON));
    }

    @Get("/denied")
    public HttpResponse denied() {
      throw new BaseException(ErrorCode.PERMISSION_DENIED, "denied");
    }
  }

  private static final AttributeKey<String> CALLED_ON =
      AttributeKey.valueOf(EventLoopStallTest.class, "CALLED_ON");

  /** Runs where the security decorators call the handler, before it moves to the pool. */
  public static final class RecordCallingThread implements DecoratingHttpServiceFunction {

    @Override
    public HttpResponse serve(HttpService delegate, ServiceRequestContext ctx, HttpRequest req)
        throws Exception {
      ctx.setAttr(CALLED_ON, ctx.eventLoop().inEventLoop() ? "event loop" : "pool thread");
      return delegate.serve(ctx, req);
    }
  }

  private static final AttributeKey<CompletableFuture<HttpResponse>> DEFERRED_BINDING =
      AttributeKey.valueOf(EventLoopStallTest.class, "DEFERRED_BINDING");
  private static final AttributeKey<AtomicBoolean> ARMED_FAILURE =
      AttributeKey.valueOf(EventLoopStallTest.class, "ARMED_FAILURE");
  private static final AttributeKey<CountDownLatch> DEFERRED_ENTERED =
      AttributeKey.valueOf(EventLoopStallTest.class, "DEFERRED_ENTERED");

  /** Route with PAYLOAD authorization so {@link UnityAccessDecorator} takes the split() path. */
  private static final class DeferredAuthProbe implements UnityCatalogRestService {

    @Post("/create")
    @AuthorizeExpression("true")
    @Decorator(DeferredBindingDecorator.class)
    public HttpResponse create(@AuthorizeKey(key = "name") Map<String, String> body) {
      return HttpResponse.of(HttpStatus.OK);
    }
  }

  /** Simulates a recoverable binding response returned after the decorator's split() path. */
  public static final class DeferredBindingDecorator implements DecoratingHttpServiceFunction {

    @Override
    public HttpResponse serve(HttpService delegate, ServiceRequestContext ctx, HttpRequest req) {
      CompletableFuture<HttpResponse> binding = ctx.attr(DEFERRED_BINDING);
      AtomicBoolean armed = ctx.attr(ARMED_FAILURE);
      CountDownLatch entered = ctx.attr(DEFERRED_ENTERED);
      HttpResponse recovered =
          HttpResponse.of(binding).recover(cause -> HttpResponse.of(HttpStatus.BAD_REQUEST));
      // Queue the entered signal onto the event loop before arming so armed stays false until this
      // serve() invocation (and any synchronous delegate() / subscribe() on the event loop) ends.
      ctx.eventLoop().execute(entered::countDown);
      armed.set(true);
      return recovered;
    }
  }
}
