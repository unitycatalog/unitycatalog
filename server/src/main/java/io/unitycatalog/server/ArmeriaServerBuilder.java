package io.unitycatalog.server;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.exc.InvalidDefinitionException;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.linecorp.armeria.common.AggregatedHttpRequest;
import com.linecorp.armeria.common.Http1HeaderNaming;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.SessionProtocol;
import com.linecorp.armeria.common.logging.RequestLog;
import com.linecorp.armeria.common.metric.MeterIdPrefixFunction;
import com.linecorp.armeria.common.util.BlockingTaskExecutor;
import com.linecorp.armeria.common.util.Exceptions;
import com.linecorp.armeria.server.DecoratingHttpServiceFunction;
import com.linecorp.armeria.server.HttpService;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.ServerBuilder;
import com.linecorp.armeria.server.ServerListener;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.VirtualHostBuilder;
import com.linecorp.armeria.server.annotation.ExceptionHandlerFunction;
import com.linecorp.armeria.server.annotation.JacksonRequestConverterFunction;
import com.linecorp.armeria.server.annotation.JacksonResponseConverterFunction;
import com.linecorp.armeria.server.annotation.RequestConverterFunction;
import com.linecorp.armeria.server.docs.DocService;
import com.linecorp.armeria.server.metric.MetricCollectingService;
import io.micrometer.core.instrument.MeterRegistry;
import io.opensharing.http.ApiJson;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.context.Context;
import io.opentelemetry.instrumentation.api.instrumenter.AttributesExtractor;
import io.opentelemetry.instrumentation.armeria.v1_3.ArmeriaServerTelemetry;
import io.unitycatalog.server.auth.decorator.AuthorizationGateConverter;
import io.unitycatalog.server.auth.decorator.UnityAccessDecorator;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.exception.GlobalExceptionHandlingDecorator;
import io.unitycatalog.server.exception.ServiceExceptionHandlingDecorator;
import io.unitycatalog.server.exception.UnroutedIcebergRequestHandler;
import io.unitycatalog.server.service.AuthService;
import io.unitycatalog.server.service.IcebergRestCatalogService;
import io.unitycatalog.server.service.RegisteredService;
import io.unitycatalog.server.service.ScimService;
import io.unitycatalog.server.service.UnityCatalogRestService;
import io.unitycatalog.server.service.delta.DeltaApiMappers;
import io.unitycatalog.server.service.delta.DeltaApiService;
import io.unitycatalog.server.service.iceberg.IcebergObjectMapper;
import io.unitycatalog.server.service.sharing.OpenSharingProviderService;
import io.unitycatalog.server.utils.ServerProperties;
import java.lang.reflect.ParameterizedType;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Wraps Armeria's {@link ServerBuilder} with Unity-Catalog-aware registration. Callers register
 * each annotated service with {@code annotate}, overloaded per service type so the argument picks
 * the {@link ServiceProtocol} and with it the base path, body mapper, and response converter. The
 * error dialect is not chosen here: the service supplies its own via {@link
 * RegisteredService#exceptionHandler()}. Those overloads funnel through the single private {@link
 * #register}, the only place this class registers an annotated service, so every route of these
 * services is wired the same way, including the PAYLOAD-source gate in front of body binding.
 * {@link #withSecurityDecorators} attaches caller-supplied access/auth decorators to the API path
 * prefixes, and {@link #build()} builds the server.
 *
 * <p>{@link #selfAuthenticated} is the one other way routes get here. Those routes authenticate
 * their own callers and lie outside the API path prefixes, so they get neither the decorators nor
 * the gate.
 *
 * <p>{@link UnityCatalogServer} bootstraps the collaborators (Hibernate, authorizer, repositories),
 * constructs the service handlers, and decides whether authorization is enabled; this class turns
 * registration + assembly into a running {@link Server} and does not itself know about server
 * properties or security context.
 */
public class ArmeriaServerBuilder {

  /** Logger for request-start lines. Operators set its level by this name, so keep it stable. */
  static final String REQUEST_LOGGER_NAME = "io.unitycatalog.server.request";

  private static final Logger REQUEST_LOGGER = LoggerFactory.getLogger(REQUEST_LOGGER_NAME);

  /**
   * Relative path the Iceberg REST API is mounted at. Shared with the error handler that renders
   * unrouted Iceberg requests, so the mount point and that handler's prefix cannot drift apart.
   */
  static final String ICEBERG_RELATIVE_PATH = "iceberg";

  private final ServerBuilder armeriaServerBuilder;
  private final int port;

  /**
   * Port-based virtual host bound to the API port. The whole API surface -- annotated services, the
   * root banner, the docs, and the auth decorators -- is registered here, so it is served only on
   * the API port. Armeria's default virtual host is served on every bound port; leaving it empty
   * and scoping each surface to its own port-based virtual host is what keeps the API off the
   * observability port and the observability endpoints off the API port.
   */
  private final VirtualHostBuilder apiVirtualHost;

  /**
   * Port-based virtual host bound to the dedicated observability port. {@code /livez}, {@code
   * /readyz}, and {@code /metrics} are registered here (via {@link #observabilityService}), so they
   * are served only on that port. It is a second port on the same {@link Server}, never a separate
   * server, so both listeners share one lifecycle and start and stop together. Null when
   * observability is disabled.
   */
  private VirtualHostBuilder observabilityVirtualHost;

  private final String basePath;
  private final String controlPath;

  /**
   * Whether to install the PAYLOAD-source authorization gate in front of body binding. Tied to the
   * same flag that installs the access decorator the gate depends on, so the gate is never left
   * waiting on an authorizer that nothing will produce.
   */
  private final boolean authorizationEnabled;

  // Body mappers and response converters, created once and reused across registrations. Only the
  // body mapper and the (optional) response converter vary by protocol; see bodyConverter for how
  // the request converter is chosen.
  private final ObjectMapper ucMapper;
  private final JacksonResponseConverterFunction scimResponseConverter;
  private final ObjectMapper icebergMapper;
  private final JacksonResponseConverterFunction icebergResponseConverter;
  private final ObjectMapper deltaMapper;
  private final JacksonResponseConverterFunction deltaResponseConverter;
  private final JacksonResponseConverterFunction openSharingResponseConverter;
  // The segments of the path prefixes followed by a credential, which logs and spans leave out.
  private final List<List<String>> credentialPaths = new ArrayList<>();
  // The segments of the base paths of the APIs those prefixes are part of.
  private final List<List<String>> credentialBasePaths = new ArrayList<>();

  ArmeriaServerBuilder(
      int port,
      String basePath,
      String controlPath,
      ServerProperties serverProperties,
      BlockingTaskExecutor blockingTaskExecutor) {
    Objects.requireNonNull(blockingTaskExecutor, "blockingTaskExecutor");
    this.port = port;
    this.armeriaServerBuilder =
        Server.builder()
            // Clients connect to this port directly, so it binds all interfaces.
            .http(port)
            // Armeria names HTTP/1 headers in their lowercase HTTP/2 form by default. Released
            // Iceberg clients read our response headers out of a plain map keyed by the name as
            // received, so a header they look up by its traditional spelling -- "ETag" for a
            // conditional loadTable -- is invisible to them unless we write it that way.
            .http1HeaderNaming(Http1HeaderNaming.traditional())
            // One HTTP/2 connection is pinned to one event loop. JDBC runs on this pool instead.
            // UnityCatalogServer owns it so stop/start can reuse it; only close shuts it down.
            // A 1ms quiet period lets an idle server stop immediately. The timeout is
            // server.shutdown-timeout, so a request that never finishes cannot block stop().
            .gracefulShutdownTimeoutMillis(1, serverProperties.getShutdownTimeout().toMillis())
            .blockingTaskExecutor(blockingTaskExecutor, false);
    // The API surface lives on a port-based virtual host bound to the API port, and the
    // observability endpoints on one bound to the observability port. The default virtual host is
    // left empty; since it is otherwise served on every bound port, scoping each surface to its own
    // port-based virtual host is what makes the API answer only on the API port and the probes and
    // /metrics only on the observability port.
    this.apiVirtualHost = armeriaServerBuilder.virtualHost(port);
    this.apiVirtualHost.serviceUnder("/docs", new DocService());
    this.apiVirtualHost.service("/", (ctx, req) -> HttpResponse.of("Hello, Unity Catalog!"));
    this.basePath = basePath;
    this.controlPath = controlPath;
    // Renders the 404s and 405s Armeria answers before a service is reached as Iceberg error
    // documents, for the Iceberg API's paths only. Server-level, so it applies to unrouted requests
    // on any virtual host.
    this.armeriaServerBuilder.errorHandler(
        new UnroutedIcebergRequestHandler(basePath + ICEBERG_RELATIVE_PATH + "/"));
    this.authorizationEnabled = serverProperties.isAuthorizationEnabled();
    this.ucMapper =
        JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            // A repeated key in one object is rejected instead of silently keeping the last value.
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build();
    this.scimResponseConverter =
        new JacksonResponseConverterFunction(
            JsonMapper.builder()
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .serializationInclusion(JsonInclude.Include.NON_NULL)
                .build());
    this.icebergMapper = IcebergObjectMapper.mapper();
    this.icebergResponseConverter = new JacksonResponseConverterFunction(icebergMapper);
    this.deltaMapper = DeltaApiMappers.MAPPER;
    this.deltaResponseConverter = new JacksonResponseConverterFunction(deltaMapper);
    this.openSharingResponseConverter = new JacksonResponseConverterFunction(ApiJson.MAPPER);
  }

  /** Registers a control-plane auth service at {@code controlPath + relativePath}. */
  ArmeriaServerBuilder annotate(String relativePath, AuthService service) {
    register(ServiceProtocol.AUTH, relativePath, service);
    return this;
  }

  /** Registers a SCIM2 service (UC body + SCIM response converter) under the control path. */
  ArmeriaServerBuilder annotate(String relativePath, ScimService service) {
    register(ServiceProtocol.SCIM, relativePath, service);
    return this;
  }

  /** Registers a standard Unity Catalog REST service at {@code basePath + relativePath}. */
  ArmeriaServerBuilder annotate(String relativePath, UnityCatalogRestService service) {
    register(ServiceProtocol.UC, relativePath, service);
    return this;
  }

  /** Registers an Iceberg REST catalog service (Iceberg mapper) under the base path. */
  ArmeriaServerBuilder annotate(String relativePath, IcebergRestCatalogService service) {
    register(ServiceProtocol.ICEBERG, relativePath, service);
    return this;
  }

  /** Registers a UC Delta REST service (Delta mapper) under the base path. */
  ArmeriaServerBuilder annotate(String relativePath, DeltaApiService service) {
    register(ServiceProtocol.DELTA, relativePath, service);
    return this;
  }

  /**
   * Registers embedded OpenSharing's provider API under the base path, with OpenSharing's own
   * mapper and error dialect.
   */
  ArmeriaServerBuilder annotate(String relativePath, OpenSharingProviderService service) {
    register(ServiceProtocol.OPENSHARING, relativePath, service);
    return this;
  }

  /**
   * Registers routes that authenticate their own callers, such as embedded OpenSharing's
   * recipient-facing API, on the API port. They must lie outside the base and control paths, where
   * the security decorators would reject their callers' credentials, and bring their own body
   * converters and error rendering.
   */
  ArmeriaServerBuilder selfAuthenticated(Consumer<VirtualHostBuilder> registration) {
    registration.accept(apiVirtualHost);
    return this;
  }

  /**
   * Keeps a credential that is part of a path, such as the code of an OpenSharing activation link,
   * out of the request log and the request spans. They leave out what follows {@code pathPrefix}.
   * For a request that finds no route, they leave out what follows {@code basePath}: such a request
   * may be {@code pathPrefix} misspelled, and its credential is then still valid.
   *
   * @param basePath the path of the API that {@code pathPrefix} is part of
   * @param pathPrefix the path that a credential follows
   */
  ArmeriaServerBuilder credentialPath(String basePath, String pathPrefix) {
    credentialBasePaths.add(segments(basePath));
    credentialPaths.add(segments(pathPrefix));
    return this;
  }

  private static List<String> segments(String path) {
    return Arrays.stream(path.split("/")).filter(segment -> !segment.isEmpty()).toList();
  }

  /**
   * Wires the access and authentication decorators onto the API path prefixes. The caller owns the
   * decision of whether to enable authorization (and simply skips calling this when it is
   * disabled); this method only knows how to attach the decorators it is given -- path prefixes,
   * the {@code auth/tokens} exclusion, and that the exception handler must sit at the bottom of the
   * chain.
   *
   * <p>Both decorators guard the same path prefixes, combined into one decorator in which {@code
   * authDecorator} (authentication) runs first and calls {@code accessDecorator} (authorization) as
   * its next step.
   *
   * @param accessDecorator authorization decorator; runs second at request time
   * @param authDecorator authentication decorator; runs first at request time
   */
  ArmeriaServerBuilder withSecurityDecorators(
      DecoratingHttpServiceFunction accessDecorator, DecoratingHttpServiceFunction authDecorator) {
    Objects.requireNonNull(accessDecorator, "accessDecorator");
    Objects.requireNonNull(authDecorator, "authDecorator");
    // Attached to the API virtual host, where the API services they guard live.
    // routeDecorator is outside annotatedService(), so useBlockingTaskExecutor does not cover it.
    // Auth and access do the user lookup and Casbin check; leaving them on the event loop stalls
    // every other stream on the same connection.
    // One pool task runs both checks; the handler then takes its own pool task, as before.
    DecoratingHttpServiceFunction checks =
        offEventLoop(
            (delegate, ctx, req) ->
                authDecorator.serve((c, r) -> accessDecorator.serve(delegate, c, r), ctx, req));
    apiVirtualHost.routeDecorator().pathPrefix(basePath).build(checks);
    apiVirtualHost
        .routeDecorator()
        .pathPrefix(controlPath)
        .exclude(controlPath + "auth/tokens")
        .build(checks);

    // On the API virtual host so it wraps the route decorators above and renders what they throw
    // (an auth failure as 401/403, not 500). It must be here rather than server-level: with a
    // server-level GlobalExceptionHandlingDecorator the access-control tests observed auth failures
    // rendering as 500 -- it did not wrap this port-based virtual host's route decorators. This
    // instance carries no dialect: it finds the per-service one for the matched route.
    apiVirtualHost.decorator(GlobalExceptionHandlingDecorator::new);
    return this;
  }

  /**
   * Attaches a request-start decorator on the API virtual host that logs the HTTP method and path
   * without query string, headers, or body. Not attached to the observability virtual host so
   * health probes and metrics scrapes add no noise. Register after the security decorators so
   * rejected requests are logged too.
   */
  ArmeriaServerBuilder withRequestLogging() {
    apiVirtualHost.decorator(
        (delegate, ctx, req) -> {
          REQUEST_LOGGER.info("{} {}", ctx.method(), redactedPath(ctx));
          return delegate.serve(ctx, req);
        });
    return this;
  }

  /**
   * The request's path, without the credential that follows a {@link #credentialPath} prefix. The
   * prefix also counts when it is written another way: in another case, percent-encoded, or with
   * empty or {@code .} segments. A request that finds no route may carry a credential however its
   * path is written, so under the base path of such a prefix only the base path is kept for it.
   */
  private String redactedPath(ServiceRequestContext ctx) {
    String path = ctx.path();
    if (credentialPaths.isEmpty()) {
      return path;
    }
    String decoded;
    try {
      decoded = URLDecoder.decode(path, StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      decoded = path;
    }
    String redacted = withoutWhatFollows(credentialPaths, decoded);
    if (redacted == null && ctx.config().route().isFallback()) {
      redacted = withoutWhatFollows(credentialBasePaths, decoded);
    }
    return redacted == null ? path : redacted;
  }

  /** {@code path} without what follows the first of {@code prefixes} it begins with, or null. */
  private static String withoutWhatFollows(List<List<String>> prefixes, String path) {
    for (List<String> prefix : prefixes) {
      int rest = segmentAfter(path, prefix);
      if (rest >= 0) {
        return path.substring(0, rest) + "<redacted>";
      }
    }
    return null;
  }

  /**
   * Where the segment that follows {@code prefix} starts in {@code path}, or -1 when the path
   * doesn't begin with the prefix's segments or ends with them. Case, and empty and {@code .}
   * segments, make no difference.
   */
  private static int segmentAfter(String path, List<String> prefix) {
    int matched = 0;
    int start = 0;
    while (start < path.length()) {
      int end = path.indexOf('/', start);
      if (end < 0) {
        end = path.length();
      }
      String segment = path.substring(start, end);
      if (!segment.isEmpty() && !segment.equals(".")) {
        if (matched == prefix.size()) {
          return start;
        }
        if (!segment.equalsIgnoreCase(prefix.get(matched))) {
          return -1;
        }
        matched++;
      }
      start = end + 1;
    }
    return -1;
  }

  /** Adds the dedicated observability listener, isolated from the API virtual host. */
  ArmeriaServerBuilder observabilityPort(int observabilityPort) {
    validateObservabilityPort(port, observabilityPort);
    // Bind all interfaces so kubelet and Prometheus can reach the pod IP. The operator must
    // restrict access with network policy before opting in.
    observabilityVirtualHost =
        armeriaServerBuilder
            .port(observabilityPort, SessionProtocol.HTTP)
            .virtualHost(observabilityPort);
    return this;
  }

  static void validateObservabilityPort(int apiPort, int observabilityPort) {
    if (observabilityPort < 1 || observabilityPort > 65535) {
      throw new IllegalArgumentException(
          "Observability port must be between 1 and 65535: " + observabilityPort);
    }
    if (observabilityPort == apiPort) {
      throw new IllegalArgumentException(
          String.format(
              "Observability port (%d) is already used by an API listener", observabilityPort));
    }
  }

  /**
   * Registers an unauthenticated observability service (a health probe or the metrics scrape) on
   * the dedicated observability port only. Because it is bound to the observability virtual host,
   * it answers on that port and is 404 on the API port, keeping metrics and probes off the serving
   * interface. Requires observability to be enabled.
   */
  ArmeriaServerBuilder observabilityService(String path, HttpService service) {
    observabilityVirtualHost.service(path, service);
    return this;
  }

  /**
   * Sets the Micrometer registry Armeria records into and installs a decorator on the API virtual
   * host that records per-endpoint HTTP metrics under the {@code http.server} prefix. The registry
   * exposes only this family's request count, total duration, and in-flight meters. On the API
   * virtual host so it meters API traffic (wrapping outside the auth decorators, as it did when the
   * whole surface was on the default virtual host); the observability port's own scrapes are not
   * counted as http.server traffic.
   */
  ArmeriaServerBuilder meterRegistry(MeterRegistry meterRegistry) {
    armeriaServerBuilder.meterRegistry(meterRegistry);
    apiVirtualHost.decorator(
        MetricCollectingService.newDecorator(MeterIdPrefixFunction.ofDefault("http.server")));
    return this;
  }

  /**
   * Installs a decorator on the API virtual host that opens one OpenTelemetry server span per
   * request, named after the route pattern ({@code http.route}) and carrying the method and
   * response status. Register it last so it wraps the auth, exception and metrics decorators:
   * rejected requests get spans too, with the status the client saw. Not on the observability
   * virtual host, so probes and scrapes are not traced.
   *
   * <p>The route is the handler's own pattern with path parameters in OpenAPI's braces ({@code
   * /catalogs/{name}}, not Armeria's {@code /catalogs/:name}). It can differ from the path in the
   * API specification, for example where one specified path has a handler per securable type.
   *
   * <p>With a no-op {@link OpenTelemetry} the decorator records nothing. The server passes the
   * instance given to {@link UnityCatalogServer.Builder#openTelemetry}, or else {@link
   * io.opentelemetry.api.GlobalOpenTelemetry}, which records spans only when an OpenTelemetry agent
   * or SDK registers itself there (for example the OpenTelemetry Java agent, or dd-java-agent with
   * {@code DD_TRACE_OTEL_ENABLED=true}).
   */
  ArmeriaServerBuilder withRequestTracing(OpenTelemetry openTelemetry) {
    ArmeriaServerTelemetry telemetry =
        ArmeriaServerTelemetry.builder(openTelemetry)
            .addAttributesExtractor(new RequestSpanAttributes())
            .setSpanNameExtractorCustomizer(unused -> ArmeriaServerBuilder::requestSpanName)
            .build();
    // Armeria carries its own context to the blocking pool and the event loop, but not
    // OpenTelemetry's. This decorator runs inside the span's scope and makes the span current
    // wherever Armeria's context is, so spans started by the auth checks and handlers are its
    // children.
    apiVirtualHost.decorator(
        (delegate, ctx, req) -> {
          Context spanContext = Context.current();
          ctx.hook(spanContext::makeCurrent);
          return delegate.serve(ctx, req);
        });
    apiVirtualHost.decorator(telemetry.createDecorator());
    return this;
  }

  private static final AttributeKey<String> HTTP_ROUTE = AttributeKey.stringKey("http.route");
  private static final AttributeKey<String> URL_PATH = AttributeKey.stringKey("url.path");
  private static final Pattern PATH_PARAMETER = Pattern.compile("/:([^/]+)");

  /** The method and route, or only the method for a request that finds no route. */
  private static String requestSpanName(ServiceRequestContext ctx) {
    String method = ctx.method().name();
    return ctx.config().route().isFallback() ? method : method + " " + openApiRoute(ctx);
  }

  /** The matched route with path parameters as {@code {name}}, e.g. {@code /catalogs/{name}}. */
  private static String openApiRoute(ServiceRequestContext ctx) {
    return PATH_PARAMETER.matcher(ctx.config().route().patternString()).replaceAll("/{$1}");
  }

  /**
   * Overwrites the {@code http.route} the instrumentation set with {@link #openApiRoute}, or
   * removes it for a request that finds no route, and overwrites its {@code url.path} with {@link
   * #redactedPath}. Runs after the built-in HTTP extractor, so its values win.
   */
  private final class RequestSpanAttributes
      implements AttributesExtractor<ServiceRequestContext, RequestLog> {
    @Override
    public void onStart(
        AttributesBuilder attributes, Context parentContext, ServiceRequestContext ctx) {
      if (!ctx.config().route().isFallback()) {
        attributes.put(HTTP_ROUTE, openApiRoute(ctx));
      } else if (attributes instanceof Attributes recorded) {
        // The instrumentation has already recorded Armeria's catch-all pattern, and its builder
        // ignores AttributesBuilder#remove.
        recorded.asMap().remove(HTTP_ROUTE);
      }
      attributes.put(URL_PATH, redactedPath(ctx));
    }

    @Override
    public void onEnd(
        AttributesBuilder attributes,
        Context context,
        ServiceRequestContext ctx,
        RequestLog log,
        Throwable error) {}
  }

  /** Registers a server lifecycle listener (used to start/stop background probes). */
  ArmeriaServerBuilder serverListener(ServerListener listener) {
    armeriaServerBuilder.serverListener(listener);
    return this;
  }

  /**
   * Runs {@code blocking} on the blocking task executor, then calls the next step on the request's
   * event loop, as Armeria's own {@code AuthService} does. Armeria subscribes to a response on the
   * thread that calls it, and a handler failure racing a pool-thread subscription can be lost: the
   * request then hangs until its timeout and gets a 500. A failure aborts the response, which
   * {@link io.unitycatalog.server.exception.ExceptionHandlingDecorator} renders.
   */
  private static DecoratingHttpServiceFunction offEventLoop(
      DecoratingHttpServiceFunction blocking) {
    return (delegate, ctx, req) -> {
      HttpService next =
          (c, r) -> HttpResponse.of(() -> serveUnlessCancelled(delegate, c, r), c.eventLoop());
      return HttpResponse.of(
          () -> serveUnlessCancelled((c, r) -> blocking.serve(next, c, r), ctx, req),
          ctx.blockingTaskExecutor());
    };
  }

  private static HttpResponse serveUnlessCancelled(
      HttpService service, ServiceRequestContext ctx, HttpRequest req) {
    // A request that timed out while queued has already been answered; running auth or the handler
    // now could commit work the client was told failed.
    if (ctx.isCancelled()) {
      return Exceptions.throwUnsafely(ctx.cancellationCause());
    }
    try {
      return service.serve(ctx, req);
    } catch (Exception failure) {
      return Exceptions.throwUnsafely(failure);
    }
  }

  /** Builds the Armeria {@link Server}. */
  Server build() {
    return armeriaServerBuilder.build();
  }

  /**
   * The wire protocol an annotated service speaks: which path family it mounts under (control-plane
   * vs. the main API base path) plus, in {@link #register}, its body and response converters.
   */
  private enum ServiceProtocol {
    AUTH(true),
    SCIM(true),
    UC(false),
    ICEBERG(false),
    DELTA(false),
    OPENSHARING(false);

    private final boolean underControlPath;

    ServiceProtocol(boolean underControlPath) {
      this.underControlPath = underControlPath;
    }

    /** Resolves this protocol's base path against the caller-supplied path prefixes. */
    String basePath(String basePath, String controlPath) {
      return underControlPath ? controlPath : basePath;
    }
  }

  /**
   * The single registration point behind every {@code annotate} overload, and the only place this
   * class calls {@code annotatedService}. It selects the protocol-specific body and response
   * converters and registers the service at {@code basePath + relativePath} ({@code ""} mounts at
   * the base path root). Because this is the sole registration path of the services UC authorizes,
   * and every arm gets its body converter from {@link #bodyConverter}, none of them can reach the
   * server ungated while authorization is enabled. Routes added with {@link #selfAuthenticated}
   * don't come through here, and check their callers themselves.
   *
   * <p>The per-protocol converter selection is a switch expression with no default, so it is
   * checked for exhaustiveness: adding a {@link ServiceProtocol} constant without a corresponding
   * arm is a compile error, and a new service kind cannot be registered without also deciding its
   * converters.
   */
  private void register(ServiceProtocol protocol, String relativePath, RegisteredService service) {
    RequestConverterFunction requestConverter =
        switch (protocol) {
          case AUTH, UC, SCIM -> bodyConverter(ucMapper);
          case ICEBERG -> bodyConverter(icebergMapper);
          case DELTA -> bodyConverter(deltaMapper);
          // OpenSharing's exception handler answers a body it can't read with OpenSharing's own
          // error codes, without the body's text. UC's wrapper would hand it a UC error instead,
          // which it answers as an internal error.
          case OPENSHARING ->
              bodyConverter(ApiJson.MAPPER, new JacksonRequestConverterFunction(ApiJson.MAPPER));
        };
    // Auth and UC services have no response converter; they return HttpResponse.ofJson directly.
    List<JacksonResponseConverterFunction> responseConverters =
        switch (protocol) {
          case AUTH, UC -> List.of();
          case SCIM -> List.of(scimResponseConverter);
          case ICEBERG -> List.of(icebergResponseConverter);
          case DELTA -> List.of(deltaResponseConverter);
          case OPENSHARING -> List.of(openSharingResponseConverter);
        };
    // The service names its own dialect, so both paths use the same value: exceptionHandlers()
    // covers exceptions thrown inside the handler, the per-service decorator covers those thrown by
    // decorators sitting outside it.
    ExceptionHandlerFunction handler = service.exceptionHandler();
    // Handlers do blocking JDBC. Without this, Armeria invokes them on the event loop and the
    // next stream on that connection cannot be read until the method returns.
    apiVirtualHost
        .annotatedService()
        .useBlockingTaskExecutor(true)
        .pathPrefix(protocol.basePath(basePath, controlPath) + relativePath)
        .requestConverters(requestConverter)
        .responseConverters(responseConverters)
        .exceptionHandlers(handler)
        .decorator(
            delegate -> {
              UnityAccessDecorator.validateResponseFilter(delegate);
              return new ServiceExceptionHandlingDecorator(delegate, handler);
            })
        .build(service);
  }

  /**
   * The request converter for a service's body parameters: Jackson wrapped in {@link
   * MalformedBodyRejectingConverter} so unreadable bodies never leak parser text or request tokens,
   * plus the authorization gate when authorization is enabled.
   */
  private RequestConverterFunction bodyConverter(ObjectMapper mapper) {
    return bodyConverter(
        mapper, new MalformedBodyRejectingConverter(new JacksonRequestConverterFunction(mapper)));
  }

  /**
   * {@code body} behind the authorization gate when authorization is enabled. With authorization
   * disabled nothing produces a {@code PayloadAuthorizer}, so a gate would wait on a value never
   * produced.
   */
  private RequestConverterFunction bodyConverter(
      ObjectMapper mapper, RequestConverterFunction body) {
    return authorizationEnabled ? new AuthorizationGateConverter(body, mapper) : body;
  }

  /**
   * Reports a body the Jackson converter cannot read as {@link ErrorCode#INVALID_ARGUMENT}, except
   * for {@link InvalidDefinitionException} (a server-side mapping bug), which is reported as {@link
   * ErrorCode#INTERNAL}. Jackson's own failure can echo offending tokens from the body (including
   * secrets) as well as the exception class, the Java types being mapped onto, and the reader's
   * location in it.
   *
   * <p>Recognizing the failure here rather than in the exception handler keeps it to request
   * bodies: the same Jackson failures are raised when the server reads JSON of its own, such as a
   * table's metadata file, and those have nothing to do with the body the caller sent.
   */
  static final class MalformedBodyRejectingConverter implements RequestConverterFunction {

    private final RequestConverterFunction delegate;

    MalformedBodyRejectingConverter(RequestConverterFunction delegate) {
      this.delegate = Objects.requireNonNull(delegate);
    }

    @Override
    public Object convertRequest(
        ServiceRequestContext ctx,
        AggregatedHttpRequest request,
        Class<?> expectedResultType,
        ParameterizedType expectedParameterizedResultType)
        throws Exception {
      try {
        return delegate.convertRequest(
            ctx, request, expectedResultType, expectedParameterizedResultType);
      } catch (IllegalArgumentException | JsonProcessingException failure) {
        // Armeria's Jackson converter rethrows an unreadable body as IllegalArgumentException with
        // the Jackson failure as its cause; a converter that throws that failure directly is caught
        // by the JsonProcessingException arm. Everything else, including the FallthroughException
        // Armeria uses to say a converter does not handle this parameter, is never caught and
        // propagates untouched.
        Throwable reason =
            failure instanceof JsonProcessingException ? failure : failure.getCause();
        // Jackson's BeanDeserializer wraps a JsonParseException thrown inside a mapped bean
        // property in a JsonMappingException (via wrapWithPath), so check the cause chain too.
        if (hasCause(reason, JsonParseException.class)) {
          throw new BaseException(
              ErrorCode.INVALID_ARGUMENT, "Malformed request body: not valid JSON");
        }
        if (reason instanceof MismatchedInputException) {
          // A body that is not there raises the same failure as one shaped wrong ("No content to
          // map due to end-of-input"), and telling that caller the structure is wrong sends them
          // to their schema when what they sent was nothing.
          throw new BaseException(
              ErrorCode.INVALID_ARGUMENT,
              request.content().isEmpty()
                  ? "Malformed request body: no content"
                  : "Malformed request body: not the structure this endpoint accepts");
        }
        if (reason instanceof InvalidDefinitionException) {
          // A mapping definition failure is a server bug, not bad client input: surface 500 so
          // BaseExceptionHandler logs the cause while keeping internal types off the wire.
          throw new BaseException(ErrorCode.INTERNAL, "Internal server error", reason);
        }
        if (reason instanceof JsonProcessingException) {
          throw new BaseException(
              ErrorCode.INVALID_ARGUMENT,
              "Malformed request body: not the structure this endpoint accepts");
        }
        throw failure;
      }
    }

    private static boolean hasCause(Throwable failure, Class<? extends Throwable> type) {
      for (Throwable t = failure; t != null; t = t.getCause()) {
        if (type.isInstance(t)) {
          return true;
        }
      }
      return false;
    }
  }
}
