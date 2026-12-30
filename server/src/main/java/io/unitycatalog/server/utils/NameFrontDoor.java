package io.unitycatalog.server.utils;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.google.common.base.Utf8;
import com.linecorp.armeria.common.AggregatedHttpRequest;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.QueryParams;
import com.linecorp.armeria.common.QueryParamsBuilder;
import com.linecorp.armeria.common.RequestHeaders;
import com.linecorp.armeria.common.RequestHeadersBuilder;
import com.linecorp.armeria.common.util.Exceptions;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.DecoratingHttpServiceFunction;
import com.linecorp.armeria.server.HttpService;
import com.linecorp.armeria.server.ServiceRequestContext;
import com.linecorp.armeria.server.ServiceRequestContextWrapper;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.exception.GlobalExceptionHandler;
import io.unitycatalog.server.exception.ServiceExceptionHandlingDecorator;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The one place where the names of incoming requests are lowercased. It is a server-wide decorator
 * that runs before the access decorators and the handlers, so that both see the same lowercase
 * name: object names are stored lowercase.
 *
 * <p>For the matched route it lowercases
 *
 * <ul>
 *   <li>the path and query parameters that the route's {@link Entry} names, by handing the rest of
 *       the chain a context whose {@code pathParams()}, {@code queryParams()}, {@code query()} and
 *       {@code root()} are lowercased. The decorators and the handler after the front door receive
 *       that context; code must not read names through {@code ServiceRequestContext.current()},
 *       which is not guaranteed to be it (annotated handlers run on the blocking task executor,
 *       with the original context). {@code SqlNameValidationTest} enforces this;
 *   <li>the JSON body fields that the {@link Entry} names, by copying the body byte for byte except
 *       for those string and number values. A body that is not UTF-8 is refused.
 * </ul>
 *
 * <p>Where the names are comes from the {@code x-lowercase-name: true} markers of {@code
 * api/all.yaml} and {@code api/delta.yaml}, and from a small table for the Iceberg REST routes,
 * which the specs do not describe, and for the shared tables of OpenSharing's share updates. Code
 * behind the front door must not read a name from the original request, such as through {@code
 * ServiceRequestContext.current().request()}.
 */
public final class NameFrontDoor implements DecoratingHttpServiceFunction {

  /** The prefix that the specs' paths are relative to. */
  static final String API_PREFIX = "/api/2.1/unity-catalog";

  private static final String ICEBERG_PREFIX = API_PREFIX + "/iceberg/";
  private static final String ARRAY = "[]";
  private static final List<String> SPECS = List.of("api/all.yaml", "api/delta.yaml");
  private static final Set<String> METHODS_WITH_BODY = Set.of("POST", "PUT", "PATCH");
  // The handlers' mappers read the body as characters, and this parser reads its bytes. Jackson
  // counts a property name's length in what it reads, so a name the mappers accept could be too
  // long here, and its body would not be lowercased: a character is at most three UTF-8 bytes.
  private static final JsonFactory JSON =
      JsonFactory.builder()
          .streamReadConstraints(
              StreamReadConstraints.builder()
                  .maxNameLength(3 * StreamReadConstraints.DEFAULT_MAX_NAME_LEN)
                  .build())
          .build();

  // The Iceberg REST routes: which parameters and body fields hold names.
  private static final Set<String> ICEBERG_PATH_PARAMS =
      Set.of("catalog", "namespace", "table", "view");
  private static final Set<String> ICEBERG_QUERY_PARAMS = Set.of("warehouse", "parent");
  private static final Map<String, Set<List<String>>> ICEBERG_BODIES =
      Map.of(
          "POST " + ICEBERG_PREFIX + "v1/catalogs/{}/namespaces",
          Set.of(List.of("namespace", ARRAY)),
          "POST " + ICEBERG_PREFIX + "v1/catalogs/{}/namespaces/{}/tables",
          Set.of(List.of("name")),
          "POST " + ICEBERG_PREFIX + "v1/catalogs/{}/namespaces/{}/register",
          Set.of(List.of("name")),
          "POST " + ICEBERG_PREFIX + "v1/catalogs/{}/namespaces/{}/tables/{}",
          Set.of(List.of("identifier", "namespace", ARRAY), List.of("identifier", "name")),
          "POST " + ICEBERG_PREFIX + "v1/catalogs/{}/tables/rename",
          Set.of(
              List.of("source", "namespace", ARRAY),
              List.of("source", "name"),
              List.of("destination", "namespace", ARRAY),
              List.of("destination", "name")));

  // OpenSharing's provider routes, which the specs do not describe: a shared object is named by
  // its Unity Catalog full name. The share, recipient and sharedAs names are OpenSharing's own.
  private static final String PROVIDER_PREFIX = API_PREFIX + "/opensharing/provider/";
  private static final Map<String, Set<List<String>>> PROVIDER_BODIES =
      Map.of(
          "PATCH " + PROVIDER_PREFIX + "shares/{}",
          Set.of(List.of("updates", ARRAY, "dataObject", "name")));

  /**
   * What a spec says about a route: the positions (among the path's parameters) of the path
   * parameters that hold names, the query parameters that do, and the body fields that do.
   */
  private record SpecEntry(
      Set<Integer> pathPositions, Set<String> queryParams, Set<List<String>> bodyFields) {}

  /** The names of one route: the parameters and the JSON fields (as paths) to lowercase. */
  record Entry(Set<String> pathParams, Set<String> queryParams, Set<List<String>> bodyFields) {
    boolean hasParams() {
      return !pathParams.isEmpty() || !queryParams.isEmpty();
    }
  }

  private final Map<String, SpecEntry> specEntries;
  private final Map<String, Entry> entries = new ConcurrentHashMap<>();

  public NameFrontDoor() {
    this(loadSpecEntries());
  }

  private NameFrontDoor(Map<String, SpecEntry> specEntries) {
    this.specEntries = specEntries;
  }

  /**
   * The entry of the route {@code method pattern}, where {@code pattern} is Armeria's pattern
   * string of the route, or null when the front door knows no name of that route.
   */
  Entry entry(String method, String pattern) {
    Entry entry =
        entries.computeIfAbsent(method + " " + pattern, key -> computeEntry(method, pattern));
    return entry == NONE ? null : entry;
  }

  private static final Pattern PERMISSIONS_ROUTE =
      Pattern.compile("^(" + API_PREFIX + "/permissions)/[a-z_]+/(:name)$");
  private static final Entry NONE = new Entry(Set.of(), Set.of(), Set.of());

  private Entry computeEntry(String method, String registeredPattern) {
    // The permission routes name each securable type in the path: /permissions/catalog/:name is
    // the spec's /permissions/{securable_type}/{full_name}.
    String pattern =
        PERMISSIONS_ROUTE.matcher(registeredPattern).replaceFirst("$1/:securable_type/$2");
    String key = method + " " + template(pattern);
    List<String> params = pathParamNames(pattern);
    SpecEntry spec = specEntries.get(key);
    if (spec == null && method.equals("HEAD")) {
      // Armeria serves a HEAD request through the route of the same path that answers GET, so it
      // carries the same names. An operation the spec declares for HEAD keeps its own entry.
      spec = specEntries.get("GET " + template(pattern));
    }
    if (spec != null) {
      Set<String> pathParams = new HashSet<>();
      spec.pathPositions().stream()
          .filter(position -> position < params.size())
          .forEach(position -> pathParams.add(params.get(position)));
      return new Entry(pathParams, spec.queryParams(), spec.bodyFields());
    }
    if (pattern.startsWith(ICEBERG_PREFIX)) {
      Set<String> pathParams = new HashSet<>(params);
      pathParams.retainAll(ICEBERG_PATH_PARAMS);
      return new Entry(
          pathParams, ICEBERG_QUERY_PARAMS, ICEBERG_BODIES.getOrDefault(key, Set.of()));
    }
    if (pattern.startsWith(PROVIDER_PREFIX)) {
      Set<List<String>> bodyFields = PROVIDER_BODIES.get(key);
      return bodyFields == null ? NONE : new Entry(Set.of(), Set.of(), bodyFields);
    }
    return NONE;
  }

  /** The names of the path parameters of {@code pattern}, in order. */
  static List<String> pathParamNames(String pattern) {
    List<String> names = new ArrayList<>();
    for (String segment : pattern.split("/")) {
      if (segment.startsWith(":")) {
        names.add(segment.substring(1));
      } else if (segment.startsWith("{") && segment.endsWith("}")) {
        names.add(segment.substring(1, segment.length() - 1));
      }
    }
    return names;
  }

  /** {@code pattern} with every path parameter replaced by {@code {}}. */
  private static String template(String pattern) {
    return Arrays.stream(pattern.split("/", -1))
        .map(
            segment ->
                segment.startsWith(":") || segment.startsWith("{") && segment.endsWith("}")
                    ? "{}"
                    : segment)
        .collect(Collectors.joining("/"));
  }

  // ---------------------------------------------------------------------------------------------
  // The map of the specs.

  private static Map<String, SpecEntry> loadSpecEntries() {
    ObjectMapper yaml = new ObjectMapper(new YAMLFactory());
    Map<String, SpecEntry> all = new HashMap<>();
    for (String spec : SPECS) {
      try (InputStream in = NameFrontDoor.class.getResourceAsStream("/" + spec)) {
        if (in == null) {
          throw new IllegalStateException("The server does not contain " + spec);
        }
        readSpec(yaml.readTree(in), all);
      } catch (IOException e) {
        throw new UncheckedIOException("Cannot read " + spec, e);
      }
    }
    return Map.copyOf(all);
  }

  static void readSpec(JsonNode root, Map<String, SpecEntry> into) {
    root.path("paths")
        .fields()
        .forEachRemaining(
            path -> {
              List<String> templateParams = pathParamNames(path.getKey());
              for (String method : List.of("get", "post", "put", "patch", "delete", "head")) {
                JsonNode operation = path.getValue().path(method);
                if (operation.isMissingNode()) {
                  continue;
                }
                Set<Integer> positions = new HashSet<>();
                Set<String> query = new HashSet<>();
                for (JsonNode parameters :
                    List.of(path.getValue().path("parameters"), operation.path("parameters"))) {
                  for (JsonNode parameter : parameters) {
                    JsonNode resolved = resolve(root, parameter);
                    if (!resolved.path("x-lowercase-name").asBoolean()) {
                      continue;
                    }
                    String name = resolved.path("name").asText();
                    if ("path".equals(resolved.path("in").asText())) {
                      positions.add(templateParams.indexOf(name));
                    } else if ("query".equals(resolved.path("in").asText())) {
                      query.add(name);
                    }
                  }
                }
                Set<List<String>> body = new HashSet<>();
                for (JsonNode media : operation.path("requestBody").path("content")) {
                  collect(root, media.path("schema"), List.of(), false, body, new ArrayList<>());
                }
                if (!positions.isEmpty() || !query.isEmpty() || !body.isEmpty()) {
                  into.put(
                      method.toUpperCase(Locale.ROOT) + " " + template(API_PREFIX + path.getKey()),
                      new SpecEntry(positions, query, body));
                }
              }
            });
  }

  private static JsonNode resolve(JsonNode root, JsonNode node) {
    JsonNode ref = node.path("$ref");
    if (ref.isMissingNode()) {
      return node;
    }
    JsonNode target = root.at(ref.asText().substring(1));
    if (target.isMissingNode()) {
      throw new IllegalStateException("Unresolved reference in the spec: " + ref.asText());
    }
    return resolve(root, target);
  }

  /** Adds the JSON paths of the string values under {@code schema} that are marked as names. */
  private static void collect(
      JsonNode root,
      JsonNode schema,
      List<String> prefix,
      boolean marked,
      Set<List<String>> out,
      List<String> refStack) {
    String ref = schema.path("$ref").asText(null);
    if (ref != null) {
      if (refStack.contains(ref)) {
        return;
      }
      refStack.add(ref);
      collect(root, resolve(root, schema), prefix, marked, out, refStack);
      refStack.remove(refStack.size() - 1);
      return;
    }
    boolean isMarked = marked || schema.path("x-lowercase-name").asBoolean();
    if (schema.has("items")) {
      collect(root, schema.get("items"), append(prefix, ARRAY), isMarked, out, refStack);
    }
    for (JsonNode part : schema.path("allOf")) {
      collect(root, part, prefix, isMarked, out, refStack);
    }
    schema
        .path("properties")
        .fields()
        .forEachRemaining(
            property ->
                collect(
                    root,
                    property.getValue(),
                    append(prefix, property.getKey()),
                    false,
                    out,
                    refStack));
    if (isMarked && "string".equals(schema.path("type").asText())) {
      out.add(prefix);
    }
  }

  private static List<String> append(List<String> prefix, String segment) {
    List<String> path = new ArrayList<>(prefix);
    path.add(segment);
    return List.copyOf(path);
  }

  // ---------------------------------------------------------------------------------------------
  // The decorator.

  @Override
  public HttpResponse serve(HttpService delegate, ServiceRequestContext ctx, HttpRequest req)
      throws Exception {
    Entry entry = entry(ctx.method().name(), ctx.config().route().patternString());
    if (entry == null) {
      return delegate.serve(ctx, req);
    }
    ServiceRequestContext passed = entry.hasParams() ? new LoweredContext(ctx, entry) : ctx;
    if (entry.bodyFields().isEmpty() || !METHODS_WITH_BODY.contains(ctx.method().name())) {
      return delegate.serve(passed, req);
    }
    return HttpResponse.of(
        req.aggregate()
            .thenApply(
                aggregated -> {
                  byte[] body = aggregated.content().array();
                  if (!isUtf8Json(aggregated.contentType(), body)) {
                    return refuse(
                        ctx,
                        req,
                        new BaseException(
                            ErrorCode.INVALID_ARGUMENT, "Request bodies must be UTF-8 JSON."));
                  }
                  byte[] lowered = lowerFields(body, entry.bodyFields());
                  HttpRequest rewritten =
                      lowered == body
                          ? HttpRequest.of(aggregated.headers(), HttpData.wrap(body))
                          : HttpRequest.of(
                              rewrittenHeaders(aggregated, lowered.length), HttpData.wrap(lowered));
                  try (SafeCloseable ignored = passed.push()) {
                    return delegate.serve(passed, rewritten);
                  } catch (Exception e) {
                    return Exceptions.throwUnsafely(e);
                  }
                }));
  }

  /**
   * The headers of a rewritten body. The rewrite writes UTF-8, so a declared US-ASCII or ISO-8859-1
   * charset (which {@link #isUtf8Json} lets through for an ASCII body) becomes UTF-8: a lowercased
   * escape such as {@code \u00C9} is written as its UTF-8 bytes.
   */
  private static RequestHeaders rewrittenHeaders(AggregatedHttpRequest aggregated, int length) {
    RequestHeadersBuilder headers = aggregated.headers().toBuilder().contentLength(length);
    MediaType contentType = aggregated.contentType();
    if (contentType != null && contentType.charset() != null) {
      headers.contentType(contentType.withCharset(StandardCharsets.UTF_8));
    }
    return headers.build();
  }

  /**
   * The error response for {@code error}, in the dialect of the service that was called. The front
   * door's own failures are not seen by the exception handling decorators.
   */
  private static HttpResponse refuse(
      ServiceRequestContext ctx, HttpRequest req, BaseException error) {
    ServiceExceptionHandlingDecorator service =
        ctx.config().service().as(ServiceExceptionHandlingDecorator.class);
    return (service != null ? service.handler() : GlobalExceptionHandler.INSTANCE)
        .handleException(ctx, req, error);
  }

  /** The request context that the rest of the chain sees, with the names lowercased. */
  private static final class LoweredContext extends ServiceRequestContextWrapper {
    private final Map<String, String> pathParams = new HashMap<>();
    private final QueryParams queryParams;

    LoweredContext(ServiceRequestContext ctx, Entry entry) {
      super(ctx);
      ctx.pathParams()
          .forEach(
              (name, value) ->
                  pathParams.put(
                      name,
                      entry.pathParams().contains(name) ? Names.lowerFullName(value) : value));
      QueryParamsBuilder query = QueryParams.builder();
      ctx.queryParams()
          .forEach(
              (name, value) ->
                  query.add(
                      name,
                      entry.queryParams().contains(name) ? Names.lowerFullName(value) : value));
      this.queryParams = query.build();
    }

    /** {@code ServiceRequestContext.current()} returns the root of the context it holds. */
    @Override
    public ServiceRequestContext root() {
      return this;
    }

    @Override
    public Map<String, String> pathParams() {
      return pathParams;
    }

    @Override
    public QueryParams queryParams() {
      return queryParams;
    }

    @Override
    public String query() {
      return queryParams.isEmpty() ? null : queryParams.toQueryString();
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The body.

  /**
   * {@code json} with the string and number values at {@code fields} lowercased and every other
   * byte as it was: escapes, whitespace and the order of the fields are kept. Only the first value
   * of {@code json} is read, which is what the handlers' mapper binds; what follows it is copied as
   * it is. Returns {@code json} itself when nothing changes.
   */
  static byte[] lowerFields(byte[] json, Set<List<String>> fields) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(json.length);
    int copied = 0;
    try (JsonParser parser = JSON.createParser(json)) {
      // The path of the value being read: a field name per object, ARRAY per array.
      List<String> path = new ArrayList<>();
      for (JsonToken token = parser.nextToken(); token != null; token = parser.nextToken()) {
        switch (token) {
          case START_OBJECT -> path.add(null);
          case START_ARRAY -> path.add(ARRAY);
          case END_OBJECT, END_ARRAY -> path.remove(path.size() - 1);
          case FIELD_NAME -> path.set(path.size() - 1, parser.currentName());
          case VALUE_STRING, VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT -> {
            if (fields.contains(path)) {
              int start = (int) parser.currentTokenLocation().getByteOffset();
              String text = parser.getText();
              String lowered = Names.lowerFullName(text);
              if (!lowered.equals(text)) {
                boolean string = token == JsonToken.VALUE_STRING;
                int end =
                    string ? (int) parser.currentLocation().getByteOffset() : start + text.length();
                out.write(json, copied, start - copied);
                out.write(string ? encode(lowered) : lowered.getBytes(StandardCharsets.US_ASCII));
                copied = end;
              }
            }
          }
          default -> {}
        }
        if (path.isEmpty()) {
          break;
        }
      }
    } catch (IOException e) {
      // The body is UTF-8, so this is JSON the handler's mapper rejects too.
    }
    if (copied == 0) {
      return json;
    }
    out.write(json, copied, json.length - copied);
    return out.toByteArray();
  }

  /**
   * Whether a body may be read as UTF-8 JSON: the request declares UTF-8 or no charset (or US-ASCII
   * or ISO-8859-1 for an ASCII body, which reads the same), and the body does not start with a zero
   * byte (UTF-16, UTF-32) or a non-ASCII byte (a byte order mark), which no JSON text starts with.
   * Armeria decodes by the declared charset, and the mapper accepts the other encodings, so a body
   * in one would reach the handler with its names as sent. A body read as UTF-8 must be well-formed
   * UTF-8 from the first byte to the last: the mapper replaces an invalid byte instead of failing,
   * while {@link #lowerFields} stops reading at it, so a name after it would reach the handler as
   * sent.
   */
  static boolean isUtf8Json(MediaType contentType, byte[] json) {
    Charset charset;
    try {
      charset = contentType == null ? null : contentType.charset();
    } catch (IllegalArgumentException | IllegalStateException e) {
      return false; // an unknown charset, or two different ones
    }
    boolean readsAsUtf8 =
        charset == null || charset.equals(StandardCharsets.UTF_8)
            ? Utf8.isWellFormed(json)
            // These decode an ASCII body to the same text as UTF-8 does.
            : (charset.equals(StandardCharsets.US_ASCII)
                    || charset.equals(StandardCharsets.ISO_8859_1))
                && isAscii(json);
    return readsAsUtf8 && (json.length == 0 || json[0] > 0) && (json.length < 2 || json[1] != 0);
  }

  private static boolean isAscii(byte[] bytes) {
    for (byte b : bytes) {
      if (b < 0) {
        return false;
      }
    }
    return true;
  }

  /** {@code value} as a JSON string literal, in UTF-8. */
  private static byte[] encode(String value) throws IOException {
    ByteArrayOutputStream literal = new ByteArrayOutputStream();
    try (JsonGenerator generator = JSON.createGenerator(literal)) {
      generator.writeString(value);
    }
    return literal.toByteArray();
  }
}
