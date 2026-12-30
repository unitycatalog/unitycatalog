package io.unitycatalog.server.service.credential.azure;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Controlled stub Azure {@link HttpClient} serving Entra discovery, OAuth token responses, and
 * Storage User Delegation Key XML while recording outbound request details for assertions.
 */
final class StubAzureHttpClient {
  private static final String DEFAULT_UDK_VALUE =
      Base64.getEncoder()
          .encodeToString("vendor-test-user-delegation-key1".getBytes(StandardCharsets.UTF_8));

  final List<String> entraAuthorityHosts = new CopyOnWriteArrayList<>();
  final List<String> entraTokenPaths = new CopyOnWriteArrayList<>();
  final List<Map<String, String>> entraTokenParams = new CopyOnWriteArrayList<>();
  final List<String> storageHosts = new CopyOnWriteArrayList<>();

  private volatile Function<HttpRequest, Mono<HttpResponse>> entraTokenOverride;
  private volatile Function<HttpRequest, Mono<HttpResponse>> storageOverride;

  void reset() {
    entraAuthorityHosts.clear();
    entraTokenPaths.clear();
    entraTokenParams.clear();
    storageHosts.clear();
    entraTokenOverride = null;
    storageOverride = null;
  }

  void failEntraToken(int statusCode, String jsonBody, Map<String, String> extraHeaders) {
    this.entraTokenOverride =
        request ->
            Mono.just(
                mockHttpResponse(request, statusCode, "application/json", jsonBody, extraHeaders));
  }

  void failStorage(int statusCode, String xmlBody, Map<String, String> extraHeaders) {
    this.storageOverride =
        request ->
            Mono.just(
                mockHttpResponse(request, statusCode, "application/xml", xmlBody, extraHeaders));
  }

  HttpClient httpClient() {
    return request -> {
      String host = request.getUrl().getHost();
      String path = request.getUrl().getPath();
      if (path.contains("/discovery/instance")) {
        String discoveryJson =
            "{\"tenant_discovery_endpoint\":"
                + "\"https://login.microsoftonline.com/common/v2.0/.well-known/openid-configuration\","
                + "\"api-version\":\"1.1\","
                + "\"metadata\":[{\"preferred_network\":\"login.microsoftonline.com\","
                + "\"preferred_cache\":\"login.windows.net\","
                + "\"aliases\":[\"login.microsoftonline.com\",\"login.windows.net\"]}]}";
        return Mono.just(
            mockHttpResponse(request, 200, "application/json", discoveryJson, Map.of()));
      }
      if (path.contains("/oauth2/v2.0/token")) {
        entraAuthorityHosts.add(host);
        entraTokenPaths.add(path);
        return readBodyAsString(request)
            .flatMap(
                body -> {
                  entraTokenParams.add(parseQueryParams(body));
                  Function<HttpRequest, Mono<HttpResponse>> override = this.entraTokenOverride;
                  if (override != null) {
                    return override.apply(request);
                  }
                  return Mono.just(
                      mockHttpResponse(
                          request,
                          200,
                          "application/json",
                          "{\"token_type\":\"Bearer\",\"expires_in\":3600,\"access_token\":\"tok\"}",
                          Map.of()));
                });
      }
      storageHosts.add(host);
      Function<HttpRequest, Mono<HttpResponse>> override = this.storageOverride;
      if (override != null) {
        return override.apply(request);
      }
      String accountName = host.substring(0, host.indexOf('.'));
      String udkXml =
          "<?xml version=\"1.0\" encoding=\"utf-8\"?>"
              + "<UserDelegationKey>"
              + "<SignedOid>oid-"
              + accountName
              + "</SignedOid>"
              + "<SignedTid>tenant-1</SignedTid>"
              + "<SignedStart>2026-06-01T11:50:00Z</SignedStart>"
              + "<SignedExpiry>2026-06-01T13:50:00Z</SignedExpiry>"
              + "<SignedService>b</SignedService>"
              + "<SignedVersion>2020-02-10</SignedVersion>"
              + "<Value>"
              + DEFAULT_UDK_VALUE
              + "</Value>"
              + "</UserDelegationKey>";
      return Mono.just(mockHttpResponse(request, 200, "application/xml", udkXml, Map.of()));
    };
  }

  static Map<String, String> parseQueryParams(String encoded) {
    Map<String, String> params = new LinkedHashMap<>();
    if (encoded == null || encoded.isEmpty()) {
      return params;
    }
    for (String pair : encoded.split("&")) {
      int idx = pair.indexOf('=');
      if (idx < 0) {
        continue;
      }
      String key = URLDecoder.decode(pair.substring(0, idx), StandardCharsets.UTF_8);
      String value = URLDecoder.decode(pair.substring(idx + 1), StandardCharsets.UTF_8);
      params.put(key, value);
    }
    return params;
  }

  private static Mono<String> readBodyAsString(HttpRequest request) {
    if (request.getBody() == null) {
      return Mono.just("");
    }
    return request
        .getBody()
        .collectList()
        .map(
            buffers -> {
              int total = buffers.stream().mapToInt(ByteBuffer::remaining).sum();
              byte[] bytes = new byte[total];
              int pos = 0;
              for (ByteBuffer buf : buffers) {
                ByteBuffer dup = buf.duplicate();
                int len = dup.remaining();
                dup.get(bytes, pos, len);
                pos += len;
              }
              return new String(bytes, StandardCharsets.UTF_8);
            });
  }

  private static HttpResponse mockHttpResponse(
      HttpRequest request,
      int statusCode,
      String contentType,
      String body,
      Map<String, String> extraHeaders) {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    HttpHeaders headers = new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, contentType);
    extraHeaders.forEach((k, v) -> headers.set(HttpHeaderName.fromString(k), v));
    return new HttpResponse(request) {
      @Override
      public int getStatusCode() {
        return statusCode;
      }

      @Override
      @SuppressWarnings("deprecation")
      public String getHeaderValue(String name) {
        return headers.getValue(HttpHeaderName.fromString(name));
      }

      @Override
      public HttpHeaders getHeaders() {
        return headers;
      }

      @Override
      public Flux<ByteBuffer> getBody() {
        return Flux.just(ByteBuffer.wrap(bytes));
      }

      @Override
      public Mono<byte[]> getBodyAsByteArray() {
        return Mono.just(bytes);
      }

      @Override
      public Mono<String> getBodyAsString() {
        return Mono.just(body);
      }

      @Override
      public Mono<String> getBodyAsString(Charset charset) {
        return Mono.just(new String(bytes, charset));
      }
    };
  }
}
